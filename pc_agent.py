#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
局域网电脑端多客户端解耦守护脚本（MQTT over TLS / WSS + Per-Client Mailbox）

核心特性：
1. 支持多个手机/浏览器客户端同时独立接入，相互彻底解耦、零串台：
   - 上行专属指令通道：ctrl/{device_id}/cmd/{client_id}（同时兼容旧版 ctrl/{device_id}/cmd）
   - 下行专属信箱：progress/{client_id}、file/{client_id}、resp/{client_id}
   - 每个客户端独立会话（ClientSession）：独立 ReplayGuard、独立并发信号量、独立 MCP 桥接、
     独立报告子目录及按 client_id 严格隔离的 SQLite 历史与文件访问权限。
2. 强制校验 Topic 中的 client_id 与签名载荷内 client_id 一致，杜绝跨端重放与冒充。
3. 支持在 config.json 中为不同 client_id 可选配置独立 app_secret 与 allow_control 门禁。
4. 掉线指数退避自动重连 + LWT 遗嘱与 Retain 在线状态同步 + 48KB 分片 SHA-256 文件传输。
"""

from __future__ import annotations

import argparse
import base64
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import hmac
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import platform
import re
import signal
import socket
import ssl
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from mcp_bridge import (
    QinlingMCPBridge,
    TaskCancelledError,
    is_antigravity_sdk_available,
    is_deepseek_harness_available,
    normalize_engine_name,
)
from report_builder import TaskHistoryStore, export_report

try:
    import paho.mqtt.client as mqtt
except ImportError:
    mqtt = None  # 允许在未安装 paho-mqtt 时仍可导入纯逻辑模块做单元测试


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
LOGGER = logging.getLogger("pc_agent")

START_MONO = time.monotonic()
CHUNK_RAW_BYTES = 48 * 1024  # 每片 48KB 原始字节，Base64 后约 64KB
GZIP_MIN_BYTES = 4 * 1024  # 超过 4KB 的文本/网页报告自动启用 gzip 压缩传输
JSON_GZIP_MIN_BYTES = 2 * 1024  # 超过 2KB 的下行 JSON 报文自动封装为 MQTT 原生二进制 gzip 帧
GZIP_COMPRESSIBLE_EXTS = frozenset({"html", "htm", "txt", "md", "json", "csv", "svg", "xml"})
CLIENT_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,48}$")
SCREEN_ALLOWED_ACTIONS = frozenset({"history_list", "history_fetch_file", "history_get_item"})
PROGRESS_QOS1_STAGES = frozenset({"start", "done", "cancelled", "error", "steer", "queued"})
SCREEN_REPLAY_GUARD_LIMIT = 256
CHUNK_CACHE_MAX_ITEMS = 24
COALESCE_WINDOW_SEC = 1.5


def configure_file_logging(log_dir: Path) -> Optional[Path]:
    """挂载按大小轮转的本地日志文件（5MB × 5），避免长跑排障无日志可查。"""
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
        log_path = log_dir / "pc_agent.log"
        root_logger = logging.getLogger()
        for h in root_logger.handlers:
            if isinstance(h, RotatingFileHandler) and Path(getattr(h, "baseFilename", "")) == log_path.resolve():
                return log_path
        fh = RotatingFileHandler(
            str(log_path),
            maxBytes=5 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S"))
        root_logger.addHandler(fh)
        return log_path
    except Exception:
        return None

ActionHandler = Callable[[Dict[str, Any]], Dict[str, Any]]
ACTION_HANDLERS: Dict[str, ActionHandler] = {}


def register_action(name: str) -> Callable[[ActionHandler], ActionHandler]:
    """注册同步基础指令的装饰器。"""

    def decorator(func: ActionHandler) -> ActionHandler:
        ACTION_HANDLERS[name] = func
        return func

    return decorator


@register_action("ping")
def handle_ping(params: Dict[str, Any]) -> Dict[str, Any]:
    """连通性探活指令。"""
    return {
        "pong": True,
        "pc_ts": int(time.time()),
        "echo_note": params.get("note", ""),
    }


@register_action("sys_info")
def handle_sys_info(_params: Dict[str, Any]) -> Dict[str, Any]:
    """返回当前局域网主机的基础运行状态。"""
    return {
        "hostname": socket.gethostname(),
        "os": f"{platform.system()} {platform.release()}",
        "arch": platform.machine(),
        "python": platform.python_version(),
        "pid": os.getpid(),
        "uptime_sec": round(time.monotonic() - START_MONO, 1),
    }


@register_action("echo")
def handle_echo(params: Dict[str, Any]) -> Dict[str, Any]:
    """原样回显参数，用于联调 JSON 负载与编码一致性。"""
    return {"received": params}


def sanitize_client_id(raw: Optional[str]) -> Optional[str]:
    """校验并规范化 client_id，仅允许字母、数字、下划线和连字符，防路径穿越。"""
    if raw is None:
        return None
    val = str(raw).strip()
    if not CLIENT_ID_PATTERN.match(val):
        return None
    return val


def parse_cmd_topic(topic: str, topic_prefix: str, device_id: str) -> Tuple[bool, Optional[str]]:
    """
    解析上行指令主题。
    返回 (is_valid_cmd_topic, client_id_or_none)。
    - ctrl/{device_id}/cmd            -> (True, None)        # 兼容旧版单端模式
    - ctrl/{device_id}/cmd/{cid}      -> (True, cid)         # 多客户端专属通道
    - 其他/非法 client_id             -> (False, None)
    """
    base = f"{topic_prefix}/{device_id}/cmd"
    if topic == base:
        return True, None
    if topic.startswith(base + "/"):
        cid_raw = topic[len(base) + 1 :]
        cid = sanitize_client_id(cid_raw)
        if cid:
            return True, cid
    return False, None


def parse_screen_req_topic(topic: str, topic_prefix: str, device_id: str) -> Tuple[bool, Optional[str], Optional[str]]:
    """
    解析只读大屏上行查询主题。
    格式：{topic_prefix}/{device_id}/screen_req/{target_client_id}/{screen_id}
    返回 (is_valid, target_client_id, screen_id)。
    """
    prefix = f"{topic_prefix}/{device_id}/screen_req/"
    if not topic.startswith(prefix):
        return False, None, None
    rest = topic[len(prefix) :]
    parts = rest.split("/")
    if len(parts) != 2:
        return False, None, None
    target_cid = sanitize_client_id(parts[0])
    screen_id = sanitize_client_id(parts[1])
    if not target_cid or not screen_id:
        return False, None, None
    return True, target_cid, screen_id


def compute_screen_secret(app_secret: str, target_client_id: str) -> str:
    """
    从主 APP_SECRET 派生指定手机客户端专属的只读投屏密钥（HMAC-SHA256）。
    大屏端仅持有该派生密钥，无法冒充手机发送写指令，也无法跨手机串台查询。
    """
    msg = f"screen:{target_client_id}".encode("utf-8")
    return hmac.new(app_secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()


def canonical_json(obj: Any) -> str:
    """
    生成跨语言确定性紧凑 JSON 字符串（键名递归排序、无额外空格、保留 UTF-8 原字符）。
    需与前端 JS 的 canonicalJson 保持完全一致。
    """
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def build_sign_message(req_id: str, ts: int, action: str, params: Dict[str, Any]) -> str:
    """拼接 HMAC 签名原文。"""
    return f"{req_id}\n{ts}\n{action}\n{canonical_json(params)}"


def compute_hmac_sha256(secret: str, req_id: str, ts: int, action: str, params: Dict[str, Any]) -> str:
    """计算小写十六进制 HMAC-SHA256 签名。"""
    msg = build_sign_message(req_id, ts, action, params).encode("utf-8")
    return hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()


def slice_file_chunks(raw_bytes: bytes, chunk_size: int = CHUNK_RAW_BYTES) -> List[str]:
    """将文件原始字节切分为若干 Base64 字符串分片。"""
    if not raw_bytes:
        return [""]
    chunks: List[str] = []
    for offset in range(0, len(raw_bytes), chunk_size):
        piece = raw_bytes[offset : offset + chunk_size]
        chunks.append(base64.b64encode(piece).decode("ascii"))
    return chunks


class ReplayGuard:
    """基于内存过期表防同一 req_id 在时间窗口内重复执行。"""

    def __init__(self, ttl_sec: int = 120, max_entries: int = 2048) -> None:
        self._ttl_sec = max(10, ttl_sec)
        self._max_entries = max(64, max_entries)
        self._seen: Dict[str, float] = {}
        self._lock = threading.Lock()

    def _prune(self, now: float) -> None:
        expired = [k for k, exp in self._seen.items() if exp <= now]
        for key in expired:
            del self._seen[key]
        if len(self._seen) > self._max_entries:
            overflow = len(self._seen) - self._max_entries
            for key, _ in sorted(self._seen.items(), key=lambda item: item[1])[:overflow]:
                del self._seen[key]

    def is_seen(self, req_id: str, now: Optional[float] = None) -> bool:
        ts_now = time.time() if now is None else now
        with self._lock:
            self._prune(ts_now)
            return req_id in self._seen

    def mark_seen(self, req_id: str, now: Optional[float] = None) -> None:
        ts_now = time.time() if now is None else now
        with self._lock:
            self._prune(ts_now)
            self._seen[req_id] = ts_now + self._ttl_sec


def verify_request(
    raw_payload: str,
    app_secret: str,
    replay_guard: ReplayGuard,
    max_skew_sec: int = 60,
    now_ts: Optional[int] = None,
    expected_client_id: Optional[str] = None,
) -> Tuple[int, str, Optional[Dict[str, Any]], str]:
    """
    解析、时间窗检查、HMAC-SHA256 验签、跨端 client_id 一致性校验及 req_id 防重放。
    返回 (code, msg, parsed_dict_or_none, req_id)。code == 0 表示校验通过。
    """
    current_ts = int(time.time()) if now_ts is None else int(now_ts)

    try:
        payload = json.loads(raw_payload)
    except Exception:
        return 400, "invalid json", None, ""

    if not isinstance(payload, dict):
        return 400, "payload must be json object", None, ""

    req_id = payload.get("req_id")
    ts = payload.get("ts")
    action = payload.get("action")
    params = payload.get("params", {})
    sig = payload.get("sig")

    if not isinstance(req_id, str) or not req_id.strip():
        return 400, "missing req_id", None, ""
    if not isinstance(ts, int) or isinstance(ts, bool):
        return 400, "invalid ts", None, req_id
    if not isinstance(action, str) or not action.strip():
        return 400, "missing action", None, req_id
    if not isinstance(params, dict):
        return 400, "params must be json object", None, req_id
    if not isinstance(sig, str) or not sig:
        return 401, "missing signature", None, req_id

    if abs(current_ts - ts) > max_skew_sec:
        return 403, f"timestamp expired (skew > {max_skew_sec}s)", None, req_id

    expected_sig = compute_hmac_sha256(app_secret, req_id, ts, action, params)
    if not hmac.compare_digest(expected_sig, sig.lower()):
        return 401, "invalid signature", None, req_id

    # 若通过专属通道 cmd/{client_id} 上行，强制要求已签名 params 中的 client_id 严格匹配
    if expected_client_id is not None:
        signed_cid = sanitize_client_id(params.get("client_id"))
        if signed_cid != expected_client_id:
            return 403, "client_id mismatch", None, req_id

    if replay_guard.is_seen(req_id, now=float(current_ts)):
        return 409, "replay detected", None, req_id
    replay_guard.mark_seen(req_id, now=float(current_ts))

    return (
        0,
        "ok",
        {
            "req_id": req_id,
            "ts": ts,
            "action": action,
            "params": params,
            "client_id": expected_client_id or "default",
        },
        req_id,
    )


def verify_screen_request(
    raw_payload: str,
    app_secret: str,
    replay_guard: ReplayGuard,
    *,
    target_client_id: str,
    screen_id: str,
    max_skew_sec: int = 60,
    now_ts: Optional[int] = None,
) -> Tuple[int, str, Optional[Dict[str, Any]], str]:
    """
    校验只读大屏上行请求：
    1. 使用按 target_client_id 派生的只读密钥验签（防跨手机串台）；
    2. 强制要求 params.target_client_id 与 params.screen_id 与主题严格一致；
    3. 强制白名单仅放行只读动作（history_list / history_fetch_file），任何写操作一律返回 403。
    """
    current_ts = int(time.time()) if now_ts is None else int(now_ts)
    try:
        payload = json.loads(raw_payload)
    except Exception:
        return 400, "invalid json", None, ""

    if not isinstance(payload, dict):
        return 400, "payload must be json object", None, ""

    req_id = payload.get("req_id")
    ts = payload.get("ts")
    action = payload.get("action")
    params = payload.get("params", {})
    sig = payload.get("sig")

    if not isinstance(req_id, str) or not req_id.strip():
        return 400, "missing req_id", None, ""
    if not isinstance(ts, int) or isinstance(ts, bool):
        return 400, "invalid ts", None, req_id
    if not isinstance(action, str) or not action.strip():
        return 400, "missing action", None, req_id
    if not isinstance(params, dict):
        return 400, "params must be json object", None, req_id
    if not isinstance(sig, str) or not sig:
        return 401, "missing signature", None, req_id

    if abs(current_ts - ts) > max_skew_sec:
        return 403, f"timestamp expired (skew > {max_skew_sec}s)", None, req_id

    screen_secret = compute_screen_secret(app_secret, target_client_id)
    expected_sig = compute_hmac_sha256(screen_secret, req_id, ts, action, params)
    if not hmac.compare_digest(expected_sig, sig.lower()):
        return 401, "invalid screen signature", None, req_id

    signed_target = sanitize_client_id(params.get("target_client_id"))
    signed_screen = sanitize_client_id(params.get("screen_id"))
    if signed_target != target_client_id or signed_screen != screen_id:
        return 403, "screen binding mismatch", None, req_id

    if action not in SCREEN_ALLOWED_ACTIONS:
        return 403, f"read-only screen: action '{action}' forbidden", None, req_id

    if replay_guard.is_seen(req_id, now=float(current_ts)):
        return 409, "replay detected", None, req_id
    replay_guard.mark_seen(req_id, now=float(current_ts))

    return (
        0,
        "ok",
        {
            "req_id": req_id,
            "ts": ts,
            "action": action,
            "params": params,
            "target_client_id": target_client_id,
            "screen_id": screen_id,
        },
        req_id,
    )


def verify_and_dispatch(
    raw_payload: str,
    app_secret: str,
    replay_guard: ReplayGuard,
    max_skew_sec: int = 60,
    now_ts: Optional[int] = None,
    expected_client_id: Optional[str] = None,
) -> Tuple[int, str, Dict[str, Any], str]:
    """同步验签并分发基础动作（保留兼容接口与单元测试入口）。"""
    code, msg, parsed, req_id = verify_request(
        raw_payload=raw_payload,
        app_secret=app_secret,
        replay_guard=replay_guard,
        max_skew_sec=max_skew_sec,
        now_ts=now_ts,
        expected_client_id=expected_client_id,
    )
    if code != 0 or parsed is None:
        return code, msg, {}, req_id

    action = parsed["action"]
    params = parsed["params"]
    handler = ACTION_HANDLERS.get(action)
    if handler is None:
        return 404, f"unknown action: {action}", {"available": sorted(ACTION_HANDLERS.keys())}, req_id

    try:
        result = handler(params)
        return 0, "ok", result, req_id
    except Exception as exc:
        LOGGER.exception("指令执行异常 action=%s req_id=%s", action, req_id)
        return 500, f"handler error: {exc}", {}, req_id


class ClientSession:
    """单个接入客户端的完全独立运行时上下文（解耦队列、防重放、桥接、报告目录与信箱）。"""

    def __init__(
        self,
        *,
        client_id: str,
        scoped_topics: bool,
        topic_prefix: str,
        device_id: str,
        app_secret: str,
        allow_control: bool,
        mcp_cfg: Dict[str, Any],
        llm_cfg: Dict[str, Any],
        reports_root: Path,
        max_skew_sec: int,
        concurrency_limit: int,
    ) -> None:
        self.client_id = client_id
        self.scoped_topics = scoped_topics
        self.app_secret = app_secret
        self.allow_control = allow_control
        self.reports_dir = reports_root / client_id
        self.replay_guard = ReplayGuard(ttl_sec=max(120, max_skew_sec * 2))
        self.semaphore = threading.Semaphore(max(1, concurrency_limit))
        self.mcp_bridge = QinlingMCPBridge(
            mcp_dir=mcp_cfg["mcp_dir"],
            mcp_config_path=mcp_cfg["config_path"],
            allow_control=allow_control,
            llm_cfg=llm_cfg,
            client_id=client_id,
            artifact_dir=self.reports_dir,
            sessions_dir=reports_root.parent / "ag_sessions",
            dsh_sessions_dir=reports_root.parent / "dsh_sessions",
        )
        self.last_active_ts = time.time()
        self.last_llm_active_ts = self.last_active_ts
        self.runner_released = False
        self.active_tasks = 0
        self._lock = threading.Lock()
        self._active_cancels: Dict[str, threading.Event] = {}
        self._active_steers: Dict[str, List[str]] = {}
        self._active_tasks_meta: Dict[str, Dict[str, Any]] = {}
        self._seq_counters: Dict[str, int] = {}
        self._screen_replay_guards: Dict[str, ReplayGuard] = {}
        self._max_skew_sec = max_skew_sec

        base = f"{topic_prefix}/{device_id}"
        if scoped_topics:
            self.topic_resp = f"{base}/resp/{client_id}"
            self.topic_progress = f"{base}/progress/{client_id}"
            self.topic_file = f"{base}/file/{client_id}"
        else:
            self.topic_resp = f"{base}/resp"
            self.topic_progress = f"{base}/progress"
            self.topic_file = f"{base}/file"

    def try_acquire(self) -> bool:
        if not self.semaphore.acquire(blocking=False):
            return False
        with self._lock:
            self.active_tasks += 1
            self.last_active_ts = time.time()
        return True

    def release(self) -> None:
        with self._lock:
            self.active_tasks = max(0, self.active_tasks - 1)
            self.last_active_ts = time.time()
        self.semaphore.release()

    def register_cancel(self, req_id: str) -> threading.Event:
        ev = threading.Event()
        with self._lock:
            self._active_cancels[req_id] = ev
            self._active_steers[req_id] = []
            self._seq_counters[req_id] = 0
        return ev

    def unregister_cancel(self, req_id: str) -> None:
        with self._lock:
            self._active_cancels.pop(req_id, None)
            self._active_steers.pop(req_id, None)
            self._active_tasks_meta.pop(req_id, None)
            self._seq_counters.pop(req_id, None)

    def next_seq(self, req_id: str) -> int:
        """为指定任务分配线程安全、严格单调递增的进度序号，消除 steer/transfer/step 序号碰撞。"""
        with self._lock:
            val = self._seq_counters.get(req_id, 0) + 1
            self._seq_counters[req_id] = val
            return val

    def start_active_task(
        self,
        req_id: str,
        *,
        prompt: str,
        engine: str,
        output_format: str,
    ) -> None:
        """记录运行中任务实时快照，供手机断线重连或新大屏连入秒补完整思考链。"""
        with self._lock:
            self._active_tasks_meta[req_id] = {
                "req_id": req_id,
                "prompt": prompt,
                "engine": engine,
                "output_format": output_format,
                "started_ts": int(time.time()),
                "percent": 5,
                "logs": [],
            }

    def append_active_log(self, req_id: str, line: str, percent: int) -> None:
        with self._lock:
            meta = self._active_tasks_meta.get(req_id)
            if meta is None:
                return
            meta["percent"] = max(int(meta.get("percent", 0)), max(0, min(100, int(percent))))
            logs: List[str] = meta["logs"]
            if not logs or logs[-1] != line:
                logs.append(line)
                if len(logs) > 200:
                    del logs[: len(logs) - 200]

    def get_active_snapshots(self) -> List[Dict[str, Any]]:
        """返回当前客户端正在运行的任务快照（按启动时间正序）。"""
        with self._lock:
            snaps: List[Dict[str, Any]] = []
            for rid, meta in self._active_tasks_meta.items():
                snaps.append(
                    {
                        "req_id": rid,
                        "prompt": meta.get("prompt", ""),
                        "engine": meta.get("engine", ""),
                        "output_format": meta.get("output_format", "html"),
                        "started_ts": meta.get("started_ts", 0),
                        "percent": meta.get("percent", 5),
                        "logs": list(meta.get("logs", [])),
                        "steers": list(self._active_steers.get(rid, [])),
                    }
                )
            snaps.sort(key=lambda x: x.get("started_ts", 0))
            return snaps

    def release_idle_resources(self) -> None:
        """释放闲置会话的底层引擎子进程与事件循环（保留轻量会话元数据与历史缓存，下次请求自动冷启恢复）。"""
        try:
            self.mcp_bridge.close()
            self.runner_released = True
        except Exception:
            pass

    def mark_llm_active(self) -> None:
        with self._lock:
            now = time.time()
            self.last_active_ts = now
            self.last_llm_active_ts = now
            self.runner_released = False

    def get_steers(self, req_id: str) -> List[str]:
        with self._lock:
            return list(self._active_steers.get(req_id, []))

    def steer_task(self, text: str, target_req_id: Optional[str] = None) -> Tuple[bool, str, str]:
        """向当前客户端运行中的任务注入运行中补充/修正指令（严格按客户端隔离）。"""
        clean = (text or "").strip()
        if not clean:
            return False, "none", ""
        with self._lock:
            if target_req_id and target_req_id in self._active_cancels:
                matched_rid = target_req_id
            elif self._active_cancels:
                matched_rid = next(iter(self._active_cancels.keys()))
            else:
                return False, "none", ""
        ok, mode = self.mcp_bridge.steer_active(clean)
        if ok:
            with self._lock:
                if matched_rid in self._active_steers:
                    self._active_steers[matched_rid].append(clean)
        return ok, mode, matched_rid

    def get_screen_replay_guard(self, screen_id: str) -> ReplayGuard:
        """为绑定到当前客户端的每块只读大屏分配独立防重放表，支持单机挂载 256 块屏互不干扰。"""
        with self._lock:
            guard = self._screen_replay_guards.get(screen_id)
            if guard is None:
                if len(self._screen_replay_guards) >= SCREEN_REPLAY_GUARD_LIMIT:
                    oldest_key = next(iter(self._screen_replay_guards.keys()))
                    self._screen_replay_guards.pop(oldest_key, None)
                guard = ReplayGuard(ttl_sec=max(120, self._max_skew_sec * 2))
                self._screen_replay_guards[screen_id] = guard
            return guard

    def cancel_tasks(self, target_req_id: Optional[str] = None) -> List[str]:
        """中止当前客户端指定或全部运行中的任务（仅影响本客户端）。"""
        cancelled: List[str] = []
        with self._lock:
            if target_req_id:
                ev = self._active_cancels.get(target_req_id)
                if ev is not None:
                    ev.set()
                    cancelled.append(target_req_id)
            else:
                for rid, ev in self._active_cancels.items():
                    ev.set()
                    cancelled.append(rid)
        if cancelled:
            self.mcp_bridge.abort_active()
        return cancelled


class ClientSessionManager:
    """管理全部独立客户端会话，支持按 client_id 隔离密钥、权限、上下文与并发配额。"""

    def __init__(
        self,
        cfg: Dict[str, Any],
        reports_root: Path,
        history_store: Optional[TaskHistoryStore] = None,
    ) -> None:
        self.cfg = cfg
        self.reports_root = reports_root
        self.history_store = history_store
        self._sessions: Dict[str, ClientSession] = {}
        self._lock = threading.Lock()

    def get_or_create(self, client_id: Optional[str]) -> ClientSession:
        scoped = client_id is not None
        key = client_id if scoped else "default"
        with self._lock:
            existing = self._sessions.get(key)
            if existing is not None:
                existing.last_active_ts = time.time()
                return existing

            client_overrides = self.cfg.get("clients", {}).get(key, {})
            if not isinstance(client_overrides, dict):
                client_overrides = {}

            secret = str(client_overrides.get("secret") or self.cfg["app_secret"])
            allow_ctrl = bool(
                client_overrides.get("allow_control")
                if "allow_control" in client_overrides
                else self.cfg["mcp"]["allow_control"]
            )
            per_limit = int(
                client_overrides.get("concurrency")
                or self.cfg.get("per_client_concurrency", 2)
            )

            session = ClientSession(
                client_id=key,
                scoped_topics=scoped,
                topic_prefix=self.cfg["topic_prefix"],
                device_id=self.cfg["device_id"],
                app_secret=secret,
                allow_control=allow_ctrl,
                mcp_cfg=self.cfg["mcp"],
                llm_cfg=self.cfg["llm"],
                reports_root=self.reports_root,
                max_skew_sec=self.cfg["max_skew_sec"],
                concurrency_limit=per_limit,
            )
            restored_turns = 0
            if self.history_store is not None:
                max_hist = max(1, min(int(self.cfg.get("llm", {}).get("max_history_turns", 1024)), 2048))
                try:
                    recent = self.history_store.list_tasks(client_id=key, limit=min(2048, max_hist + 10))
                    # list_tasks 为倒序，反转为时间正序后注入该用户专属上下文
                    restored_turns = session.mcp_bridge.seed_history(list(reversed(recent)))
                except Exception as exc:
                    LOGGER.warning("恢复客户端上下文失败 client_id=%s err=%s", key, exc)

            self._sessions[key] = session
            LOGGER.info(
                "初始化独立客户端会话 client_id=%s scoped=%s allow_control=%s concurrency=%d restored_turns=%d",
                key,
                scoped,
                allow_ctrl,
                per_limit,
                restored_turns,
            )
            return session

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "session_count": len(self._sessions),
                "active_tasks": sum(s.active_tasks for s in self._sessions.values()),
            }

    def reap_idle_sessions(
        self,
        *,
        idle_sec: float = 3600.0,
        runner_idle_sec: float = 300.0,
        warm_runners: int = 6,
        warm_runner_idle_sec: float = 1800.0,
        max_sessions: int = 64,
    ) -> int:
        """热池保活 + 两级回收：最近活跃的前 warm_runners 个会话保留 30 分钟免反复冷启，超量闲置 5 分钟收子进程，超长闲置/超限淘汰会话。"""
        now = time.time()
        to_release_runner: List[ClientSession] = []
        to_evict: List[ClientSession] = []
        evicted = 0
        with self._lock:
            # 按最近 LLM 活跃时间排序，确定处于热池保活内的前 warm_runners 个会话
            alive_runners = [
                (float(s.last_llm_active_ts), cid)
                for cid, s in self._sessions.items()
                if not s.runner_released
            ]
            alive_runners.sort(key=lambda item: item[0], reverse=True)
            warm_set = {cid for _, cid in alive_runners[: max(0, int(warm_runners))]}

            idle_candidates: List[Tuple[float, str, ClientSession]] = []
            for cid, sess in list(self._sessions.items()):
                if sess.active_tasks > 0:
                    continue
                idle_for = now - float(sess.last_active_ts)
                if idle_for >= idle_sec:
                    to_evict.append(sess)
                    self._sessions.pop(cid, None)
                    evicted += 1
                    continue
                # 热池内会话享有 30 分钟保活（避免高频操作员反复吃 20~35s 冷启动）；超出热池则 5 分钟短回收控内存
                llm_idle_for = now - float(sess.last_llm_active_ts)
                eff_runner_ttl = max(runner_idle_sec, warm_runner_idle_sec) if cid in warm_set else runner_idle_sec
                if llm_idle_for >= eff_runner_ttl and not sess.runner_released:
                    to_release_runner.append(sess)
                idle_candidates.append((sess.last_active_ts, cid, sess))
            # 超出最大会话容量时按 LRU 淘汰最久未活跃的空闲会话
            if len(self._sessions) > max_sessions and idle_candidates:
                idle_candidates.sort(key=lambda item: item[0])
                excess = len(self._sessions) - max_sessions
                for _, cid, sess in idle_candidates[:excess]:
                    if cid in self._sessions:
                        to_evict.append(sess)
                        self._sessions.pop(cid, None)
                        evicted += 1
        for sess in to_release_runner:
            sess.release_idle_resources()
        for sess in to_evict:
            sess.release_idle_resources()
        if to_release_runner or evicted:
            LOGGER.info(
                "闲置资源回收完成 runner_released=%d sessions_evicted=%d remaining=%d",
                len(to_release_runner),
                evicted,
                len(self._sessions),
            )
        return evicted + len(to_release_runner)

    def cancel_all_active(self) -> List[Tuple[ClientSession, List[str]]]:
        """优雅下线前中止所有客户端运行中的任务并返回清单以便通知前端。"""
        with self._lock:
            sessions = list(self._sessions.values())
        cancelled_pairs: List[Tuple[ClientSession, List[str]]] = []
        for sess in sessions:
            rids = sess.cancel_tasks()
            if rids:
                cancelled_pairs.append((sess, rids))
        return cancelled_pairs

    def close_all(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
        for s in sessions:
            try:
                s.mcp_bridge.close()
            except Exception:
                pass


def load_config(
    config_path: Path,
    *,
    engine_override: Optional[str] = None,
    model_override: Optional[str] = None,
) -> Dict[str, Any]:
    """从配置文件加载设置（向后兼容旧版 config.json，支持多客户端独立覆盖、双引擎配置与 CLI/环境变量切换）。"""
    data: Dict[str, Any] = {}
    if config_path.exists():
        data = json.loads(config_path.read_text(encoding="utf-8"))

    def pick(key: str, env_key: str, default: Any = "") -> Any:
        env_val = os.getenv(env_key)
        if env_val is not None and env_val != "":
            return env_val
        return data.get(key, default)

    mcp_raw = data.get("mcp") if isinstance(data.get("mcp"), dict) else {}
    llm_raw = data.get("llm") if isinstance(data.get("llm"), dict) else {}
    clients_raw = data.get("clients") if isinstance(data.get("clients"), dict) else {}

    ag_raw = llm_raw.get("antigravity") if isinstance(llm_raw.get("antigravity"), dict) else {}
    ds_raw = llm_raw.get("deepseek") if isinstance(llm_raw.get("deepseek"), dict) else {}

    raw_engine = (
        normalize_engine_name(engine_override)
        or normalize_engine_name(os.getenv("LLM_ENGINE"))
        or normalize_engine_name(llm_raw.get("engine"))
        or "auto"
    )
    top_engine = normalize_engine_name(llm_raw.get("engine"))

    top_api_key = str(os.getenv("LLM_API_KEY") or llm_raw.get("api_key") or "").strip()
    top_base_url = str(os.getenv("LLM_BASE_URL") or llm_raw.get("base_url") or "").strip()
    top_model = str(os.getenv("LLM_MODEL") or llm_raw.get("model") or "").strip()
    top_timeout = float(llm_raw.get("timeout_sec", 240))
    top_reasoning = str(os.getenv("LLM_REASONING_EFFORT") or llm_raw.get("reasoning_effort") or "").strip()

    ag_api_key = str(
        os.getenv("ANTIGRAVITY_API_KEY")
        or os.getenv("GEMINI_API_KEY")
        or ag_raw.get("api_key")
        or (top_api_key if top_engine in {"", "auto", "antigravity"} else "")
        or ""
    ).strip()
    ag_model = str(
        os.getenv("ANTIGRAVITY_MODEL")
        or ag_raw.get("model")
        or (top_model if top_engine in {"", "auto", "antigravity"} else "")
        or "gemini-4-hydrogen"
    ).strip()
    ag_base_url = str(
        ag_raw.get("base_url")
        or (top_base_url if top_engine in {"", "auto", "antigravity"} else "")
        or "https://generativelanguage.googleapis.com/v1beta/openai"
    ).strip()
    ag_skills = ag_raw.get("skills_paths") if isinstance(ag_raw.get("skills_paths"), list) else (
        llm_raw.get("skills_paths") if isinstance(llm_raw.get("skills_paths"), list) else []
    )
    ag_allow_shell = bool(ag_raw["allow_shell"]) if "allow_shell" in ag_raw else bool(llm_raw.get("allow_shell", False))

    ds_api_key = str(
        os.getenv("DEEPSEEK_API_KEY")
        or ds_raw.get("api_key")
        or (top_api_key if top_engine == "deepseek" else "")
        or ""
    ).strip()
    ds_model = str(
        os.getenv("DEEPSEEK_MODEL")
        or ds_raw.get("model")
        or (top_model if top_engine == "deepseek" else "")
        or "deepseek-flash"
    ).strip()
    ds_base_url = str(os.getenv("DEEPSEEK_BASE_URL") or ds_raw.get("base_url") or "").strip()
    ds_provider = str(ds_raw.get("provider") or "deepseek-official").strip()
    ds_reasoning = str(os.getenv("DEEPSEEK_REASONING_EFFORT") or ds_raw.get("reasoning_effort") or top_reasoning or "").strip()
    ds_permission = str(os.getenv("DSH_PERMISSION_MODE") or ds_raw.get("permission_mode") or "danger-full-access").strip()
    ds_max_tokens = ds_raw.get("max_tokens") if isinstance(ds_raw.get("max_tokens"), int) else None

    if model_override and str(model_override).strip():
        m_val = str(model_override).strip()
        if raw_engine == "deepseek":
            ds_model = m_val
        elif raw_engine == "antigravity":
            ag_model = m_val
        else:
            top_model = m_val

    has_any_key = bool(top_api_key or ag_api_key or ds_api_key)
    llm_enabled = bool(
        os.getenv("LLM_API_KEY")
        or os.getenv("DEEPSEEK_API_KEY")
        or os.getenv("ANTIGRAVITY_API_KEY")
        or os.getenv("GEMINI_API_KEY")
        or llm_raw.get("enabled", False)
    )
    if "enabled" in llm_raw and not llm_raw.get("enabled") and not (
        os.getenv("LLM_API_KEY") or os.getenv("DEEPSEEK_API_KEY") or os.getenv("ANTIGRAVITY_API_KEY")
    ):
        llm_enabled = False
    elif llm_raw.get("enabled") and not has_any_key:
        llm_enabled = True

    cfg = {
        "broker_host": str(pick("broker_host", "MQTT_BROKER_HOST", "")).strip(),
        "broker_port": int(pick("broker_port", "MQTT_BROKER_PORT", 8883)),
        "transport": str(pick("transport", "MQTT_TRANSPORT", "tcp")).strip().lower(),
        "ws_path": str(pick("ws_path", "MQTT_WS_PATH", "/mqtt")).strip(),
        "username": str(pick("username", "MQTT_USERNAME", "")).strip(),
        "password": str(pick("password", "MQTT_PASSWORD", "")),
        "device_id": str(pick("device_id", "MQTT_DEVICE_ID", "pc01")).strip(),
        "topic_prefix": str(pick("topic_prefix", "MQTT_TOPIC_PREFIX", "ctrl")).strip().strip("/"),
        "app_secret": str(pick("app_secret", "MQTT_APP_SECRET", "")),
        "ca_certs": str(pick("ca_certs", "MQTT_CA_CERTS", "")).strip(),
        "max_skew_sec": int(pick("max_skew_sec", "MQTT_MAX_SKEW_SEC", 60)),
        "keepalive": int(pick("keepalive", "MQTT_KEEPALIVE", 30)),
        "max_file_mb": float(pick("max_file_mb", "MQTT_MAX_FILE_MB", 5.0)),
        "max_workers": max(4, int(pick("max_workers", "MQTT_MAX_WORKERS", 16))),
        "io_workers": max(8, int(pick("io_workers", "MQTT_IO_WORKERS", 24))),
        "per_client_concurrency": max(1, int(pick("per_client_concurrency", "MQTT_PER_CLIENT_CONCURRENCY", 2))),
        "llm_max_concurrency": max(1, int(pick("llm_max_concurrency", "MQTT_LLM_MAX_CONCURRENCY", 8))),
        "max_sessions": max(16, int(pick("max_sessions", "MQTT_MAX_SESSIONS", 64))),
        "session_idle_sec": max(120, int(pick("session_idle_sec", "MQTT_SESSION_IDLE_SEC", 3600))),
        "runner_idle_sec": max(60, int(pick("runner_idle_sec", "MQTT_RUNNER_IDLE_SEC", 300))),
        "warm_runners": max(0, int(pick("warm_runners", "MQTT_WARM_RUNNERS", 6))),
        "warm_runner_idle_sec": max(300, int(pick("warm_runner_idle_sec", "MQTT_WARM_RUNNER_IDLE_SEC", 1800))),
        "warmup_recent_client": str(pick("warmup_recent_client", "MQTT_WARMUP_RECENT", "true")).lower() not in {"0", "false", "no"},
        "max_history_per_client": max(20, int(pick("max_history_per_client", "MQTT_MAX_HISTORY_PER_CLIENT", 300))),
        "heartbeat_sec": max(15, int(pick("heartbeat_sec", "MQTT_HEARTBEAT_SEC", 45))),
        "mqtt_max_inflight": max(20, int(pick("mqtt_max_inflight", "MQTT_MAX_INFLIGHT", 200))),
        "mqtt_max_queued": max(100, int(pick("mqtt_max_queued", "MQTT_MAX_QUEUED", 5000))),
        "clients": clients_raw,
        "mcp": {
            "mcp_dir": str(os.getenv("QINLING_MCP_DIR") or mcp_raw.get("mcp_dir") or "d:/qinling/mcp"),
            "config_path": str(os.getenv("QINLING_MCP_CONFIG") or mcp_raw.get("config_path") or ""),
            "allow_control": bool(
                os.getenv("QINLING_MCP_ALLOW_CONTROL", "").lower() == "true"
                or mcp_raw.get("allow_control", False)
            ),
        },
        "llm": {
            "enabled": llm_enabled,
            "engine": raw_engine,
            "base_url": top_base_url or (ag_base_url if raw_engine == "antigravity" else "https://api.deepseek.com/v1"),
            "api_key": ds_api_key if raw_engine == "deepseek" else (ag_api_key or top_api_key),
            "model": ds_model if raw_engine == "deepseek" else (ag_model if raw_engine == "antigravity" else (top_model or "deepseek-chat")),
            "max_turns": int(llm_raw.get("max_turns", 6)),
            "max_history_turns": max(1, min(int(llm_raw.get("max_history_turns", 1024)), 2048)),
            "timeout_sec": top_timeout,
            "reasoning_effort": top_reasoning,
            "skills_paths": ag_skills,
            "allow_shell": ag_allow_shell,
            "antigravity": {
                "api_key": ag_api_key,
                "model": ag_model,
                "base_url": ag_base_url,
                "skills_paths": ag_skills,
                "allow_shell": ag_allow_shell,
                "timeout_sec": float(ag_raw.get("timeout_sec", top_timeout)),
            },
            "deepseek": {
                "provider": ds_provider,
                "api_key": ds_api_key,
                "model": ds_model,
                "base_url": ds_base_url,
                "reasoning_effort": ds_reasoning,
                "max_tokens": ds_max_tokens,
                "permission_mode": ds_permission,
                "timeout_sec": float(ds_raw.get("timeout_sec", top_timeout)),
            },
        },
    }

    required = ["broker_host", "username", "password", "device_id", "app_secret"]
    missing = [k for k in required if not cfg[k] or "CHANGE_ME" in str(cfg[k])]
    if missing:
        raise ValueError(
            f"配置不完整，请复制 config.example.json 为 config.json 并填写: {', '.join(missing)}"
        )
    return cfg


class RemoteControlAgent:
    """局域网电脑端多客户端解耦 MQTT 守护服务。"""

    def __init__(self, cfg: Dict[str, Any], base_dir: Optional[Path] = None) -> None:
        if mqtt is None:
            raise RuntimeError("未安装 paho-mqtt，请先执行: pip install -r requirements.txt")

        self.cfg = cfg
        self.base_dir = base_dir or Path(__file__).resolve().parent
        configure_file_logging(self.base_dir / "data" / "logs")
        self.reports_root = self.base_dir / "data" / "reports"
        self.history = TaskHistoryStore(
            self.base_dir / "data" / "history.db",
            max_tasks_per_client=int(cfg.get("max_history_per_client", 300)),
        )
        self.sessions = ClientSessionManager(cfg, self.reports_root, history_store=self.history)

        self.device_id = cfg["device_id"]
        prefix = cfg["topic_prefix"]
        self.topic_status = f"{prefix}/{self.device_id}/status"
        self.topic_cmd_legacy = f"{prefix}/{self.device_id}/cmd"
        self.topic_cmd_wildcard = f"{prefix}/{self.device_id}/cmd/+"
        self.topic_screen_req_wildcard = f"{prefix}/{self.device_id}/screen_req/+/+"

        self.chat_executor = ThreadPoolExecutor(
            max_workers=cfg["max_workers"],
            thread_name_prefix="pc-chat",
        )
        # 兼容既有属性名，确保测试与外部调用方无缝衔接
        self.executor = self.chat_executor
        self.io_executor = ThreadPoolExecutor(
            max_workers=int(cfg.get("io_workers", 24)),
            thread_name_prefix="pc-io",
        )
        self._llm_max_concurrency = max(1, int(cfg.get("llm_max_concurrency", 8)))
        self._llm_sem = threading.Semaphore(self._llm_max_concurrency)
        self._llm_queue_lock = threading.Lock()
        self._llm_waiting = 0
        self._chunk_cache_lock = threading.Lock()
        self._chunk_cache: "OrderedDict[Tuple[str, str, bool], Dict[str, Any]]" = OrderedDict()
        self._coalesce_lock = threading.Lock()
        self._screen_fetch_recent: Dict[Tuple[str, str], float] = {}
        self._stopping = False
        self._stop_event = threading.Event()
        self._connected = False
        self._housekeeping_thread: Optional[threading.Thread] = None

        # 使用固定 client_id（不含 PID），结合本地 SingleInstanceLock 从协议与进程双层杜绝同机双开抢单
        client_id = f"pc_{self.device_id}_{socket.gethostname()}"[:60]
        transport = "websockets" if cfg["transport"] == "websockets" else "tcp"

        if hasattr(mqtt, "CallbackAPIVersion"):
            self.client = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id=client_id,
                transport=transport,
                protocol=mqtt.MQTTv311,
            )
        else:
            self.client = mqtt.Client(
                client_id=client_id,
                transport=transport,
                protocol=mqtt.MQTTv311,
            )

        if transport == "websockets":
            self.client.ws_set_options(path=cfg["ws_path"])

        self.client.username_pw_set(cfg["username"], cfg["password"])

        ca_certs = cfg["ca_certs"] if cfg["ca_certs"] else None
        self.client.tls_set(ca_certs=ca_certs, tls_version=ssl.PROTOCOL_TLS_CLIENT)
        self.client.tls_insecure_set(False)

        will_payload = json.dumps(
            {"state": "offline", "device_id": self.device_id, "reason": "lwt"},
            separators=(",", ":"),
        )
        self.client.will_set(self.topic_status, payload=will_payload, qos=1, retain=True)
        self.client.reconnect_delay_set(min_delay=1, max_delay=30)
        if hasattr(self.client, "max_inflight_messages_set"):
            self.client.max_inflight_messages_set(int(cfg.get("mqtt_max_inflight", 200)))
        if hasattr(self.client, "max_queued_messages_set"):
            self.client.max_queued_messages_set(int(cfg.get("mqtt_max_queued", 5000)))

        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    def _publish_json(
        self,
        topic: str,
        obj: Dict[str, Any],
        qos: int = 1,
        retain: bool = False,
        compress: bool = True,
    ) -> Any:
        raw_bytes = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        payload: Any = raw_bytes
        # 对 >= 2KB 的非保留下行 JSON（resp / history_list / history_get_item 等）启用原生二进制 gzip 帧（零 Base64 膨胀）
        if compress and not retain and len(raw_bytes) >= JSON_GZIP_MIN_BYTES:
            gz_bytes = gzip.compress(raw_bytes, compresslevel=6)
            if len(gz_bytes) < int(len(raw_bytes) * 0.82):
                payload = gz_bytes
        return self.client.publish(topic, payload=payload, qos=qos, retain=retain)

    def _available_engines(self) -> List[str]:
        llm = self.cfg.get("llm", {})
        if not llm.get("enabled"):
            return []
        ready: List[str] = []
        ds_cfg = llm.get("deepseek") if isinstance(llm.get("deepseek"), dict) else {}
        if is_deepseek_harness_available() and str(ds_cfg.get("api_key", "")).strip() and str(ds_cfg.get("model", "")).strip():
            ready.append("deepseek")
        ag_cfg = llm.get("antigravity") if isinstance(llm.get("antigravity"), dict) else {}
        if is_antigravity_sdk_available() and str(ag_cfg.get("api_key", "")).strip() and str(ag_cfg.get("model", "")).strip():
            ready.append("antigravity")
        return ready

    def _default_engine(self) -> str:
        llm = self.cfg.get("llm", {})
        eng = normalize_engine_name(llm.get("engine")) or "auto"
        avail = self._available_engines()
        if eng != "auto":
            return eng
        return avail[0] if avail else "openai_compat"

    def _llm_ready(self) -> bool:
        llm = self.cfg.get("llm", {})
        if not llm.get("enabled"):
            return False
        if self._available_engines():
            return True
        return bool(llm.get("base_url") and llm.get("api_key") and llm.get("model"))

    def _publish_status(self, state: str, reason: str = "") -> None:
        st = self.sessions.stats()
        avail_engines = self._available_engines()
        info = self._publish_json(
            self.topic_status,
            {
                "state": state,
                "device_id": self.device_id,
                "hostname": socket.gethostname(),
                "ts": int(time.time()),
                "reason": reason,
                "llm_ready": self._llm_ready(),
                "default_engine": self._default_engine(),
                "available_engines": avail_engines,
                "multi_client": True,
                "sessions": st["session_count"],
                "active_tasks": st["active_tasks"],
                "uptime_sec": round(time.monotonic() - START_MONO, 1),
            },
            qos=1,
            retain=True,
        )
        if state == "offline":
            try:
                info.wait_for_publish(timeout=2.0)
            except Exception:
                pass

    def _emit_progress(
        self,
        session: ClientSession,
        req_id: str,
        seq: int,
        stage: str,
        text: str,
        percent: int,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        now_ts = int(time.time())
        pct_clamped = max(0, min(100, int(percent)))
        payload: Dict[str, Any] = {
            "req_id": req_id,
            "client_id": session.client_id,
            "seq": seq,
            "stage": stage,
            "text": text,
            "percent": pct_clamped,
            "ts": now_ts,
        }
        if extra:
            payload.update(extra)
        if stage != "start":
            stamp = time.strftime("%H:%M:%S", time.localtime(now_ts))
            session.append_active_log(req_id, f"{stamp} [{pct_clamped}%] {text}", pct_clamped)
        # 关键生命周期阶段保留 QoS 1 确保不丢；高频思考/传输进度改用 QoS 0 显著压低 Serverless 150 屏扇出开销
        prog_qos = 1 if stage in PROGRESS_QOS1_STAGES else 0
        self._publish_json(
            session.topic_progress,
            payload,
            qos=prog_qos,
            retain=False,
        )

    def _publish_resp(
        self,
        session: ClientSession,
        req_id: str,
        code: int,
        message: str,
        data: Dict[str, Any],
        topic_override: Optional[str] = None,
    ) -> None:
        self._publish_json(
            topic_override or session.topic_resp,
            {
                "req_id": req_id,
                "client_id": session.client_id,
                "ts": int(time.time()),
                "code": code,
                "msg": message,
                "data": data,
            },
            qos=1,
            retain=False,
        )

    def _get_prepared_file_chunks(
        self,
        file_meta: Dict[str, Any],
        *,
        allow_gzip: bool = True,
    ) -> Dict[str, Any]:
        """读取并缓存热点文件的压缩分片列表（LRU 24 份），150 屏同拉最新报告零重复读盘与压缩。"""
        file_id = str(file_meta.get("file_id") or "")
        sha = str(file_meta.get("sha256") or "")
        cache_key = (file_id, sha, bool(allow_gzip))
        cache = getattr(self, "_chunk_cache", None)
        cache_lock = getattr(self, "_chunk_cache_lock", None)
        if cache is not None and cache_lock is not None and file_id and sha:
            with cache_lock:
                hit = cache.get(cache_key)
                if hit is not None:
                    cache.move_to_end(cache_key)
                    return hit

        file_path = Path(file_meta["path"])
        raw_bytes = file_path.read_bytes()
        max_bytes = int(self.cfg["max_file_mb"] * 1024 * 1024)
        if len(raw_bytes) > max_bytes:
            raise ValueError(
                f"报告文件过大 ({round(len(raw_bytes) / 1024 / 1024, 2)} MB > {self.cfg['max_file_mb']} MB 上限)"
            )

        ext = (str(file_meta.get("format") or "") or Path(file_meta.get("filename", "")).suffix.lstrip(".")).lower()
        wire_bytes = raw_bytes
        encoding = "raw"
        if allow_gzip and ext in GZIP_COMPRESSIBLE_EXTS and len(raw_bytes) >= GZIP_MIN_BYTES:
            gz_bytes = gzip.compress(raw_bytes, compresslevel=6)
            if len(gz_bytes) < int(len(raw_bytes) * 0.85):
                wire_bytes = gz_bytes
                encoding = "gzip"

        prepared = {
            "raw_size": len(raw_bytes),
            "wire_size": len(wire_bytes),
            "encoding": encoding,
            "chunks": slice_file_chunks(wire_bytes, CHUNK_RAW_BYTES),
        }
        if cache is not None and cache_lock is not None and file_id and sha:
            with cache_lock:
                cache[cache_key] = prepared
                cache.move_to_end(cache_key)
                while len(cache) > CHUNK_CACHE_MAX_ITEMS:
                    cache.popitem(last=False)
        return prepared

    def _send_file_chunks(
        self,
        session: ClientSession,
        req_id: str,
        file_meta: Dict[str, Any],
        progress_seq_start: int = 90,
        cancel_event: Optional[threading.Event] = None,
        topic_override: Optional[str] = None,
        emit_transfer_progress: bool = True,
        source: str = "chat",
        chunk_indices: Optional[List[int]] = None,
        allow_gzip: bool = True,
    ) -> None:
        if cancel_event is not None and cancel_event.is_set():
            raise TaskCancelledError("任务已被用户中止")
        prepared = self._get_prepared_file_chunks(file_meta, allow_gzip=allow_gzip)
        chunks: List[str] = prepared["chunks"]
        raw_size = int(prepared["raw_size"])
        wire_size = int(prepared["wire_size"])
        encoding = str(prepared["encoding"])
        total = len(chunks)
        if chunk_indices is not None:
            valid_indices = sorted({int(i) for i in chunk_indices if isinstance(i, int) and 0 <= i < total})
        else:
            valid_indices = list(range(total))
        target_topic = topic_override or session.topic_file
        for sent_n, idx in enumerate(valid_indices):
            b64_part = chunks[idx]
            if cancel_event is not None and cancel_event.is_set():
                raise TaskCancelledError("任务已被用户中止")
            info = self._publish_json(
                target_topic,
                {
                    "req_id": req_id,
                    "client_id": session.client_id,
                    "source": source,
                    "file_id": file_meta["file_id"],
                    "filename": file_meta["filename"],
                    "mime": file_meta["mime"],
                    "format": file_meta.get("format", ""),
                    "size": raw_size,
                    "wire_size": wire_size,
                    "encoding": encoding,
                    "sha256": file_meta["sha256"],
                    "chunk_idx": idx,
                    "total_chunks": total,
                    "data_b64": b64_part,
                },
                qos=1,
                retain=False,
                compress=(encoding != "gzip"),
            )
            try:
                info.wait_for_publish(timeout=5.0)
            except Exception:
                pass
            if emit_transfer_progress:
                pct = 90 + int(((sent_n + 1) / max(1, len(valid_indices))) * 9)
                self._emit_progress(
                    session,
                    req_id,
                    session.next_seq(req_id),
                    "transfer",
                    f"正在回传 {file_meta['filename']} ({sent_n + 1}/{len(valid_indices)})",
                    pct,
                )
            if total > 4 and (sent_n + 1) % 6 == 0:
                time.sleep(0.01)

    def _on_connect(self, client: Any, _userdata: Any, _flags: Any, reason_code: Any, *_extra: Any) -> None:
        is_ok = (reason_code == 0) if isinstance(reason_code, int) else (not getattr(reason_code, "is_failure", False))
        if not is_ok:
            LOGGER.error("连接 Broker 被拒绝: reason_code=%s", reason_code)
            return

        LOGGER.info(
            "已连接 Broker (%s:%s), 订阅多客户端指令主题: %s, %s & 只读投屏主题: %s",
            self.cfg["broker_host"],
            self.cfg["broker_port"],
            self.topic_cmd_wildcard,
            self.topic_cmd_legacy,
            self.topic_screen_req_wildcard,
        )
        client.subscribe(
            [
                (self.topic_cmd_wildcard, 1),
                (self.topic_cmd_legacy, 1),
                (self.topic_screen_req_wildcard, 1),
            ]
        )
        self._connected = True
        self._publish_status("online", "connected")

    def _on_disconnect(self, _client: Any, _userdata: Any, *args: Any) -> None:
        self._connected = False
        if self._stopping:
            LOGGER.info("已主动断开连接")
            return
        LOGGER.warning("与 Broker 断开连接 (%s)，将按指数退避自动重连...", args)

    def _on_message(self, _client: Any, _userdata: Any, msg: Any) -> None:
        is_screen_req, target_cid, screen_id = parse_screen_req_topic(
            msg.topic, self.cfg["topic_prefix"], self.device_id
        )
        if is_screen_req and target_cid and screen_id:
            raw_screen = msg.payload.decode("utf-8", errors="replace")
            self._handle_screen_request(target_cid, screen_id, raw_screen)
            return

        valid_topic, topic_cid = parse_cmd_topic(msg.topic, self.cfg["topic_prefix"], self.device_id)
        if not valid_topic:
            LOGGER.warning("忽略非法指令主题: %s", msg.topic)
            return

        session = self.sessions.get_or_create(topic_cid)
        raw = msg.payload.decode("utf-8", errors="replace")
        code, message, parsed, req_id = verify_request(
            raw_payload=raw,
            app_secret=session.app_secret,
            replay_guard=session.replay_guard,
            max_skew_sec=self.cfg["max_skew_sec"],
            expected_client_id=topic_cid,
        )
        if code != 0 or parsed is None:
            LOGGER.warning("指令被拒绝 client=%s code=%s msg=%s req_id=%s", session.client_id, code, message, req_id)
            self._publish_resp(session, req_id, code, message, {})
            return

        # 高优先级中止通道：绕过并发槽限制，立刻中止当前客户端自己的运行中任务
        if parsed["action"] == "cancel":
            target_rid = str(parsed["params"].get("target_req_id") or "").strip() or None
            cancelled_ids = session.cancel_tasks(target_req_id=target_rid)
            LOGGER.info("收到中止指令 client=%s target=%s cancelled=%s", session.client_id, target_rid, cancelled_ids)
            self._publish_resp(
                session,
                req_id,
                0,
                "ok",
                {"cancelled_req_ids": cancelled_ids, "count": len(cancelled_ids)},
            )
            return

        # 高优先级运行中修正/补充通道：绕过并发槽限制，实时热注入到当前客户端正在执行的任务
        if parsed["action"] == "steer":
            steer_text = str(parsed["params"].get("text") or "").strip()
            target_rid = str(parsed["params"].get("target_req_id") or "").strip() or None
            injected, mode, matched_rid = session.steer_task(steer_text, target_req_id=target_rid)
            LOGGER.info(
                "收到运行中插入指令 client=%s target=%s injected=%s mode=%s text=%s",
                session.client_id,
                matched_rid or target_rid,
                injected,
                mode,
                steer_text[:60],
            )
            if injected and matched_rid:
                self._emit_progress(
                    session,
                    matched_rid,
                    session.next_seq(matched_rid),
                    "steer",
                    f"已插入补充/修正指令（{mode}）: {steer_text[:80]}",
                    35,
                    extra={"steer_text": steer_text, "steer_mode": mode},
                )
            self._publish_resp(
                session,
                req_id,
                0,
                "ok",
                {"injected": injected, "mode": mode, "target_req_id": matched_rid},
            )
            return

        # 每个客户端独立并发配额，防止单客户端洪峰拖垮其他客户端
        if not session.try_acquire():
            LOGGER.warning("客户端并发超限 client=%s req_id=%s", session.client_id, req_id)
            self._publish_resp(session, req_id, 429, "too many concurrent tasks for this client", {})
            return

        cancel_event = session.register_cancel(req_id)
        target_pool = self.chat_executor if parsed["action"] == "chat" else self.io_executor
        target_pool.submit(self._execute_async, session, parsed, cancel_event)

    def _handle_screen_request(self, target_cid: str, screen_id: str, raw_payload: str) -> None:
        """处理只读大屏的定向查询（仅允许 history_list / history_get_item / history_fetch_file，运行在独立 IO 线程池）。"""
        prefix = self.cfg["topic_prefix"]
        resp_topic = f"{prefix}/{self.device_id}/screen_resp/{target_cid}/{screen_id}"
        file_topic = f"{prefix}/{self.device_id}/screen_file/{target_cid}/{screen_id}"

        session = self.sessions.get_or_create(target_cid)
        guard = session.get_screen_replay_guard(screen_id)
        code, message, parsed, req_id = verify_screen_request(
            raw_payload=raw_payload,
            app_secret=session.app_secret,
            replay_guard=guard,
            target_client_id=target_cid,
            screen_id=screen_id,
            max_skew_sec=self.cfg["max_skew_sec"],
        )
        if code != 0 or parsed is None:
            LOGGER.warning(
                "只读大屏请求被拒绝 target=%s screen=%s code=%s msg=%s req_id=%s",
                target_cid,
                screen_id,
                code,
                message,
                req_id,
            )
            self._publish_resp(session, req_id, code, message, {}, topic_override=resp_topic)
            return

        self.io_executor.submit(self._execute_screen_async, session, parsed, resp_topic, file_topic)

    def _execute_screen_async(
        self,
        session: ClientSession,
        parsed: Dict[str, Any],
        resp_topic: str,
        file_topic: str,
    ) -> None:
        """在工作线程中执行只读大屏查询，结果和文件分片仅定向回传给请求该数据的单块大屏。"""
        req_id = parsed["req_id"]
        action = parsed["action"]
        params = parsed["params"]
        try:
            if action == "history_list":
                summary_only = bool(params.get("summary_only", True))
                items = self.history.list_tasks(
                    keyword=str(params.get("keyword", "")),
                    limit=min(100, max(1, int(params.get("limit", 40)))),
                    client_id=session.client_id,
                    start_ts=int(params["start_ts"]) if params.get("start_ts") else None,
                    end_ts=int(params["end_ts"]) if params.get("end_ts") else None,
                    summary_only=summary_only,
                )
                self._publish_resp(
                    session,
                    req_id,
                    0,
                    "ok",
                    {
                        "items": items,
                        "count": len(items),
                        "active_tasks": session.get_active_snapshots(),
                        "source": "screen_history",
                    },
                    topic_override=resp_topic,
                )
                return
            if action == "history_get_item":
                target_rid = str(params.get("req_id", "")).strip()
                item = self.history.get_task_detail(target_rid, client_id=session.client_id)
                if item is None:
                    self._publish_resp(session, req_id, 404, f"task not found: {target_rid}", {}, topic_override=resp_topic)
                    return
                self._publish_resp(
                    session,
                    req_id,
                    0,
                    "ok",
                    {"item": item, "source": "screen_detail"},
                    topic_override=resp_topic,
                )
                return
            if action == "history_fetch_file":
                file_id = str(params.get("file_id", "")).strip()
                if not file_id:
                    self._publish_resp(session, req_id, 400, "missing file_id", {}, topic_override=resp_topic)
                    return
                rec = self.history.get_file_record(file_id, client_id=session.client_id)
                if not rec or not rec.get("file_path") or not Path(rec["file_path"]).exists():
                    self._publish_resp(session, req_id, 404, f"file not found: {file_id}", {}, topic_override=resp_topic)
                    return
                file_meta = {
                    "file_id": rec["file_id"],
                    "filename": rec["filename"],
                    "path": rec["file_path"],
                    "mime": rec["mime"],
                    "format": Path(rec["filename"]).suffix.lstrip("."),
                    "size": rec["file_size"],
                    "sha256": rec["sha256"],
                }
                req_chunks = params.get("chunk_indices")
                chunk_indices = req_chunks if isinstance(req_chunks, list) else None
                # 150 屏抗惊群：同一 target_cid 在 1.5s 窗口内多屏拉同一份完整文件时，自动合并走共享通道由 Broker 扇出
                target_file_topic = file_topic
                skip_duplicate_send = False
                if chunk_indices is None and bool(params.get("allow_coalesce", False)):
                    now_m = time.monotonic()
                    ckey = (session.client_id, file_id)
                    with self._coalesce_lock:
                        # 清理过期窗口
                        for k_old, ts_old in list(self._screen_fetch_recent.items()):
                            if now_m - ts_old > 10.0:
                                self._screen_fetch_recent.pop(k_old, None)
                        prev_ts = self._screen_fetch_recent.get(ckey, 0.0)
                        if prev_ts > 0 and (now_m - prev_ts) <= COALESCE_WINDOW_SEC:
                            # 已有同组广播在途，走共享频道合并（不重复发 150 遍）
                            skip_duplicate_send = True
                        else:
                            self._screen_fetch_recent[ckey] = now_m
                            target_file_topic = session.topic_file
                if not skip_duplicate_send:
                    self._send_file_chunks(
                        session,
                        req_id,
                        file_meta,
                        topic_override=target_file_topic,
                        emit_transfer_progress=False,
                        source="screen_broadcast" if target_file_topic == session.topic_file else "screen_fetch",
                        chunk_indices=chunk_indices,
                    )
                self._publish_resp(
                    session,
                    req_id,
                    0,
                    "ok",
                    {
                        "source": "screen_fetch",
                        "file": {
                            "file_id": file_meta["file_id"],
                            "filename": file_meta["filename"],
                            "format": file_meta["format"],
                            "mime": file_meta["mime"],
                            "size": file_meta["size"],
                            "sha256": file_meta["sha256"],
                        },
                    },
                    topic_override=resp_topic,
                )
                return
            self._publish_resp(session, req_id, 403, f"read-only screen: action '{action}' forbidden", {}, topic_override=resp_topic)
        except Exception as exc:
            LOGGER.exception("只读大屏查询异常 client=%s screen=%s req_id=%s", session.client_id, parsed.get("screen_id"), req_id)
            self._publish_resp(session, req_id, 500, f"screen handler error: {exc}", {}, topic_override=resp_topic)

    def _execute_async(
        self,
        session: ClientSession,
        parsed: Dict[str, Any],
        cancel_event: Optional[threading.Event] = None,
    ) -> None:
        req_id = parsed["req_id"]
        action = parsed["action"]
        params = parsed["params"]

        try:
            if action == "chat":
                self._handle_chat_action(session, req_id, params, cancel_event=cancel_event)
                return
            if action == "history_list":
                summary_only = bool(params.get("summary_only", True))
                items = self.history.list_tasks(
                    keyword=str(params.get("keyword", "")),
                    limit=int(params.get("limit", 30)),
                    client_id=session.client_id,
                    start_ts=int(params["start_ts"]) if params.get("start_ts") else None,
                    end_ts=int(params["end_ts"]) if params.get("end_ts") else None,
                    summary_only=summary_only,
                )
                self._publish_resp(
                    session,
                    req_id,
                    0,
                    "ok",
                    {
                        "items": items,
                        "count": len(items),
                        "active_tasks": session.get_active_snapshots(),
                    },
                )
                return
            if action == "history_get_item":
                target_rid = str(params.get("req_id", "")).strip()
                item = self.history.get_task_detail(target_rid, client_id=session.client_id)
                if item is None:
                    self._publish_resp(session, req_id, 404, f"task not found: {target_rid}", {})
                    return
                self._publish_resp(session, req_id, 0, "ok", {"item": item, "source": "history_detail"})
                return
            if action == "history_delete":
                target_rid = str(params.get("req_id", "")).strip()
                deleted = self.history.delete_task(target_rid, client_id=session.client_id)
                LOGGER.info("定点删除历史 client=%s req_id=%s deleted=%s", session.client_id, target_rid, deleted)
                self._publish_resp(session, req_id, 0, "ok", {"req_id": target_rid, "deleted": deleted})
                return
            if action == "history_clear":
                cleared_count = self.history.clear_tasks(client_id=session.client_id)
                session.mcp_bridge.clear_history()
                LOGGER.info("清空客户端历史 client=%s count=%d", session.client_id, cleared_count)
                self._publish_resp(session, req_id, 0, "ok", {"cleared": cleared_count})
                return
            if action == "history_fetch_file":
                self._handle_fetch_history_file(session, req_id, params, cancel_event=cancel_event)
                return

            handler = ACTION_HANDLERS.get(action)
            if handler is None:
                available = sorted(
                    list(ACTION_HANDLERS.keys())
                    + ["chat", "cancel", "steer", "history_list", "history_delete", "history_clear", "history_fetch_file"]
                )
                self._publish_resp(session, req_id, 404, f"unknown action: {action}", {"available": available})
                return

            result = handler(params)
            LOGGER.info("指令执行成功 client=%s action=%s req_id=%s", session.client_id, action, req_id)
            self._publish_resp(session, req_id, 0, "ok", result)
        except TaskCancelledError:
            LOGGER.info("指令已被用户中止 client=%s action=%s req_id=%s", session.client_id, action, req_id)
            self._emit_progress(session, req_id, 998, "cancelled", "指令已由用户中止", 100)
            self._publish_resp(session, req_id, 499, "任务已中止", {"cancelled": True})
        except Exception as exc:
            LOGGER.exception("异步任务异常 client=%s action=%s req_id=%s", session.client_id, action, req_id)
            self._emit_progress(session, req_id, 999, "error", f"执行失败: {exc}", 100)
            self._publish_resp(session, req_id, 500, f"handler error: {exc}", {})
        finally:
            session.unregister_cancel(req_id)
            session.release()

    def _handle_chat_action(
        self,
        session: ClientSession,
        req_id: str,
        params: Dict[str, Any],
        cancel_event: Optional[threading.Event] = None,
    ) -> None:
        user_text = str(params.get("text", "")).strip()
        engine_override = normalize_engine_name(params.get("engine")) or None
        output_format = str(params.get("output_format", "html")).strip().lower()
        if output_format == "word":
            output_format = "docx"
        if output_format not in {"html", "pdf", "docx", "none"}:
            output_format = "html"

        def on_progress(stage: str, text: str, percent: int) -> None:
            if cancel_event is not None and cancel_event.is_set():
                raise TaskCancelledError("任务已被用户中止")
            self._emit_progress(session, req_id, session.next_seq(req_id), stage, text, percent)

        used_engine = session.mcp_bridge._resolve_llm_engine(engine_override=engine_override)
        session.start_active_task(
            req_id,
            prompt=user_text,
            engine=used_engine,
            output_format=output_format,
        )
        # 任务启动第一时间广播指令元信息，便于绑定该手机的 N 块只读大屏同步生成提问卡片
        self._emit_progress(
            session,
            req_id,
            0,
            "start",
            f"开始执行: {user_text[:80]}",
            5,
            extra={
                "prompt": user_text,
                "engine": used_engine,
                "output_format": output_format,
            },
        )

        # 全局 LLM 并发闸门：防 30 人同时提问打爆上游 API 429 或本机重计算 CPU；支持排队透明提示与秒级取消
        sem = getattr(self, "_llm_sem", None)
        acquired_llm = False
        if sem is not None:
            acquired_llm = sem.acquire(blocking=False)
            if not acquired_llm:
                with self._llm_queue_lock:
                    self._llm_waiting += 1
                    pos = self._llm_waiting
                try:
                    on_progress("queued", f"系统繁忙，当前排队中（第 {pos} 位）...", 6)
                    while not acquired_llm:
                        if cancel_event is not None and cancel_event.is_set():
                            raise TaskCancelledError("任务已被用户中止")
                        acquired_llm = sem.acquire(timeout=0.35)
                finally:
                    with self._llm_queue_lock:
                        self._llm_waiting = max(0, self._llm_waiting - 1)
        try:
            session.mark_llm_active()
            reply_text, report, steps = session.mcp_bridge.handle_chat(
                user_text,
                emit_progress=on_progress,
                cancel_event=cancel_event,
                engine_override=engine_override,
            )
            session.mark_llm_active()
        finally:
            if sem is not None and acquired_llm:
                sem.release()

        if cancel_event is not None and cancel_event.is_set():
            raise TaskCancelledError("任务已被用户中止")

        # 若 AI 生成了交互式可视化网页（raw_html），即使前端选「仅文字」也自动下发 .html 以便结果页直接渲染
        effective_format = output_format
        if report.raw_html and effective_format == "none":
            effective_format = "html"

        file_meta: Optional[Dict[str, Any]] = None
        if effective_format != "none":
            on_progress("export", f"正在生成 {effective_format.upper()} 报告...", 88)
            base_name = f"rpt_{time.strftime('%Y%m%d_%H%M%S')}_{req_id[:8]}"
            file_meta = export_report(report, effective_format, session.reports_dir, base_name)
            self._send_file_chunks(
                session,
                req_id,
                file_meta,
                cancel_event=cancel_event,
            )

        steers = session.get_steers(req_id)
        stored_prompt = user_text if not steers else (user_text + "\n" + "\n".join(f"↳ {s}" for s in steers))
        self.history.save_task(
            req_id=req_id,
            client_id=session.client_id,
            user_text=stored_prompt,
            output_format=effective_format,
            status="ok",
            reply_text=reply_text,
            progress_logs=steps,
            file_meta=file_meta,
        )

        on_progress("done", "全部处理完成", 100)
        resp_data: Dict[str, Any] = {
            "source": "chat",
            "prompt": user_text,
            "reply": reply_text,
            "steps": steps,
            "output_format": effective_format,
            "engine": used_engine,
            "steers": steers,
        }
        if file_meta:
            resp_data["file"] = {
                "file_id": file_meta["file_id"],
                "filename": file_meta["filename"],
                "format": file_meta["format"],
                "mime": file_meta["mime"],
                "size": file_meta["size"],
                "sha256": file_meta["sha256"],
            }
        LOGGER.info(
            "对话指令完成 client=%s req_id=%s engine=%s format=%s",
            session.client_id,
            req_id,
            used_engine,
            output_format,
        )
        self._publish_resp(session, req_id, 0, "ok", resp_data)

    def _handle_fetch_history_file(
        self,
        session: ClientSession,
        req_id: str,
        params: Dict[str, Any],
        cancel_event: Optional[threading.Event] = None,
    ) -> None:
        file_id = str(params.get("file_id", "")).strip()
        if not file_id:
            self._publish_resp(session, req_id, 400, "missing file_id", {})
            return
        # 严格校验文件归属当前 client_id，杜绝跨客户端越权读取
        rec = self.history.get_file_record(file_id, client_id=session.client_id)
        if not rec or not rec.get("file_path") or not Path(rec["file_path"]).exists():
            self._publish_resp(session, req_id, 404, f"file not found: {file_id}", {})
            return

        file_meta = {
            "file_id": rec["file_id"],
            "filename": rec["filename"],
            "path": rec["file_path"],
            "mime": rec["mime"],
            "format": Path(rec["filename"]).suffix.lstrip("."),
            "size": rec["file_size"],
            "sha256": rec["sha256"],
        }
        req_chunks = params.get("chunk_indices")
        chunk_indices = req_chunks if isinstance(req_chunks, list) else None
        self._send_file_chunks(
            session,
            req_id,
            file_meta,
            progress_seq_start=1,
            cancel_event=cancel_event,
            source="history_fetch",
            chunk_indices=chunk_indices,
        )
        self._publish_resp(
            session,
            req_id,
            0,
            "ok",
            {
                "source": "history_fetch",
                "file": {
                    "file_id": file_meta["file_id"],
                    "filename": file_meta["filename"],
                    "format": file_meta["format"],
                    "mime": file_meta["mime"],
                    "size": file_meta["size"],
                    "sha256": file_meta["sha256"],
                }
            },
        )

    def _housekeeping_loop(self) -> None:
        """后台轻维护线程：定时发布在线心跳与热池保活/两级回收闲置子进程。"""
        hb_sec = max(15.0, float(self.cfg.get("heartbeat_sec", 45)))
        idle_sec = max(120.0, float(self.cfg.get("session_idle_sec", 3600)))
        runner_idle_sec = max(60.0, float(self.cfg.get("runner_idle_sec", 300)))
        warm_runners = max(0, int(self.cfg.get("warm_runners", 6)))
        warm_runner_idle_sec = max(runner_idle_sec, float(self.cfg.get("warm_runner_idle_sec", 1800)))
        max_sessions = max(16, int(self.cfg.get("max_sessions", 64)))
        while not self._stop_event.wait(hb_sec):
            try:
                self.sessions.reap_idle_sessions(
                    idle_sec=idle_sec,
                    runner_idle_sec=runner_idle_sec,
                    warm_runners=warm_runners,
                    warm_runner_idle_sec=warm_runner_idle_sec,
                    max_sessions=max_sessions,
                )
            except Exception as exc:
                LOGGER.warning("闲置会话回收异常: %s", exc)
            if self._connected and not self._stopping:
                try:
                    self._publish_status("online", "heartbeat")
                except Exception:
                    pass

    def _warmup_recent_session_async(self) -> None:
        """启动后后台静默预热最近活跃的 1 个主客户端引擎，消除首问 20~35s 冷启动等待。"""
        if self._stopping or not self._llm_ready() or not self.cfg.get("warmup_recent_client", True):
            return
        try:
            recent = self.history.list_tasks(limit=1, summary_only=True)
            if not recent:
                return
            cid = sanitize_client_id(recent[0].get("client_id"))
            if not cid or cid == "default":
                return
            t0 = time.perf_counter()
            sess = self.sessions.get_or_create(cid)
            if sess.mcp_bridge.warmup_default_engine():
                sess.mark_llm_active()
                LOGGER.info("后台预热最近活跃会话引擎完成 client_id=%s elapsed=%.1fs", cid, time.perf_counter() - t0)
        except Exception as exc:
            LOGGER.debug("后台预热会话跳过: %s", exc)

    def stop(self) -> None:
        """优雅下线：先通知运行中任务中止、再更新 offline 保留消息并释放子进程。"""
        if self._stopping:
            return
        self._stopping = True
        self._stop_event.set()
        LOGGER.info("正在优雅下线...")
        try:
            cancelled_pairs = self.sessions.cancel_all_active()
            for sess, rids in cancelled_pairs:
                for rid in rids:
                    try:
                        self._emit_progress(sess, rid, sess.next_seq(rid), "cancelled", "服务端正在重启，任务已中止", 100)
                        self._publish_resp(sess, rid, 499, "服务端重启，任务已中止", {"cancelled": True})
                    except Exception:
                        pass
            self.sessions.close_all()
            self._publish_status("offline", "shutdown")
            self.client.disconnect()
            self.chat_executor.shutdown(wait=False, cancel_futures=True)
            self.io_executor.shutdown(wait=False, cancel_futures=True)
        except Exception:
            pass

    def run(self) -> None:
        """启动阻塞主循环（内置首次连接重试、定时心跳、闲置回收与断线自动重连）。"""
        LOGGER.info(
            "启动电脑端多客户端 MCP 守护进程 device_id=%s max_workers=%d per_client=%d llm_ready=%s default_engine=%s available_engines=%s",
            self.device_id,
            self.cfg["max_workers"],
            self.cfg["per_client_concurrency"],
            self._llm_ready(),
            self._default_engine(),
            self._available_engines(),
        )
        self._housekeeping_thread = threading.Thread(
            target=self._housekeeping_loop,
            name="pc-housekeeping",
            daemon=True,
        )
        self._housekeeping_thread.start()
        if self._llm_ready() and self.cfg.get("warmup_recent_client", True):
            threading.Thread(
                target=self._warmup_recent_session_async,
                name="pc-warmup",
                daemon=True,
            ).start()
        self.client.connect_async(
            host=self.cfg["broker_host"],
            port=self.cfg["broker_port"],
            keepalive=self.cfg["keepalive"],
        )
        self.client.loop_forever(retry_first_connection=True)


class SingleInstanceLock:
    """跨平台内核级单实例进程锁（进程退出或崩溃时由操作系统自动释放，杜绝同机双开抢单）。"""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)
        self._fp: Any = None

    def acquire(self) -> bool:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fp = open(self.lock_path, "a+", encoding="utf-8")
        try:
            fp.seek(0)
            if os.name == "nt":
                import msvcrt

                # 保证文件至少 1 字节，以便 Windows 字节区段锁可靠生效
                fp.seek(0, os.SEEK_END)
                if fp.tell() == 0:
                    fp.write(" ")
                    fp.flush()
                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fp.close()
            return False

        try:
            fp.seek(0)
            fp.truncate()
            fp.write(f"pid={os.getpid()}\n")
            fp.flush()
        except OSError:
            pass
        self._fp = fp
        return True

    def read_owner_pid(self) -> str:
        try:
            return self.lock_path.read_text(encoding="utf-8").strip()
        except Exception:
            return ""

    def release(self) -> None:
        fp = self._fp
        self._fp = None
        if fp is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            fp.close()
        except OSError:
            pass


def parse_cli_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """解析启动参数：支持指定配置文件路径与 2 选 1 引擎切换（--engine deepseek|antigravity）。"""
    parser = argparse.ArgumentParser(
        prog="pc_agent.py",
        description="南极秦岭站局域网电脑端多客户端 MCP 远程控制守护服务",
    )
    parser.add_argument(
        "config",
        nargs="?",
        default="",
        help="配置文件路径（默认读取同目录 config.json）",
    )
    parser.add_argument(
        "-e",
        "--engine",
        default="",
        choices=["", "deepseek", "antigravity", "openai_compat", "auto", "dsh", "agy"],
        help="默认大模型与 Agent 引擎 2 选 1：deepseek（DeepSeek Harness）或 antigravity（Google Antigravity）",
    )
    parser.add_argument(
        "-m",
        "--model",
        default="",
        help="可选：覆盖当前选定引擎的模型名称（如 deepseek-flash / deepseek-v4-pro / gemini-4-hydrogen）",
    )
    parser.add_argument(
        "--qr",
        action="store_true",
        help="生成首次免填扫码接入页 data/first_scan.html（手机直接扫码零输入接入）后退出",
    )
    parser.add_argument(
        "--public-base",
        default="https://jimgreen.github.io/qlz_ctrl/",
        help="前端托管基址（用于 --qr 生成扫码链接）",
    )
    parser.add_argument(
        "--wss-url",
        default="",
        help="可选：显式指定手机端 WSS 地址（默认由 broker_host 推导 wss://<host>:8084/mqtt）",
    )
    return parser.parse_args(argv)


def export_onboarding_qr_html(
    cfg: Dict[str, Any],
    out_path: Path,
    *,
    public_base: str = "https://jimgreen.github.io/qlz_ctrl/",
    wss_url: str = "",
) -> Path:
    """根据电脑端 config.json 生成本地首次免填扫码页（纯本地前端渲染 QR，不外发任何凭证）。"""
    resolved_wss = wss_url.strip() or f"wss://{cfg['broker_host']}:8084{cfg.get('ws_path') or '/mqtt'}"
    engine = normalize_engine_name(cfg.get("llm", {}).get("engine")) or "deepseek"
    if engine not in {"deepseek", "antigravity"}:
        engine = "deepseek"
    payload = {
        "u": resolved_wss,
        "p": cfg.get("topic_prefix") or "ctrl",
        "d": cfg.get("device_id") or "pc01",
        "un": cfg.get("username") or "",
        "pw": cfg.get("password") or "",
        "s": cfg.get("app_secret") or "",
        "th": "precision-dark",
        "lg": "zh-CN",
        "eg": engine,
        "fm": "html",
    }
    token = base64.b64encode(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")).decode("ascii")
    base_dir = public_base.rstrip("/") + "/"
    scan_url = f"{base_dir}index.html#cfg={token}"

    out_path.parent.mkdir(parents=True, exist_ok=True)
    html_text = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Qinling MCP First-Time Scan</title>
  <script src="https://unpkg.com/qrcode-generator@1.4.4/qrcode.js" onerror="var s=document.createElement('script');s.src='https://cdn.jsdelivr.net/npm/qrcode-generator@1.4.4/qrcode.js';document.head.appendChild(s);"></script>
  <style>
    body {{ margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center; background:#0B0F19; color:#F8FAFC; font-family:system-ui,sans-serif; }}
    .card {{ display:flex; flex-direction:column; align-items:center; gap:14px; padding:24px 28px; background:#111827; border:1px solid rgba(255,255,255,.14); border-radius:14px; max-width:92vw; }}
    h1 {{ margin:0; font-size:16px; }}
    .qr {{ padding:14px; background:#FFF; border-radius:10px; line-height:0; }}
    .qr svg {{ width:300px; height:300px; display:block; }}
    .meta {{ font-family:monospace; font-size:12px; color:#94A3B8; }}
  </style>
</head>
<body>
  <div class="card">
    <h1>秦岭 MCP 首次免填扫码接入（自动分配独立 Client ID）</h1>
    <div class="qr" id="qr"></div>
    <div class="meta">Device: {cfg.get('device_id', 'pc01')} · Engine: {engine}</div>
  </div>
  <script>
    const url = {json.dumps(scan_url)};
    window.addEventListener("load", () => {{
      const el = document.getElementById("qr");
      if (typeof window.qrcode === "function") {{
        const q = window.qrcode(0, "L"); q.addData(url); q.make();
        el.innerHTML = q.createSvgTag({{ cellSize: 4, margin: 2, scalable: true }});
      }}
    }});
  </script>
</body>
</html>
"""
    out_path.write_text(html_text, encoding="utf-8")
    return out_path


def main(argv: Optional[List[str]] = None) -> int:
    cli_args = parse_cli_args(argv)
    config_file = Path(cli_args.config) if cli_args.config else Path(__file__).with_name("config.json")
    try:
        cfg = load_config(
            config_file,
            engine_override=cli_args.engine or None,
            model_override=cli_args.model or None,
        )
    except Exception as exc:
        LOGGER.error("%s", exc)
        return 1

    base_dir = Path(__file__).resolve().parent
    if cli_args.qr:
        qr_path = export_onboarding_qr_html(
            cfg,
            base_dir / "data" / "first_scan.html",
            public_base=cli_args.public_base,
            wss_url=cli_args.wss_url,
        )
        LOGGER.info("已生成首次免填扫码配对页: %s", qr_path)
        return 0
    safe_dev = re.sub(r"[^A-Za-z0-9_-]+", "_", cfg["device_id"]) or "pc01"
    inst_lock = SingleInstanceLock(base_dir / "data" / f"pc_agent_{safe_dev}.lock")
    if not inst_lock.acquire():
        owner = inst_lock.read_owner_pid()
        LOGGER.error(
            "检测到同机已有 pc_agent.py 实例正在运行（device_id=%s %s），已阻止重复启动以防日志重复与并发抢单。",
            cfg["device_id"],
            owner,
        )
        return 1

    agent = RemoteControlAgent(cfg, base_dir=base_dir)

    def _handle_signal(_signum: int, _frame: Any) -> None:
        agent.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    try:
        agent.run()
    except KeyboardInterrupt:
        agent.stop()
    finally:
        inst_lock.release()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
