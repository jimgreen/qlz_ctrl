#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
本机秦岭站 MCP 联邦桥接与自然语言 AI 编排器。

支持双引擎：
1. 免 LLM 确定性快捷指令（零 API 费）：/巡检、/总览、/服务、/工具、/调用、/帮助。
2. 自然语言 AI 模式（OpenAI 兼容 Chat Completions + Tool Calling）：
   基于 httpx 在电脑端调用大模型，自动发现并调用 d:/qinling/mcp 下的 12 个官方 MCP 服务
   与 6 个本地只读兜底工具，每步实时通过 emit_progress 向手机推送过程日志。
"""

from __future__ import annotations

import asyncio
from concurrent.futures import CancelledError as FutureCancelledError, ThreadPoolExecutor
import dataclasses
import importlib.util
import json
import os
import re
import shlex
import socket
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from report_builder import ReportContent, ReportSection

ProgressCallback = Callable[[str, str, int], None]


class TaskCancelledError(RuntimeError):
    """用户主动中止当前正在执行的指令时抛出的内部控制异常。"""


def _check_cancelled(cancel_event: Optional[threading.Event]) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise TaskCancelledError("任务已被用户中止")


def _noop_progress(_stage: str, _text: str, _percent: int) -> None:
    return None


def _truncate_json(obj: Any, max_chars: int = 8000) -> str:
    text = json.dumps(obj, ensure_ascii=False, indent=2)
    if len(text) <= max_chars:
        return text
    return text[:max_chars] + f"\n... (已截断，共 {len(text)} 字符)"


def _shrink_value(val: Any, max_list_items: int = 16, depth: int = 0) -> Any:
    """递归对超大数组执行均匀抽样瘦身（保留首尾与关键时段点），防止单次 MCP 返回数百 KB 拖垮推理。"""
    if depth > 8:
        return val
    if isinstance(val, list):
        n = len(val)
        if n <= max_list_items:
            return [_shrink_value(x, max_list_items, depth + 1) for x in val]
        # 等间隔均匀抽样，强制包含首元素和尾元素
        indices = sorted({round(i * (n - 1) / (max_list_items - 1)) for i in range(max_list_items)})
        sampled = [_shrink_value(val[idx], max_list_items, depth + 1) for idx in indices]
        sampled.append({"_sampled_from_total": n, "_kept": len(indices)})
        return sampled
    if isinstance(val, dict):
        return {k: _shrink_value(v, max_list_items, depth + 1) for k, v in val.items()}
    if isinstance(val, str) and len(val) > 2000:
        s = val.strip()
        if (s.startswith("{") and s.endswith("}")) or (s.startswith("[") and s.endswith("]")):
            try:
                parsed = json.loads(s)
                shrunk = _shrink_value(parsed, max_list_items, depth + 1)
                return json.dumps(shrunk, ensure_ascii=False, separators=(",", ":"))
            except Exception:
                pass
        if len(val) > 4000:
            return val[:4000] + f"...(已截断，原长 {len(val)} 字符)"
    return val


def compact_tool_result(
    obj: Any,
    *,
    max_chars: int = 8000,
    max_list_items: int = 16,
    convergence_hint: str = "",
) -> Dict[str, Any]:
    """
    将任意 MCP 工具返回值压缩到可控体积（<= max_chars），同时完整保留 summary/极值与抽样曲线点。
    返回结构化 dict 供 Antigravity SDK 安全序列化。
    """
    shrunk = _shrink_value(obj, max_list_items=max_list_items)
    serialized = json.dumps(shrunk, ensure_ascii=False, separators=(",", ":"))
    if len(serialized) <= max_chars:
        if isinstance(shrunk, dict):
            out = dict(shrunk)
        else:
            out = {"data": shrunk}
    else:
        out = {
            "truncated": True,
            "original_chars": len(serialized),
            "preview": serialized[:max_chars] + f"...(已压缩截断，共 {len(serialized)} 字符)",
        }
    if convergence_hint:
        out["_convergence_hint"] = convergence_hint
    return out


# d:/qinling/modules 下全部 12 个官方 MCP 模块预置速查（经本机实测核验的高频只读/分析工具）
PRESET_MCP_MODULES: List[Dict[str, Any]] = [
    {
        "service": "scada",
        "module_dir": "scada",
        "domain": "SCADA 实时监控、风光柴储氢负荷功率、告警、设备台账、通信状态、气象与月报",
        "tools": [
            "scada_get_overview（全站实时功率/绿电占比/累计电量）",
            "scada_get_energy_flow（全景双向能流与气象）",
            "scada_get_polar_cockpit（极地保供7张核心卡片）",
            "scada_list_devices（按 wind/pv/diesel/storage/hydrogen 查设备）",
            "scada_get_device_detail",
            "scada_get_device_trend",
            "scada_get_alarms",
            "scada_get_comm_status",
            "scada_get_statistics",
            "scada_get_analytics",
            "scada_weather_control",
            "scdfe_d_get_status",
        ],
    },
    {
        "service": "graph_modeling",
        "module_dir": "graph_modeling_platform",
        "domain": "电力/氢能/热力图上建模平台、方案树、拓扑检查与模型/SVG/E格式导出",
        "tools": [
            "gmp_list_schemes",
            "gmp_list_scheme_models",
            "gmp_get_model_json",
            "gmp_get_library",
            "gmp_list_runtime_clients",
            "gmp_get_runtime_model",
            "gmp_get_runtime_devices",
            "gmp_export_model",
        ],
    },
    {
        "service": "rtdb",
        "module_dir": "rtdb",
        "domain": "SQLite 实时数据库管理、逻辑表结构、分页查询、采样趋势与完整性审计",
        "tools": [
            "rtdb_ops_overview",
            "rtdb_service_info",
            "rtdb_list_workspaces",
            "rtdb_list_databases",
            "rtdb_list_tables",
            "rtdb_get_schema",
            "rtdb_query_rows",
            "rtdb_get_sample_trends",
            "rtdb_check_table",
        ],
    },
    {
        "service": "samp",
        "module_dir": "samp",
        "domain": "SAMP 历史采样、时序聚合曲线、阈值越限告警、归档治理与边缘巡检",
        "tools": [
            "samp_get_health",
            "samp_get_status",
            "samp_list_definitions",
            "samp_query_samples",
            "samp_query_series（历史曲线与min/max/avg）",
            "samp_list_threshold_alarms",
            "samp_list_result_databases",
            "samp_fleet_overview",
        ],
    },
    {
        "service": "formula",
        "module_dir": "formula",
        "domain": "Formula Studio 实时库公式定义、计算监视、血缘拓扑与 Python 试算",
        "tools": [
            "formula_get_dashboard_snapshot",
            "formula_get_monitor_snapshot",
            "formula_list_formulas",
            "formula_get_formula",
            "formula_preview_formula",
            "formula_analyze_dependencies",
            "formula_get_performance_stats",
            "formula_get_event_and_bus_status",
        ],
    },
    {
        "service": "pas",
        "module_dir": "pas",
        "domain": "PAS 在线状态估计(SE)、潮流(LF)、静态安全(CA)、24h预警(EW)与氢热耦合",
        "tools": [
            "pas_pipeline_status（SE/LF/CA/EW总览）",
            "pas_system_health",
            "pas_se_overview",
            "pas_se_bad_data",
            "pas_lf_home",
            "pas_lf_results",
            "pas_ca_home",
            "pas_ca_risks",
            "pas_ew_home",
            "pas_ew_risks",
            "pas_ew_coupling",
            "pas_weather_get",
            "pas_dispatch_overview",
        ],
    },
    {
        "service": "forecast",
        "module_dir": "forecast",
        "domain": "15分钟气象、风电、光伏与负荷四尺度预测及 NWP/算法精度对比（气象站常用点位 P008/P009，全网综合 P001）",
        "tools": [
            "forecast_get_overview（综合预测摘要，支持 point_id/horizon=day_ahead|medium_term）",
            "forecast_get_system_health",
            "forecast_list_points（查气象/风光点位ID）",
            "forecast_get_dispatch（15分钟调度预测曲线，可传 point_id='P008', horizon='day_ahead'）",
            "forecast_get_realtime_monitor",
            "forecast_get_period_stats",
            "forecast_compare_nwp_sources",
            "forecast_compare_models",
        ],
    },
    {
        "service": "schedule",
        "module_dir": "schedule",
        "domain": "风-光-氢-储-柴三层 MILP 协同优化调度（周前/日前/日内）",
        "tools": [
            "schedule_system_overview",
            "schedule_runtime_state_get（SOC/储氢/实时态）",
            "schedule_plan_dispatch_steps（查询周/日/日内计划）",
            "schedule_control_status",
            "schedule_datasources_status",
            "schedule_mode_list",
            "schedule_mode_compare",
            "schedule_logs_list",
        ],
    },
    {
        "service": "agc",
        "module_dir": "agc",
        "domain": "自动发电控制(AGC)开闭环策略、实时断面、设备跟踪、YT/YK台账与沙盘推演",
        "tools": [
            "agc_monitor_get_health",
            "agc_monitor_get_snapshot",
            "agc_monitor_get_agc_status",
            "agc_monitor_query_measurements",
            "agc_monitor_query_trends",
            "agc_monitor_get_device_tracking",
            "agc_dev_list_configs",
            "agc_cmd_list_commands",
            "agc_sim_preview_strategy",
        ],
    },
    {
        "service": "power_plan",
        "module_dir": "power_plan_web",
        "domain": "8760 时序容量规划、方案评估、频率稳定校核、供电可靠性与多方案对比",
        "tools": [
            "powerplan_system_status",
            "powerplan_tasks_list",
            "powerplan_scheme_list",
            "powerplan_scheme_get",
            "powerplan_opt_status",
            "powerplan_eval_status",
            "powerplan_reliability_status",
            "powerplan_freq_status",
            "powerplan_compare_schemes",
            "powerplan_report_insights",
        ],
    },
    {
        "service": "simulator",
        "module_dir": "simulator",
        "domain": "极地微电网教员端/学员端实时仿真、故障注入、演练评分与 IEC 104 联动",
        "tools": [
            "polar_sim_health_overview",
            "polar_sim_list_models",
            "polar_sim_get_snapshot",
            "polar_sim_query_measurements",
            "polar_sim_list_devices",
            "polar_sim_list_faults",
            "polar_drill_get_overview",
            "polar_trainee_get_status",
            "polar_scada104_get_status",
        ],
    },
    {
        "service": "report",
        "module_dir": "report",
        "domain": "企业级报表、BI大屏、动态文档报告、Chat2BI、时序采集与定时分发",
        "tools": [
            "platform_overview",
            "scene_list",
            "dataset_list",
            "dataset_query",
            "template_list",
            "report_render",
            "report_export",
            "dashboard_data",
            "document_render",
            "ai_nl_query",
            "ai_chat2bi",
            "tsdb_overview",
            "scheduler_list_jobs",
        ],
    },
]


def _build_mcp_preset_prompt() -> str:
    """将全部 12 个预置 MCP 模块及高频工具渲染为紧凑的系统提示速查表。"""
    lines = ["【本机 modules 全部 12 个 MCP 模块预置速查（优先直接调用 hub_call_tool，无需先查清单）】"]
    for item in PRESET_MCP_MODULES:
        tools_str = "、".join(item["tools"])
        lines.append(f"- service='{item['service']}'（{item['domain']}）：{tools_str}")
    lines.append(
        "- 配套非 MCP 模块：fes（前置网关健康用 hub_health_check(include_fes=true)，通信细节用 scada.scada_get_comm_status）；"
        "analysis（离线分析文件直接调 list_analysis_files）。"
    )
    return "\n".join(lines)


_HTML_FENCE_RE = re.compile(r"```(?:html|htm)\s*\n([\s\S]*?)```", re.IGNORECASE)
_SVG_FENCE_RE = re.compile(r"```svg\s*\n([\s\S]*?)```", re.IGNORECASE)


def extract_visual_html(text: str) -> Tuple[str, str]:
    """
    从模型回复中自动提取完整交互式 HTML 或独立 SVG 代码块。
    返回 (净化后的聊天气泡摘要文本, 原始可视化 HTML 字符串)。
    """
    src = (text or "").strip()
    if not src:
        return "", ""

    html_matches = list(_HTML_FENCE_RE.finditer(src))
    for match in reversed(html_matches):
        code = match.group(1).strip()
        lower = code.lower()
        if any(tag in lower for tag in ("<!doctype", "<html", "<body", "<canvas", "<svg", "<style")):
            cleaned = (src[: match.start()] + "\n" + src[match.end() :]).strip()
            cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
            if not cleaned:
                cleaned = "已生成交互式可视化网页附件，已在右侧结果区自动打开，也可点击查看或下载。"
            return cleaned, code

    svg_matches = list(_SVG_FENCE_RE.finditer(src))
    for match in reversed(svg_matches):
        svg_code = match.group(1).strip()
        if "<svg" in svg_code.lower():
            wrapped = (
                "<!DOCTYPE html><html lang='zh-CN'><head><meta charset='UTF-8'/>"
                "<meta name='viewport' content='width=device-width,initial-scale=1.0'/>"
                "<title>可视化图表</title><style>html,body{margin:0;padding:12px;background:#0B0F19;"
                "color:#F8FAFC;min-height:100vh;box-sizing:border-box;display:flex;align-items:center;"
                "justify-content:center;}svg{max-width:100%;height:auto;}</style></head>"
                f"<body>{svg_code}</body></html>"
            )
            cleaned = (src[: match.start()] + "\n" + src[match.end() :]).strip()
            cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
            if not cleaned:
                cleaned = "已生成可视化 SVG 图表网页，可在右侧结果区直接查看或下载。"
            return cleaned, wrapped

    return src, ""


def is_antigravity_sdk_available() -> bool:
    """检查当前 Python 环境是否已安装官方 google-antigravity SDK。"""
    try:
        return importlib.util.find_spec("google.antigravity") is not None
    except Exception:
        return False


def _default_skills_paths(configured: Optional[List[str]] = None) -> List[str]:
    """收集本机存在的 Antigravity Skills 目录（如 web-ui-design / web-ui-i18n）。"""
    candidates: List[Path] = []
    for p in configured or []:
        if p and str(p).strip():
            candidates.append(Path(str(p).strip()))
    candidates.append(Path.home() / ".gemini" / "config" / "skills")
    seen: set[str] = set()
    result: List[str] = []
    for path in candidates:
        try:
            if path.exists() and path.is_dir():
                resolved = str(path.resolve())
                if resolved not in seen:
                    seen.add(resolved)
                    result.append(resolved)
        except Exception:
            continue
    return result


class AntigravitySessionRunner:
    """
    基于官方 google-antigravity Python SDK 的常驻隔离后端引擎：
    - 每个 client_id 独占 1 个持久化的 Antigravity Agent 实例与事件循环线程，零串台；
    - 通过 save_dir + UUID5 conversation_id 原生跨重启保留完整上下文；
    - 支持 /新对话 递增 epoch 切换全新会话；
    - 进程内零延迟注入本机 12 个 MCP 模块工具 + 本机 Skills + 专属可视化网页产出目录。
    """

    def __init__(
        self,
        *,
        bridge: "QinlingMCPBridge",
        client_id: str,
        artifact_dir: Path,
        sessions_dir: Path,
    ) -> None:
        self.bridge = bridge
        self.client_id = (client_id or "default").strip() or "default"
        self.artifact_dir = Path(artifact_dir)
        self.sessions_dir = Path(sessions_dir)
        self.artifact_dir.mkdir(parents=True, exist_ok=True)
        self.sessions_dir.mkdir(parents=True, exist_ok=True)

        self._epoch_file = self.sessions_dir / "epochs.json"
        self._op_lock = threading.Lock()
        self._fut_lock = threading.Lock()
        self._active_fut: Any = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._agent: Any = None
        self._active_cid: str = ""
        self._active_resp: Any = None
        self._aborted_by_user: bool = False
        self._turn_tool_calls: int = 0
        self._soft_tool_budget: int = max(2, int(self.bridge.llm_cfg.get("soft_tool_budget", 4)))

    def _read_epoch(self) -> int:
        try:
            if self._epoch_file.exists():
                data = json.loads(self._epoch_file.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return max(1, int(data.get(self.client_id, 1)))
        except Exception:
            pass
        return 1

    def _bump_epoch(self) -> int:
        data: Dict[str, int] = {}
        try:
            if self._epoch_file.exists():
                loaded = json.loads(self._epoch_file.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    data = {str(k): int(v) for k, v in loaded.items()}
        except Exception:
            data = {}
        next_epoch = max(1, int(data.get(self.client_id, 1))) + 1
        data[self.client_id] = next_epoch
        self._epoch_file.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        return next_epoch

    def _conversation_id(self) -> str:
        epoch = self._read_epoch()
        return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"qinling.remote.ctrl.{self.client_id}.v{epoch}"))

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is not None and self._thread is not None and self._thread.is_alive():
            return self._loop
        loop = asyncio.new_event_loop()

        def _runner() -> None:
            asyncio.set_event_loop(loop)
            loop.run_forever()

        t = threading.Thread(target=_runner, name=f"ag-{self.client_id[:16]}", daemon=True)
        t.start()
        self._loop = loop
        self._thread = t
        return loop

    def _wrap_tool_output(self, raw_result: Any) -> Dict[str, Any]:
        self._turn_tool_calls += 1
        hint = ""
        if self._turn_tool_calls >= self._soft_tool_budget:
            hint = (
                f"本轮已调用 {self._turn_tool_calls} 次工具，请立即基于现有真实数据用简洁中文给出最终结论"
                "（如遇数据滞后、时段不全或口径差异请直接如实说明），停止继续发散调用其他工具。"
            )
        return compact_tool_result(raw_result, max_chars=8000, max_list_items=16, convergence_hint=hint)

    def _build_native_tools(self) -> List[Callable[..., Any]]:
        bridge = self.bridge
        wrap = self._wrap_tool_output

        def hub_list_services() -> Dict[str, Any]:
            """列出秦岭站全部 12 个已注册的本机 MCP 业务模块、端点地址和门禁开关。"""
            return wrap(bridge.invoke_hub_tool("hub_list_services", {}))

        def hub_health_check(services: Optional[List[str]] = None, timeout: float = 4.0) -> Dict[str, Any]:
            """并发巡检秦岭站下游 12 个 MCP 模块及 FES 前置服务在线状态与延迟。"""
            return wrap(bridge.invoke_hub_tool("hub_health_check", {"services": services, "timeout": timeout}))

        def hub_discover_tools(
            service: Optional[str] = None,
            keyword: Optional[str] = None,
            include_schema: bool = False,
            limit: int = 40,
        ) -> Dict[str, Any]:
            """按模块或关键词检索下游 MCP 工具清单与参数 schema。"""
            return wrap(
                bridge.invoke_hub_tool(
                    "hub_discover_tools",
                    {"service": service, "keyword": keyword, "include_schema": include_schema, "limit": limit},
                )
            )

        def hub_call_tool(
            service: str,
            target_tool: str,
            arguments_json: str = "{}",
            confirm_high_risk: bool = False,
        ) -> Any:
            """调用指定下游模块的本机 MCP 工具（支持 12 个模块全部工具）。arguments_json 为 JSON 对象字符串，无参数传 '{}'。"""
            parsed_args: Dict[str, Any] = {}
            if arguments_json and str(arguments_json).strip():
                try:
                    raw = json.loads(arguments_json) if isinstance(arguments_json, str) else arguments_json
                    if isinstance(raw, dict):
                        parsed_args = raw
                except Exception:
                    parsed_args = {}
            return wrap(
                bridge.invoke_hub_tool(
                    "hub_call_tool",
                    {
                        "service": service,
                        "tool_name": target_tool,
                        "arguments": parsed_args,
                        "confirm_high_risk": confirm_high_risk,
                    },
                )
            )

        def get_station_overview() -> Dict[str, Any]:
            """离线获取秦岭站本地工作区设备总览与数据库清单。"""
            return wrap(bridge.invoke_hub_tool("get_station_overview", {}))

        def list_databases() -> Any:
            """离线列出秦岭站所有可查询 SQLite 数据库（仅在用户明确要求查库或故障排查时使用）。"""
            return wrap(bridge.invoke_hub_tool("list_databases", {}))

        def describe_database(db_path: str, include_counts: bool = False) -> Any:
            """离线查看指定 SQLite 数据库的表结构及行数（仅在用户明确要求查库时使用）。"""
            return wrap(bridge.invoke_hub_tool("describe_database", {"db_path": db_path, "include_counts": include_counts}))

        def query_database(db_path: str, sql: str, limit: int = 50) -> Any:
            """离线对指定 SQLite 数据库执行只读 SELECT 查询（仅在用户明确要求查库时使用）。"""
            return wrap(bridge.invoke_hub_tool("query_database", {"db_path": db_path, "sql": sql, "limit": limit}))

        def get_model_summary(keyword: Optional[str] = None, limit: int = 50) -> Any:
            """离线读取秦岭站微电网模型摘要并按关键词检索量测点。"""
            return wrap(bridge.invoke_hub_tool("get_model_summary", {"keyword": keyword, "limit": limit}))

        def list_analysis_files(category: Optional[str] = None, limit: int = 100) -> Any:
            """离线列出秦岭站 analysis 目录下的运行分析报告、统计表与数据文件。"""
            return wrap(bridge.invoke_hub_tool("list_analysis_files", {"category": category, "limit": limit}))

        return [
            hub_list_services,
            hub_health_check,
            hub_discover_tools,
            hub_call_tool,
            get_station_overview,
            list_databases,
            describe_database,
            query_database,
            get_model_summary,
            list_analysis_files,
        ]

    async def _ensure_agent_async(self, system_prompt: str, report_step: ProgressCallback) -> Any:
        cid = self._conversation_id()
        if self._agent is not None and self._active_cid == cid:
            return self._agent

        await self._close_agent_async()

        from google.antigravity import Agent, CapabilitiesConfig, LocalAgentConfig
        from google.antigravity.types import BuiltinTools, SessionContinuationMode

        llm_cfg = self.bridge.llm_cfg
        api_key = str(llm_cfg.get("api_key", "")).strip()
        model = str(llm_cfg.get("model", "")).strip() or "gemini-2.5-flash"
        skills_paths = _default_skills_paths(llm_cfg.get("skills_paths"))

        disabled = [
            BuiltinTools.ASK_QUESTION,
            BuiltinTools.SCHEDULE,
            BuiltinTools.INVOKE_SUBAGENT,
            BuiltinTools.START_SUBAGENT,
            BuiltinTools.RUN_WORKFLOW,
        ]
        # 默认禁用任意终端执行，保证远程安全；仍保留文件创建/编辑/查阅及全部 MCP 能力
        if not bool(llm_cfg.get("allow_shell", False)):
            disabled.append(BuiltinTools.RUN_COMMAND)

        def _make_config(target_cid: str, sys_text: str, mode: Any) -> Any:
            return LocalAgentConfig(
                api_key=api_key or None,
                model=model,
                system_instructions=sys_text,
                tools=self._build_native_tools(),
                capabilities=CapabilitiesConfig(
                    enable_subagents=False,
                    disabled_tools=disabled,
                ),
                workspaces=[str(self.artifact_dir.resolve())],
                save_dir=str(self.sessions_dir.resolve()),
                conversation_id=target_cid,
                session_continuation_mode=mode,
                skills_paths=skills_paths or None,
            )

        async def _enter_with_timeout(target_cid: str, sys_text: str, mode: Any) -> Any:
            agent_obj = Agent(_make_config(target_cid, sys_text, mode))
            try:
                await asyncio.wait_for(agent_obj.__aenter__(), timeout=25.0)
                return agent_obj
            except Exception:
                try:
                    await agent_obj.__aexit__(None, None, None)
                except Exception:
                    pass
                raise

        report_step("starting", f"正在启动本机 Google Antigravity 引擎（{model}）...", 12)
        try:
            agent = await _enter_with_timeout(cid, system_prompt, SessionContinuationMode.CREATE_OR_RESUME)
        except Exception:
            # 历史会话 .db 可能因异常强杀/断电受损导致初始化超时，自动滚动 epoch 切换全新会话自愈
            self._bump_epoch()
            new_cid = self._conversation_id()
            report_step("starting", "历史会话恢复异常，正在自动切换全新 Antigravity 会话自愈...", 16)
            recovered_prompt = system_prompt
            recent_hist = self.bridge.get_history_snapshot()[-12:]
            if recent_hist:
                brief = "\n".join(
                    f"- {'用户' if h['role'] == 'user' else '助手'}: {h['content'][:220]}"
                    for h in recent_hist
                )
                recovered_prompt = (
                    f"{system_prompt}\n\n"
                    f"【已从本地记录恢复的近期对话前情】\n{brief}"
                )
            agent = await _enter_with_timeout(new_cid, recovered_prompt, SessionContinuationMode.CREATE_ONLY)
            cid = new_cid

        self._agent = agent
        self._active_cid = cid
        return agent

    async def _close_agent_async(self) -> None:
        if self._agent is not None:
            try:
                await self._agent.__aexit__(None, None, None)
            except Exception:
                pass
            self._agent = None
            self._active_cid = ""

    def _snapshot_html_files(self) -> Dict[Path, Tuple[int, int]]:
        snap: Dict[Path, Tuple[int, int]] = {}
        if not self.artifact_dir.exists():
            return snap
        for f in self.artifact_dir.glob("*.html"):
            if f.name.startswith("rpt_"):
                continue
            try:
                st = f.stat()
                snap[f] = (st.st_mtime_ns, st.st_size)
            except OSError:
                continue
        return snap

    def _find_updated_html(self, before: Dict[Path, Tuple[int, int]]) -> str:
        after = self._snapshot_html_files()
        changed: List[Tuple[int, Path]] = []
        for path, meta in after.items():
            if path not in before or before[path] != meta:
                changed.append((meta[0], path))
        if not changed:
            return ""
        changed.sort(key=lambda item: item[0], reverse=True)
        newest = changed[0][1]
        try:
            return newest.read_text(encoding="utf-8")
        except Exception:
            return ""

    async def _chat_async(
        self,
        user_text: str,
        system_prompt: str,
        report_step: ProgressCallback,
    ) -> Tuple[str, List[List[str]], str]:
        from google.antigravity.types import Text, ToolCall

        agent = await self._ensure_agent_async(system_prompt, report_step)
        before_html = self._snapshot_html_files()
        self._turn_tool_calls = 0

        model = str(self.bridge.llm_cfg.get("model", "")).strip() or "antigravity"
        report_step("thinking", f"Google Antigravity 思考与编排中（{model}）...", 25)

        tool_trace_rows: List[List[str]] = []
        text_parts: List[str] = []
        resp = await agent.chat(user_text)
        self._active_resp = resp
        idx = 0
        try:
            async for chunk in resp.chunks:
                if isinstance(chunk, ToolCall):
                    idx += 1
                    tname = str(getattr(chunk, "name", "") or "tool")
                    targs = getattr(chunk, "args", None) or getattr(chunk, "arguments", None) or {}
                    label = tname
                    if tname == "hub_call_tool" and isinstance(targs, dict) and targs.get("service"):
                        tn = targs.get("target_tool") or targs.get("tool_name")
                        if tn:
                            label = f"{targs['service']}.{tn}"
                    pct = min(82, 28 + idx * 8)
                    report_step("tool_call", f"Antigravity 调用: {label}", pct)
                    tool_trace_rows.append([
                        str(idx),
                        label,
                        "已调用",
                        _truncate_json(targs, 160).replace("\n", " "),
                    ])
                elif isinstance(chunk, Text):
                    if chunk.text:
                        text_parts.append(chunk.text)
        finally:
            if self._active_resp is resp:
                self._active_resp = None

        raw_reply = "".join(text_parts).strip()
        workspace_html = self._find_updated_html(before_html)
        return raw_reply, tool_trace_rows, workspace_html

    def abort(self) -> bool:
        """线程安全地立即中止当前正在运行的 Antigravity 协程。"""
        with self._fut_lock:
            fut = self._active_fut
            loop = self._loop
            resp = self._active_resp
            if fut is not None and not fut.done():
                self._aborted_by_user = True
        if resp is not None and loop is not None and loop.is_running():
            try:
                asyncio.run_coroutine_threadsafe(resp.cancel(), loop)
            except Exception:
                pass
        if fut is not None and not fut.done():
            return bool(fut.cancel())
        return False

    def chat(
        self,
        user_text: str,
        system_prompt: str,
        report_step: ProgressCallback,
        timeout_sec: float = 180.0,
        cancel_event: Optional[threading.Event] = None,
    ) -> Tuple[str, List[List[str]], str]:
        _check_cancelled(cancel_event)
        with self._op_lock:
            _check_cancelled(cancel_event)
            self._aborted_by_user = False
            loop = self._ensure_loop()
            fut = asyncio.run_coroutine_threadsafe(
                self._chat_async(user_text, system_prompt, report_step),
                loop,
            )
            with self._fut_lock:
                self._active_fut = fut
            try:
                if cancel_event is not None and cancel_event.is_set():
                    self._aborted_by_user = True
                    fut.cancel()
                    raise TaskCancelledError("任务已被用户中止")
                return fut.result(timeout=max(30.0, timeout_sec))
            except (FutureCancelledError, asyncio.CancelledError) as exc:
                try:
                    asyncio.run_coroutine_threadsafe(self._close_agent_async(), loop).result(timeout=5.0)
                except Exception:
                    pass
                if self._aborted_by_user or (cancel_event is not None and cancel_event.is_set()):
                    raise TaskCancelledError("任务已被用户中止") from exc
                raise RuntimeError("Antigravity 会话流意外中断，请重试") from exc
            except Exception:
                if cancel_event is not None and cancel_event.is_set():
                    try:
                        asyncio.run_coroutine_threadsafe(self._close_agent_async(), loop).result(timeout=5.0)
                    except Exception:
                        pass
                    raise TaskCancelledError("任务已被用户中止")
                # 出现异常时回收受损会话，确保下次提问自动重连自愈
                try:
                    asyncio.run_coroutine_threadsafe(self._close_agent_async(), loop).result(timeout=5.0)
                except Exception:
                    pass
                raise
            finally:
                with self._fut_lock:
                    if self._active_fut is fut:
                        self._active_fut = None

    def reset_session(self) -> None:
        with self._op_lock:
            if self._loop is not None and self._loop.is_running():
                try:
                    asyncio.run_coroutine_threadsafe(self._close_agent_async(), self._loop).result(timeout=5.0)
                except Exception:
                    pass
            self._bump_epoch()

    def close(self) -> None:
        with self._op_lock:
            if self._loop is not None and self._loop.is_running():
                try:
                    asyncio.run_coroutine_threadsafe(self._close_agent_async(), self._loop).result(timeout=5.0)
                except Exception:
                    pass
                self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop = None
            self._thread = None


class QinlingMCPBridge:
    """进程内直连 d:/qinling/mcp 的轻量桥接器，支持免 LLM 指令、按会话隔离的多轮上下文及 Antigravity/OpenAI 双引擎编排。"""

    RESET_CONTEXT_CMDS = {"/新对话", "/清空上下文", "/reset", "/clear"}

    def __init__(
        self,
        mcp_dir: str | Path = "d:/qinling/mcp",
        mcp_config_path: str = "",
        allow_control: bool = False,
        llm_cfg: Optional[Dict[str, Any]] = None,
        client_id: str = "default",
        artifact_dir: Optional[str | Path] = None,
        sessions_dir: Optional[str | Path] = None,
    ) -> None:
        self.mcp_dir = Path(mcp_dir)
        self.mcp_config_path = mcp_config_path.strip()
        self.allow_control = bool(allow_control)
        self.llm_cfg = llm_cfg or {}
        self.client_id = (client_id or "default").strip() or "default"
        base_data = Path(__file__).resolve().parent / "data"
        self.artifact_dir = Path(artifact_dir) if artifact_dir else (base_data / "reports" / self.client_id)
        self.sessions_dir = Path(sessions_dir) if sessions_dir else (base_data / "ag_sessions")

        self._loaded = False
        self._load_error: Optional[str] = None
        self._registry: Any = None
        self._local_store: Dict[str, Any] = {}
        self._history_lock = threading.Lock()
        self._chat_history: List[Dict[str, str]] = []
        self._max_history_turns = max(1, min(int(self.llm_cfg.get("max_history_turns", 1024)), 4096))
        self._ag_runner: Optional[AntigravitySessionRunner] = None
        self._http_lock = threading.Lock()
        self._active_http_clients: Set[Any] = set()

    def abort_active(self) -> None:
        """立即中断当前会话正在进行的 Antigravity 协程或 OpenAI 兼容 HTTP 请求。"""
        if self._ag_runner is not None:
            try:
                self._ag_runner.abort()
            except Exception:
                pass
        with self._http_lock:
            clients = list(self._active_http_clients)
        for cli in clients:
            try:
                cli.close()
            except Exception:
                pass

    @staticmethod
    def _clip_history_text(text: str, limit: int = 1800) -> str:
        clean = (text or "").strip()
        if len(clean) <= limit:
            return clean
        return clean[:limit] + "\n... (历史摘要已截断)"

    def seed_history(self, records: List[Dict[str, Any]]) -> int:
        """从持久化历史按时间正序恢复当前用户的近期对话上下文（遇到清空指令自动截断更早记录）。"""
        restored: List[Dict[str, str]] = []
        for rec in records:
            if str(rec.get("status", "ok")).lower() != "ok":
                continue
            u_text = str(rec.get("user_text", "")).strip()
            a_text = str(rec.get("reply_text", "")).strip()
            if not u_text:
                continue
            if u_text.split()[0].lower() in self.RESET_CONTEXT_CMDS:
                restored.clear()
                continue
            if not a_text:
                continue
            restored.append({"role": "user", "content": self._clip_history_text(u_text, 600)})
            restored.append({"role": "assistant", "content": self._clip_history_text(a_text, 1800)})

        max_msgs = self._max_history_turns * 2
        with self._history_lock:
            self._chat_history = restored[-max_msgs:]
            return len(self._chat_history) // 2

    def get_history_snapshot(self) -> List[Dict[str, str]]:
        """返回当前用户对话历史的安全副本。"""
        with self._history_lock:
            return [dict(item) for item in self._chat_history]

    def append_history(self, user_text: str, reply_text: str) -> None:
        """记录本轮问答到当前用户上下文滑动窗口。"""
        u_clean = self._clip_history_text(user_text, 600)
        a_clean = self._clip_history_text(reply_text, 1800)
        if not u_clean or not a_clean:
            return
        max_msgs = self._max_history_turns * 2
        with self._history_lock:
            self._chat_history.append({"role": "user", "content": u_clean})
            self._chat_history.append({"role": "assistant", "content": a_clean})
            if len(self._chat_history) > max_msgs:
                self._chat_history = self._chat_history[-max_msgs:]

    def clear_history(self) -> int:
        """清空当前用户上下文（同时重置 Antigravity 持久会话），返回清除的对话轮数。"""
        with self._history_lock:
            turns = len(self._chat_history) // 2
            self._chat_history.clear()
        if self._ag_runner is not None:
            self._ag_runner.reset_session()
        return turns

    def close(self) -> None:
        """释放常驻 Antigravity 后端会话资源。"""
        if self._ag_runner is not None:
            self._ag_runner.close()
            self._ag_runner = None

    def _ensure_loaded(self) -> None:
        if self._loaded:
            if self._load_error:
                raise RuntimeError(self._load_error)
            return

        self._loaded = True
        try:
            mcp_dir_str = str(self.mcp_dir.resolve())
            if not self.mcp_dir.exists():
                raise FileNotFoundError(f"未找到本机 MCP 目录: {mcp_dir_str}")
            if mcp_dir_str not in sys.path:
                sys.path.insert(0, mcp_dir_str)

            import config as mcp_config  # type: ignore
            import hub as mcp_hub  # type: ignore
            import local_store as mcp_local_store  # type: ignore

            cfg_path = self.mcp_config_path or None
            hub_cfg = mcp_config.load_hub_config(cfg_path)
            # 按当前客户端会话独立覆写 allow_control，避免通过 os.environ 影响其他客户端
            hub_cfg = dataclasses.replace(hub_cfg, allow_control=self.allow_control)
            self._registry = mcp_hub.MCPHubRegistry(hub_cfg)
            self._local_store = {
                "get_station_overview": mcp_local_store.get_station_overview_data,
                "list_databases": mcp_local_store.discover_sqlite_files,
                "describe_database": mcp_local_store.describe_database_schema,
                "query_database": mcp_local_store.query_readonly_database,
                "get_model_summary": mcp_local_store.get_model_summary_data,
                "list_analysis_files": mcp_local_store.list_analysis_files_data,
            }
        except Exception as exc:
            self._load_error = f"加载本机 MCP 网关失败: {exc}"
            raise RuntimeError(self._load_error) from exc

    @property
    def workspace_dir(self) -> Path:
        self._ensure_loaded()
        return self._registry.config.workspace_dir

    # ==================== 直接 MCP 原子调用封装 ====================

    def invoke_hub_tool(self, name: str, args: Optional[Dict[str, Any]] = None) -> Any:
        """统一调用本机 MCP 联邦网关暴露的工具函数。"""
        self._ensure_loaded()
        params = args or {}

        if name == "hub_list_services":
            return {
                "allow_control": self._registry.config.allow_control,
                "workspace_dir": str(self._registry.config.workspace_dir),
                "service_count": len(self._registry.config.services),
                "services": self._registry.list_services(),
                "fes_health_endpoints": dict(self._registry.config.fes_health_endpoints),
            }
        if name == "hub_health_check":
            return self._registry.health_check(
                services=params.get("services"),
                timeout=max(0.5, min(float(params.get("timeout", 4.0)), 30.0)),
                include_fes=bool(params.get("include_fes", True)),
            )
        if name == "hub_discover_tools":
            return self._registry.discover_tools(
                service=params.get("service"),
                keyword=params.get("keyword"),
                risk_level=params.get("risk_level"),
                include_schema=bool(params.get("include_schema", False)),
                refresh=bool(params.get("refresh", False)),
                limit=int(params.get("limit", 60)),
            )
        if name == "hub_call_tool":
            return self._registry.call_tool(
                service=str(params["service"]),
                tool_name=str(params["tool_name"]),
                arguments=params.get("arguments") or {},
                confirm_high_risk=bool(params.get("confirm_high_risk", False)),
            )
        if name == "get_station_overview":
            return self._local_store["get_station_overview"](self.workspace_dir)
        if name == "list_databases":
            return self._local_store["list_databases"](self.workspace_dir)
        if name == "describe_database":
            return self._local_store["describe_database"](
                self.workspace_dir,
                str(params["db_path"]),
                include_counts=bool(params.get("include_counts", False)),
            )
        if name == "query_database":
            return self._local_store["query_database"](
                self.workspace_dir,
                str(params["db_path"]),
                str(params["sql"]),
                limit=int(params.get("limit", 50)),
            )
        if name == "get_model_summary":
            return self._local_store["get_model_summary"](
                self.workspace_dir,
                keyword=params.get("keyword"),
                limit=int(params.get("limit", 50)),
            )
        if name == "list_analysis_files":
            return self._local_store["list_analysis_files"](
                self.workspace_dir,
                category=params.get("category"),
                limit=int(params.get("limit", 100)),
            )
        raise ValueError(f"未知本机 MCP 网关工具: {name}")

    # ==================== 统一对话入口（快捷指令 + LLM 自然语言） ====================

    def handle_chat(
        self,
        user_text: str,
        emit_progress: ProgressCallback = _noop_progress,
        cancel_event: Optional[threading.Event] = None,
    ) -> Tuple[str, ReportContent, List[str]]:
        """
        执行用户发来的聊天消息，返回 (简要回复文本, ReportContent, 过程日志列表)。
        """
        text = (user_text or "").strip()
        steps: List[str] = []

        def report_step(stage: str, msg: str, pct: int) -> None:
            _check_cancelled(cancel_event)
            steps.append(f"[{pct:02d}%] {msg}")
            emit_progress(stage, msg, pct)

        _check_cancelled(cancel_event)
        report_step("received", f"收到指令: {text[:80]}", 5)

        if not text or text in {"/帮助", "/help", "帮助", "help"}:
            return self._cmd_help(steps, report_step)

        # 1. 显式斜杠快捷指令（确定性、零 LLM 费用）
        if text.startswith("/"):
            cmd_head = text.split()[0].lower()
            if cmd_head in self.RESET_CONTEXT_CMDS:
                cleared = self.clear_history()
                msg = f"已清空当前会话上下文（共清除 {cleared} 轮历史记忆），现在可以开始新话题。"
                report_step("done", msg, 100)
                rep = ReportContent(
                    title="上下文已重置",
                    subtitle=socket.gethostname(),
                    summary=msg,
                    steps=steps,
                )
                return msg, rep, steps
            reply, rep, st = self._dispatch_slash(text, steps, report_step)
            _check_cancelled(cancel_event)
            self.append_history(text, reply)
            return reply, rep, st

        # 2. 已启用且配置了 API Key 时，走自然语言 LLM + MCP Tool-Calling 编排（携带多轮上下文）
        if self._is_llm_ready():
            reply, rep, st = self._run_llm_agent(text, steps, report_step, cancel_event=cancel_event)
            _check_cancelled(cancel_event)
            self.append_history(text, reply)
            return reply, rep, st

        # 3. 未配置 LLM 时，做轻量关键词路由，让常见口语也能直接驱动本机 MCP
        lower = text.lower()
        if any(k in lower for k in ("巡检", "健康", "在线", "状态", "health")):
            reply, rep, st = self._cmd_health([], steps, report_step)
            self.append_history(text, reply)
            return reply, rep, st
        if any(k in lower for k in ("总览", "微电网", "设备", "数据库", "overview")):
            reply, rep, st = self._cmd_overview(steps, report_step)
            self.append_history(text, reply)
            return reply, rep, st
        if any(k in lower for k in ("服务", "模块", "service")):
            reply, rep, st = self._cmd_services(steps, report_step)
            self.append_history(text, reply)
            return reply, rep, st
        if any(k in lower for k in ("工具", "tool")):
            reply, rep, st = self._cmd_tools([], steps, report_step)
            self.append_history(text, reply)
            return reply, rep, st

        report_step("done", "未配置大模型 API，返回快捷指令引导", 100)
        tip = (
            "当前电脑端尚未配置大模型 API Key（llm.enabled=false），无法解析自由自然语言。\n"
            "你可以：\n"
            "1. 直接使用快捷指令：/巡检、/总览、/服务、/工具、/调用 <模块> <工具> <JSON>\n"
            "2. 或在电脑端 config.json 的 llm 段填入 DeepSeek/通义千问/Ollama 接口以开启自然语言 AI 控 MCP。"
        )
        rep = ReportContent(
            title="指令执行提示",
            subtitle=socket.gethostname(),
            summary=tip,
            steps=steps,
        )
        return tip, rep, steps

    def _dispatch_slash(
        self,
        text: str,
        steps: List[str],
        report_step: ProgressCallback,
    ) -> Tuple[str, ReportContent, List[str]]:
        try:
            tokens = shlex.split(text)
        except ValueError:
            tokens = text.split()
        cmd = tokens[0].lower()
        rest = tokens[1:]

        if cmd in {"/巡检", "/health"}:
            return self._cmd_health(rest, steps, report_step)
        if cmd in {"/总览", "/overview"}:
            return self._cmd_overview(steps, report_step)
        if cmd in {"/服务", "/services"}:
            return self._cmd_services(steps, report_step)
        if cmd in {"/工具", "/tools"}:
            return self._cmd_tools(rest, steps, report_step)
        if cmd in {"/调用", "/call"}:
            return self._cmd_call(text, rest, steps, report_step)
        if cmd in {"/帮助", "/help"}:
            return self._cmd_help(steps, report_step)

        msg = f"未识别的快捷指令: {cmd}，发送 /帮助 查看可用命令。"
        report_step("error", msg, 100)
        return msg, ReportContent(title="未知指令", summary=msg, steps=steps), steps

    def _cmd_help(
        self, steps: List[str], report_step: ProgressCallback
    ) -> Tuple[str, ReportContent, List[str]]:
        report_step("done", "已返回内置 MCP 指令清单", 100)
        summary = (
            "支持以下免 LLM 快捷指令（可直接选择导出 HTML / PDF / Word）：\n"
            "• /巡检 [模块名] — 并发检测本机 12 个 MCP 模块与 FES 健康状态\n"
            "• /总览 — 读取秦岭站工作区设备模型与 SQLite 数据库总览（离线可用）\n"
            "• /服务 — 列出已注册的 12 个 MCP 业务模块及门禁开关\n"
            "• /工具 [模块] [关键词] — 检索下游 MCP 工具目录及风险分级\n"
            "• /调用 <模块> <工具名> [JSON参数] — 代理调用指定本机 MCP 工具\n"
            "• /新对话 — 清空当前用户上下文记忆（默认保留最近 1024 轮对话）\n"
            "• 在 config.json 启用 llm 后，可直接语音或文字对话自动编排本机 MCP。"
        )
        sec = ReportSection(
            heading="内置快捷指令清单",
            table_headers=["指令", "说明", "示例"],
            table_rows=[
                ["/巡检", "全站或指定模块健康巡检", "/巡检 或 /巡检 scada agc"],
                ["/总览", "工作区模型与业务库总览（离线可用）", "/总览"],
                ["/服务", "列出已注册 MCP 模块与端口", "/服务"],
                ["/工具", "检索下游工具列表与风险等级", "/工具 agc 或 /工具 forecast"],
                ["/调用", "代理执行任意本机 MCP 工具", '/调用 scada scada_get_overview {}'],
                ["/新对话", "清空当前用户上下文记忆", "/新对话 或 /reset"],
            ],
        )
        rep = ReportContent(
            title="秦岭站移动 MCP 控制台使用指南",
            subtitle=socket.gethostname(),
            summary=summary,
            sections=[sec],
            steps=steps,
        )
        return summary, rep, steps

    def _cmd_services(
        self, steps: List[str], report_step: ProgressCallback
    ) -> Tuple[str, ReportContent, List[str]]:
        report_step("tool_call", "读取本机 MCP 联邦服务注册表...", 35)
        data = self.invoke_hub_tool("hub_list_services")
        services = data.get("services", [])
        rows = [
            [
                str(s.get("name", "")),
                str(s.get("category", s.get("layer", ""))),
                str(s.get("url", "")),
                str(s.get("description", ""))[:60],
            ]
            for s in services
        ]
        summary = (
            f"已注册 {len(services)} 个本机 MCP 模块，"
            f"高危控机门禁 allow_control={data.get('allow_control')}。"
        )
        report_step("rendering", "整理服务目录报告...", 85)
        rep = ReportContent(
            title="秦岭站 MCP 服务注册目录",
            subtitle=socket.gethostname(),
            summary=summary,
            metrics=[
                ("模块总数", str(len(services))),
                ("控机门禁", "开启" if data.get("allow_control") else "只读保护"),
                ("工作区", str(data.get("workspace_dir", ""))),
            ],
            sections=[
                ReportSection(
                    heading="下游官方 Streamable HTTP MCP 服务端",
                    table_headers=["模块名", "分层", "本地端点", "简介"],
                    table_rows=rows,
                )
            ],
            steps=steps,
        )
        return summary, rep, steps

    def _cmd_health(
        self, args: List[str], steps: List[str], report_step: ProgressCallback
    ) -> Tuple[str, ReportContent, List[str]]:
        targets = args if args else None
        label = ", ".join(targets) if targets else "全部 12 个 MCP 模块与 FES"
        report_step("tool_call", f"正在并发巡检 {label}...", 30)
        res = self.invoke_hub_tool("hub_health_check", {"services": targets, "timeout": 4.0, "include_fes": True})
        report_step("rendering", "巡检完成，正在汇总健康报告...", 75)

        svc_items = res.get("services", [])
        if isinstance(svc_items, dict):
            svc_list = [{"name": k, **(v if isinstance(v, dict) else {"status": v})} for k, v in svc_items.items()]
        else:
            svc_list = svc_items

        online_cnt = sum(1 for s in svc_list if s.get("healthy") or s.get("ok") or s.get("status") == "online")
        total_cnt = len(svc_list)

        rows: List[List[str]] = []
        for s in svc_list:
            ok = bool(s.get("healthy") or s.get("ok") or s.get("status") == "online")
            latency = s.get("latency_ms")
            rows.append([
                str(s.get("service") or s.get("name") or ""),
                "在线" if ok else "离线",
                f"{latency} ms" if latency is not None else "—",
                str(s.get("tool_count", "—")),
                str(s.get("error") or s.get("url") or "正常")[:80],
            ])

        sections = [
            ReportSection(
                heading="MCP 业务模块健康状态",
                table_headers=["模块", "状态", "延迟", "工具数", "端点/异常信息"],
                table_rows=rows,
            )
        ]

        fes_items = res.get("fes") or res.get("fes_services") or []
        if isinstance(fes_items, dict):
            fes_list = [{"name": k, **(v if isinstance(v, dict) else {"status": v})} for k, v in fes_items.items()]
        else:
            fes_list = fes_items
        if fes_list:
            fes_rows = [
                [
                    str(f.get("name", "")),
                    "在线" if (f.get("healthy") or f.get("ok")) else "离线",
                    str(f.get("status_code", "—")),
                    str(f.get("url") or f.get("error") or "")[:80],
                ]
                for f in fes_list
            ]
            sections.append(
                ReportSection(
                    heading="FES 前置服务探测",
                    table_headers=["服务", "状态", "HTTP", "端点/说明"],
                    table_rows=fes_rows,
                )
            )

        summary = f"全站健康巡检完成：MCP 在线 {online_cnt} / {total_cnt}。"
        if online_cnt == 0:
            summary += "（提示：当前下游业务服务未启动，仍可使用 /总览 查看本地离线模型与数据库）"

        rep = ReportContent(
            title="南极秦岭站 MCP 联邦健康巡检报告",
            subtitle=socket.gethostname(),
            summary=summary,
            metrics=[
                ("MCP 在线", f"{online_cnt} / {total_cnt}"),
                ("FES 探测数", str(len(fes_list))),
                ("主机名", socket.gethostname()),
            ],
            sections=sections,
            steps=steps,
        )
        return summary, rep, steps

    def _cmd_overview(
        self, steps: List[str], report_step: ProgressCallback
    ) -> Tuple[str, ReportContent, List[str]]:
        report_step("tool_call", "读取本地秦岭站微电网模型与 SQLite 业务库总览...", 35)
        overview = self.invoke_hub_tool("get_station_overview")
        dbs = self.invoke_hub_tool("list_databases")
        report_step("rendering", "整理工作区总览报告...", 80)

        db_rows = [
            [
                str(d.get("relative_path") or d.get("path") or ""),
                f"{round(float(d.get('size_bytes', 0)) / 1024, 1)} KB" if d.get("size_bytes") is not None else "—",
                str(d.get("table_count", "—")),
            ]
            for d in (dbs if isinstance(dbs, list) else [])[:40]
        ]

        summary = (
            f"秦岭站工作区离线总览读取完成：共发现 {len(dbs) if isinstance(dbs, list) else 0} 个 SQLite 业务库。"
        )
        rep = ReportContent(
            title="秦岭站本地工作区总览报告",
            subtitle=socket.gethostname(),
            summary=summary,
            metrics=[
                ("业务数据库", str(len(dbs) if isinstance(dbs, list) else 0)),
                ("工作区", str(self.workspace_dir)),
            ],
            sections=[
                ReportSection(
                    heading="工作区模型与运行摘要",
                    code_block=_truncate_json(overview, 6000),
                ),
                ReportSection(
                    heading="可查询 SQLite 数据库清单",
                    table_headers=["数据库路径", "大小", "表数量"],
                    table_rows=db_rows,
                ),
            ],
            steps=steps,
        )
        return summary, rep, steps

    def _cmd_tools(
        self, args: List[str], steps: List[str], report_step: ProgressCallback
    ) -> Tuple[str, ReportContent, List[str]]:
        service = args[0] if len(args) >= 1 and args[0] != "*" else None
        keyword = args[1] if len(args) >= 2 else None
        report_step("tool_call", f"检索本机 MCP 工具目录 (service={service or 'all'}, kw={keyword or '-'})...", 35)
        res = self.invoke_hub_tool(
            "hub_discover_tools",
            {"service": service, "keyword": keyword, "include_schema": False, "limit": 80},
        )
        tools = res.get("tools", [])
        rows = [
            [
                str(t.get("service", "")),
                str(t.get("name", "")),
                str(t.get("risk_level", "readonly")),
                str(t.get("description", ""))[:90],
            ]
            for t in tools
        ]
        summary = f"检索完成，共发现 {len(tools)} 个可用下游 MCP 工具。"
        report_step("rendering", "生成工具目录表...", 85)
        rep = ReportContent(
            title="秦岭站 MCP 工具目录",
            subtitle=f"service={service or 'all'}",
            summary=summary,
            metrics=[("匹配工具数", str(len(tools)))],
            sections=[
                ReportSection(
                    heading="工具列表",
                    table_headers=["模块", "工具名", "风险等级", "说明"],
                    table_rows=rows,
                )
            ],
            steps=steps,
        )
        return summary, rep, steps

    def _cmd_call(
        self, raw_text: str, args: List[str], steps: List[str], report_step: ProgressCallback
    ) -> Tuple[str, ReportContent, List[str]]:
        if len(args) < 2:
            msg = "用法: /调用 <模块名> <工具名> [JSON参数]，例如: /调用 scada get_summary {}"
            report_step("error", msg, 100)
            return msg, ReportContent(title="参数不足", summary=msg, steps=steps), steps

        service, tool_name = args[0], args[1]
        # 从原文中提取第 3 段起的完整 JSON，避免 shlex 拆坏大括号
        parts = raw_text.split(None, 3)
        json_str = parts[3].strip() if len(parts) >= 4 else "{}"
        confirm = False
        if "--confirm" in json_str:
            confirm = True
            json_str = json_str.replace("--confirm", "").strip() or "{}"

        try:
            call_args = json.loads(json_str)
            if not isinstance(call_args, dict):
                raise ValueError("参数必须为 JSON 对象")
        except Exception as exc:
            msg = f"JSON 参数解析失败: {exc}"
            report_step("error", msg, 100)
            return msg, ReportContent(title="JSON 参数错误", summary=msg, steps=steps), steps

        report_step("tool_call", f"正在调用本机 MCP: {service}.{tool_name} ...", 45)
        res = self.invoke_hub_tool(
            "hub_call_tool",
            {
                "service": service,
                "tool_name": tool_name,
                "arguments": call_args,
                "confirm_high_risk": confirm,
            },
        )
        report_step("rendering", "工具返回结果，正在生成报告...", 85)

        summary = f"已完成调用 {service}.{tool_name}。"
        if isinstance(res, dict) and res.get("blocked"):
            summary = f"高危操作已触发安全门禁拦截: {res.get('reason') or res.get('message') or '需开启 allow_control 并附带 --confirm'}"

        rep = ReportContent(
            title=f"MCP 工具调用结果: {service}.{tool_name}",
            subtitle=socket.gethostname(),
            summary=summary,
            sections=[
                ReportSection(heading="请求参数", code_block=_truncate_json(call_args, 2000)),
                ReportSection(heading="返回数据", code_block=_truncate_json(res, 10000)),
            ],
            steps=steps,
        )
        return summary, rep, steps

    # ==================== 双引擎智能编排器（Google Antigravity / OpenAI 兼容） ====================

    def _resolve_llm_engine(self) -> str:
        raw = str(self.llm_cfg.get("engine", "auto")).strip().lower()
        if raw in {"antigravity", "agy", "sdk"}:
            return "antigravity"
        if raw in {"openai", "openai_compat", "httpx"}:
            return "openai_compat"
        # auto 模式：已安装 google-antigravity 且指向 Google Gemini（或未指定非 Google 网关）时优先用 Antigravity 满血引擎
        base_url = str(self.llm_cfg.get("base_url", "")).strip().lower()
        is_google = (not base_url) or ("googleapis.com" in base_url)
        if is_google and is_antigravity_sdk_available():
            return "antigravity"
        return "openai_compat"

    def _is_llm_ready(self) -> bool:
        if not self.llm_cfg.get("enabled"):
            return False
        engine = self._resolve_llm_engine()
        if engine == "antigravity":
            return bool(
                is_antigravity_sdk_available()
                and str(self.llm_cfg.get("api_key", "")).strip()
                and str(self.llm_cfg.get("model", "")).strip()
            )
        return bool(
            str(self.llm_cfg.get("base_url", "")).strip()
            and str(self.llm_cfg.get("api_key", "")).strip()
            and str(self.llm_cfg.get("model", "")).strip()
        )

    def _build_system_prompt(self, for_antigravity: bool = False) -> str:
        delivery_rule = (
            "4. 【通用产物与可视化网页直发能力】本系统已打通客户端网页附件直发与右侧「结果直览」实时交互渲染：\n"
            "   - 当用户要求做成可视化网页、数据看板、图表、对比页面或 HTML 报告时，**绝对不要声称无法发文件，也不要去盲目搜索 report 等无关发文件工具**；\n"
            "   - 优先直接复用上下文中刚查好的真实数据（必要时最多补查 1 次设备明细），生成零外部 CDN 依赖的单文件交互式 HTML（内联现代深色 CSS + 纯 SVG/Canvas 图表与悬停交互）；\n"
            + (
                "   - 你可以直接输出完整 ```html ... ``` 代码块，或直接用文件工具在工作目录写入 `.html` 文件；系统会自动提取并推送到用户前端右侧直接预览，聊天气泡只展示简明说明即可。"
                if for_antigravity
                else "   - 直接在回复中输出完整 ```html ... ``` 代码块（可先附 2~3 行简明摘要），系统会自动剥离代码打包成 `.html` 文件并推送到用户前端右侧直接渲染预览。"
            )
        )
        call_sig = (
            "hub_call_tool(service=..., target_tool=..., arguments_json='{}')"
            if for_antigravity
            else "hub_call_tool(service=..., tool_name=..., arguments={})"
        )
        return (
            "你是南极秦岭站本地综合能源 MCP 运维助手。请优先调用工具获取真实运行数据，严禁编造数据，"
            "最终用清晰简洁的简体中文给出结论、关键数据与异常/建议。\n\n"
            f"{_build_mcp_preset_prompt()}\n\n"
            "【高效收敛与防发散铁律】\n"
            f"1. 根据用户问题匹配上述预置模块和工具名，直接调用 {call_sig}；"
            "仅当预置清单未覆盖具体参数或冷门工具时，再对该模块调用 hub_discover_tools(service=..., include_schema=true)，不要盲目先调 hub_list_services。\n"
            "2. 对日常查询（如实时功率、明日气象、预测曲线、告警、调度计划或开关状态），控制在 **1~3 次工具调用内直接作答**：\n"
            "   - **严禁擅自深挖底层库**：除非用户明确要求“排查故障/查数据库/全站巡检”，否则禁止调用 list_databases、describe_database、query_database、hub_health_check 或跨多个无关模块交叉验证；\n"
            "   - **数据异常/不全直接如实告知**：若某接口返回时段未完整覆盖、数据滞后或与其他模块存在口径差异，直接如实列出已查到的数值、时间范围与差异提示，并询问用户是否需要进一步深查，切勿自行连调十几个接口。\n"
            "3. 结合当前用户的历史对话上下文准确承接追问、省略主语或指代（如“它”、“刚才的新能源”、“再对比一下”、“变成可视化网页”）；"
            "若问题可完全依据前几轮已查数据完成，直接作答或直接生成，无需重复盲查。\n"
            f"{delivery_rule}"
        )

    def _llm_tool_definitions(self) -> List[Dict[str, Any]]:
        """构造给 OpenAI 兼容大模型的 MCP 联邦工具声明。"""
        return [
            {
                "type": "function",
                "function": {
                    "name": "hub_list_services",
                    "description": "列出秦岭站 12 个已注册的本机 MCP 业务模块、端点地址和门禁开关。",
                    "parameters": {"type": "object", "properties": {}},
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "hub_health_check",
                    "description": "并发巡检秦岭站下游 12 个 MCP 模块及 FES 前置服务在线状态与延迟。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "services": {"type": "array", "items": {"type": "string"}},
                            "timeout": {"type": "number", "default": 4.0},
                        },
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "hub_discover_tools",
                    "description": "按模块或关键词检索下游 MCP 工具清单与参数 schema。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "service": {"type": "string"},
                            "keyword": {"type": "string"},
                            "include_schema": {"type": "boolean", "default": False},
                            "limit": {"type": "integer", "default": 40},
                        },
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "hub_call_tool",
                    "description": "调用指定下游模块的本机 MCP 工具（高危操作默认拦截）。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "service": {"type": "string"},
                            "tool_name": {"type": "string"},
                            "arguments": {"type": "object"},
                            "confirm_high_risk": {"type": "boolean", "default": False},
                        },
                        "required": ["service", "tool_name"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "get_station_overview",
                    "description": "[离线可用] 获取秦岭站本地工作区设备总览与数据库清单。",
                    "parameters": {"type": "object", "properties": {}},
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "list_databases",
                    "description": "[离线可用] 列出秦岭站所有可查询 SQLite 数据库。",
                    "parameters": {"type": "object", "properties": {}},
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "describe_database",
                    "description": "[离线可用] 查看指定 SQLite 数据库的表结构及行数。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "db_path": {"type": "string"},
                            "include_counts": {"type": "boolean", "default": False},
                        },
                        "required": ["db_path"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "query_database",
                    "description": "[离线可用] 对指定 SQLite 数据库执行只读 SELECT 查询。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "db_path": {"type": "string"},
                            "sql": {"type": "string"},
                            "limit": {"type": "integer", "default": 50},
                        },
                        "required": ["db_path", "sql"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "get_model_summary",
                    "description": "[离线可用] 读取秦岭站微电网模型摘要并按关键词检索量测点。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "keyword": {"type": "string"},
                            "limit": {"type": "integer", "default": 50},
                        },
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "list_analysis_files",
                    "description": "[离线可用] 列出秦岭站 analysis 目录下的运行分析报告、统计表与数据文件。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "category": {"type": "string"},
                            "limit": {"type": "integer", "default": 100},
                        },
                    },
                },
            },
        ]

    def _run_antigravity_agent(
        self,
        user_text: str,
        steps: List[str],
        report_step: ProgressCallback,
        cancel_event: Optional[threading.Event] = None,
    ) -> Tuple[str, ReportContent, List[str]]:
        _check_cancelled(cancel_event)
        if self._ag_runner is None:
            self._ag_runner = AntigravitySessionRunner(
                bridge=self,
                client_id=self.client_id,
                artifact_dir=self.artifact_dir,
                sessions_dir=self.sessions_dir,
            )

        model = str(self.llm_cfg.get("model", "")).strip() or "antigravity"
        timeout_sec = max(240.0, float(self.llm_cfg.get("timeout_sec", 240)))
        system_prompt = self._build_system_prompt(for_antigravity=True)

        raw_reply, tool_trace_rows, workspace_html = self._ag_runner.chat(
            user_text=user_text,
            system_prompt=system_prompt,
            report_step=report_step,
            timeout_sec=timeout_sec,
            cancel_event=cancel_event,
        )
        _check_cancelled(cancel_event)
        clean_reply, fenced_html = extract_visual_html(raw_reply)
        visual_html = workspace_html or fenced_html
        if visual_html and not clean_reply:
            clean_reply = "已由本机 Google Antigravity 生成交互式可视化网页，可在右侧结果区直接查看或下载。"
        final_answer = clean_reply or raw_reply or "任务已执行完成。"

        report_step("rendering", "Antigravity 执行完成，正在封装交付结果...", 90)
        sections = [ReportSection(heading="分析结论", paragraphs=[final_answer])]
        if tool_trace_rows:
            sections.append(
                ReportSection(
                    heading="Antigravity 工具调用轨迹",
                    table_headers=["序号", "工具名", "状态", "入参摘要"],
                    table_rows=tool_trace_rows,
                )
            )

        rep = ReportContent(
            title=f"Antigravity 智能报告：{user_text[:28]}",
            subtitle=f"{socket.gethostname()} · Antigravity ({model})",
            summary=final_answer[:360] + ("..." if len(final_answer) > 360 else ""),
            metrics=[
                ("引擎", "Google Antigravity"),
                ("模型", model),
                ("工具调用", str(len(tool_trace_rows))),
                ("主机", socket.gethostname()),
            ],
            sections=sections,
            steps=steps,
            raw_html=visual_html,
        )
        return final_answer, rep, steps

    def _run_llm_agent(
        self,
        user_text: str,
        steps: List[str],
        report_step: ProgressCallback,
        cancel_event: Optional[threading.Event] = None,
    ) -> Tuple[str, ReportContent, List[str]]:
        _check_cancelled(cancel_event)
        if self._resolve_llm_engine() == "antigravity":
            return self._run_antigravity_agent(user_text, steps, report_step, cancel_event=cancel_event)

        import httpx

        base_url = str(self.llm_cfg["base_url"]).rstrip("/")
        api_key = str(self.llm_cfg["api_key"])
        model = str(self.llm_cfg["model"])
        max_turns = max(1, min(int(self.llm_cfg.get("max_turns", 6)), 12))
        timeout_sec = float(self.llm_cfg.get("timeout_sec", 60))
        reasoning_effort = str(self.llm_cfg.get("reasoning_effort", "")).strip()

        system_prompt = self._build_system_prompt(for_antigravity=False)

        history_msgs = self.get_history_snapshot()
        messages: List[Dict[str, Any]] = [
            {"role": "system", "content": system_prompt},
            *history_msgs,
            {"role": "user", "content": user_text},
        ]
        tools_schema = self._llm_tool_definitions()
        tool_trace_rows: List[List[str]] = []
        final_answer = ""

        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }

        def build_payload(include_tools: bool) -> Dict[str, Any]:
            payload: Dict[str, Any] = {
                "model": model,
                "messages": messages,
                "temperature": 0.2,
            }
            if include_tools:
                payload["tools"] = tools_schema
                payload["tool_choice"] = "auto"
            if reasoning_effort:
                payload["reasoning_effort"] = reasoning_effort
            return payload

        def execute_single_tool(tc: Dict[str, Any]) -> Tuple[str, str, Dict[str, Any], Any, str]:
            fn_name = tc["function"]["name"]
            raw_args = tc["function"].get("arguments") or "{}"
            try:
                fn_args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                if not isinstance(fn_args, dict):
                    fn_args = {}
            except Exception:
                fn_args = {}

            label = fn_name
            if fn_name == "hub_call_tool" and fn_args.get("service") and fn_args.get("tool_name"):
                label = f"{fn_args['service']}.{fn_args['tool_name']}"

            try:
                tool_result = self.invoke_hub_tool(fn_name, fn_args)
                status_label = "成功"
            except Exception as exc:
                tool_result = {"error": str(exc)}
                status_label = f"异常: {exc}"
            return tc["id"], fn_name, fn_args, tool_result, f"{status_label}|{label}"

        with httpx.Client(timeout=timeout_sec) as client:
            with self._http_lock:
                self._active_http_clients.add(client)
            try:
                for turn in range(1, max_turns + 1):
                    _check_cancelled(cancel_event)
                    pct = min(78, 15 + turn * 10)
                    report_step("thinking", f"第 {turn} 轮分析与规划（{model}）...", pct)

                    try:
                        resp = client.post(
                            f"{base_url}/chat/completions",
                            headers=headers,
                            json=build_payload(include_tools=True),
                        )
                    except Exception:
                        _check_cancelled(cancel_event)
                        raise
                    _check_cancelled(cancel_event)
                    resp.raise_for_status()
                    body = resp.json()
                    choice = body["choices"][0]
                    msg = choice["message"]
                    messages.append(msg)

                    tool_calls = msg.get("tool_calls") or []
                    if not tool_calls:
                        final_answer = (msg.get("content") or "").strip() or "任务已执行完成。"
                        break

                    # 单轮多个工具并发执行，减少串行等待时间
                    for tc in tool_calls:
                        _check_cancelled(cancel_event)
                        fn_name = tc["function"]["name"]
                        raw_args = tc["function"].get("arguments") or "{}"
                        detail = fn_name
                        if fn_name == "hub_call_tool":
                            try:
                                parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                                if isinstance(parsed_args, dict) and parsed_args.get("service") and parsed_args.get("tool_name"):
                                    detail = f"{parsed_args['service']}.{parsed_args['tool_name']}"
                            except Exception:
                                pass
                        report_step("tool_call", f"调用本机 MCP: {detail}", min(82, pct + 5))

                    if len(tool_calls) == 1:
                        results = [execute_single_tool(tool_calls[0])]
                    else:
                        with ThreadPoolExecutor(max_workers=min(4, len(tool_calls))) as pool:
                            results = list(pool.map(execute_single_tool, tool_calls))

                    _check_cancelled(cancel_event)
                    for tc_id, fn_name, fn_args, tool_result, status_meta in results:
                        status_label = status_meta.split("|", 1)[0]
                        tool_trace_rows.append([
                            str(turn),
                            fn_name,
                            status_label,
                            _truncate_json(fn_args, 160).replace("\n", " "),
                        ])
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": tc_id,
                                "content": _truncate_json(tool_result, 5000),
                            }
                        )

                # 若达到最大轮数仍未给出文本结论，补发一轮禁止调工具的强制总结，绝不浪费已查数据
                if not final_answer:
                    _check_cancelled(cancel_event)
                    report_step("thinking", "已收集足够数据，正在汇总最终结论...", 85)
                    messages.append(
                        {
                            "role": "user",
                            "content": "工具调用次数已达上限，请不要再调用任何工具，直接基于以上已获取的真实数据用简洁中文给出最终答案、关键数值与必要提示。",
                        }
                    )
                    try:
                        resp = client.post(
                            f"{base_url}/chat/completions",
                            headers=headers,
                            json=build_payload(include_tools=False),
                        )
                        _check_cancelled(cancel_event)
                        resp.raise_for_status()
                        body = resp.json()
                        final_answer = (body["choices"][0]["message"].get("content") or "").strip()
                    except TaskCancelledError:
                        raise
                    except Exception as exc:
                        _check_cancelled(cancel_event)
                        report_step("warning", f"最终汇总请求异常: {exc}", 88)
                    if not final_answer:
                        final_answer = "已达到最大工具调用轮数，请展开下方本机 MCP 调用轨迹查看执行记录。"
            finally:
                with self._http_lock:
                    self._active_http_clients.discard(client)

        clean_reply, visual_html = extract_visual_html(final_answer)
        if visual_html:
            final_answer = clean_reply

        report_step("rendering", "AI 分析完成，正在生成报告...", 90)
        sections = [ReportSection(heading="分析结论", paragraphs=[final_answer])]
        if tool_trace_rows:
            sections.append(
                ReportSection(
                    heading="本机 MCP 调用轨迹",
                    table_headers=["轮次", "工具名", "结果", "入参摘要"],
                    table_rows=tool_trace_rows,
                )
            )

        rep = ReportContent(
            title=f"智能运维报告：{user_text[:28]}",
            subtitle=f"{socket.gethostname()} · {model}",
            summary=final_answer[:360] + ("..." if len(final_answer) > 360 else ""),
            metrics=[
                ("模型", model),
                ("MCP 调用次数", str(len(tool_trace_rows))),
                ("主机", socket.gethostname()),
            ],
            sections=sections,
            steps=steps,
            raw_html=visual_html,
        )
        return final_answer, rep, steps
