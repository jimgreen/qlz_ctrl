#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
远程控制与本机 MCP 移动对话原型全量自动化测试：
1. HMAC-SHA256 验签、防伪造、防重放与过期拦截。
2. 跨语言校验 index.html 中 canonicalJson / sha256BytesFallback / hmacSha256Hex 与 Python 逐字节一致。
3. 本机 MCP 联邦桥接实测（/服务、/总览、/帮助 与实时过程日志回调）。
4. HTML / PDF（无头 Edge/Chrome） / Word (.docx) 三格式报告真实导出与文件头校验。
5. 48KB 文件分片与 Base64 + SHA-256 重组一致性。
6. SQLite 历史留痕写入、关键词检索与附件查找。
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from mcp_bridge import AntigravitySessionRunner, PRESET_MCP_MODULES, QinlingMCPBridge, _build_mcp_preset_prompt, compact_tool_result, extract_visual_html
from pc_agent import (
    ClientSessionManager,
    ReplayGuard,
    SingleInstanceLock,
    build_sign_message,
    canonical_json,
    compute_hmac_sha256,
    parse_cmd_topic,
    slice_file_chunks,
    verify_and_dispatch,
)
from report_builder import (
    ReportContent,
    ReportSection,
    TaskHistoryStore,
    export_report,
    find_headless_browser,
)


PROTO_DIR = Path(__file__).resolve().parent


class TestRemoteControlProto(unittest.TestCase):
    def setUp(self) -> None:
        self.secret = "test_shared_secret_9f8a7b6c5d4e3f2a"
        self.guard = ReplayGuard(ttl_sec=120)
        self.now = 1796275000

    def _make_signed(self, req_id: str, ts: int, action: str, params: dict, secret: str | None = None) -> str:
        sig = compute_hmac_sha256(secret or self.secret, req_id, ts, action, params)
        return json.dumps(
            {"req_id": req_id, "ts": ts, "action": action, "params": params, "sig": sig},
            ensure_ascii=False,
        )

    def test_valid_actions(self) -> None:
        raw_ping = self._make_signed("r-1", self.now, "ping", {"note": "你好"})
        code, msg, data, req_id = verify_and_dispatch(raw_ping, self.secret, self.guard, now_ts=self.now)
        self.assertEqual((code, msg, req_id), (0, "ok", "r-1"))
        self.assertTrue(data["pong"])
        self.assertEqual(data["echo_note"], "你好")

        raw_sys = self._make_signed("r-2", self.now, "sys_info", {})
        code, msg, data, _ = verify_and_dispatch(raw_sys, self.secret, self.guard, now_ts=self.now)
        self.assertEqual((code, msg), (0, "ok"))
        self.assertIn("hostname", data)

    def test_security_guards(self) -> None:
        forged = self._make_signed("r-safe", self.now, "ping", {}, secret="wrong_secret")
        self.assertEqual(verify_and_dispatch(forged, self.secret, self.guard, now_ts=self.now)[0], 401)
        valid = self._make_signed("r-safe", self.now, "ping", {})
        self.assertEqual(verify_and_dispatch(valid, self.secret, self.guard, now_ts=self.now)[0], 0)
        # 重放同一 req_id 拦截
        self.assertEqual(verify_and_dispatch(valid, self.secret, self.guard, now_ts=self.now + 1)[0], 409)
        # 过期时间戳拦截
        expired = self._make_signed("r-old", self.now - 120, "ping", {})
        self.assertEqual(verify_and_dispatch(expired, self.secret, self.guard, max_skew_sec=60, now_ts=self.now)[0], 403)

    def test_mcp_bridge_local_commands_and_progress(self) -> None:
        bridge = QinlingMCPBridge(mcp_dir="d:/qinling/mcp", allow_control=False, llm_cfg={"enabled": False})
        events: list[tuple[str, str, int]] = []

        def on_prog(stage: str, text: str, pct: int) -> None:
            events.append((stage, text, pct))

        reply, report, steps = bridge.handle_chat("/服务", emit_progress=on_prog)
        self.assertIn("12", reply)
        self.assertGreaterEqual(len(events), 2)
        self.assertGreaterEqual(len(steps), 2)
        self.assertTrue(report.sections and len(report.sections[0].table_rows) >= 10)

        reply_ov, report_ov, _ = bridge.handle_chat("/总览", emit_progress=on_prog)
        self.assertIn("SQLite", reply_ov)
        self.assertTrue(report_ov.title)

    def test_report_export_html_pdf_docx(self) -> None:
        report = ReportContent(
            title="秦岭站移动巡检测试报告",
            subtitle="unit-test",
            summary="全部测试指标正常，支持中文与表格导出。",
            metrics=[("MCP 在线", "12 / 12"), ("耗时", "120 ms")],
            sections=[
                ReportSection(
                    heading="模块状态表",
                    paragraphs=["以下为自动生成的巡检明细："],
                    table_headers=["模块", "状态", "延迟"],
                    table_rows=[["scada", "在线", "12 ms"], ["agc", "在线", "18 ms"]],
                    code_block='{"ok": true, "station": "秦岭站"}',
                )
            ],
            steps=["[05%] 收到指令", "[50%] 执行巡检", "[100%] 完成"],
        )

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)

            # 1) HTML
            meta_html = export_report(report, "html", out_dir, "test_rpt")
            html_bytes = Path(meta_html["path"]).read_bytes()
            self.assertIn("秦岭站移动巡检测试报告".encode("utf-8"), html_bytes)
            self.assertEqual(hashlib.sha256(html_bytes).hexdigest(), meta_html["sha256"])

            # 2) Word (.docx)
            meta_docx = export_report(report, "docx", out_dir, "test_rpt")
            docx_bytes = Path(meta_docx["path"]).read_bytes()
            self.assertTrue(docx_bytes.startswith(b"PK"))  # OOXML ZIP 头部
            self.assertGreater(meta_docx["size"], 2000)

            # 3) PDF（依赖本机 Edge/Chrome）
            if find_headless_browser() is not None:
                meta_pdf = export_report(report, "pdf", out_dir, "test_rpt")
                pdf_bytes = Path(meta_pdf["path"]).read_bytes()
                self.assertTrue(pdf_bytes.startswith(b"%PDF-"))
                self.assertGreater(meta_pdf["size"], 1000)

    def test_file_chunking_and_history_store(self) -> None:
        raw = b"Qinling-Station-Report-" * 6000  # ~138KB，跨越 3 个 48KB 分片
        chunks = slice_file_chunks(raw)
        self.assertGreaterEqual(len(chunks), 3)
        rebuilt = b"".join(base64.b64decode(c) for c in chunks)
        self.assertEqual(rebuilt, raw)
        self.assertEqual(hashlib.sha256(rebuilt).hexdigest(), hashlib.sha256(raw).hexdigest())

        with tempfile.TemporaryDirectory() as tmp:
            db = TaskHistoryStore(Path(tmp) / "history.db")
            db.save_task(
                req_id="req-hist-1",
                user_text="/巡检 scada",
                output_format="html",
                status="ok",
                reply_text="巡检完成：在线 1/1",
                progress_logs=["[05%] 收到指令", "[100%] 完成"],
                file_meta={
                    "file_id": "fid-001",
                    "filename": "rpt.html",
                    "path": str(Path(tmp) / "rpt.html"),
                    "mime": "text/html; charset=utf-8",
                    "size": 1234,
                    "sha256": "abc123",
                },
            )
            found = db.list_tasks(keyword="scada")
            self.assertEqual(len(found), 1)
            self.assertEqual(found[0]["file_id"], "fid-001")
            rec = db.get_file_record("fid-001")
            self.assertIsNotNone(rec)
            self.assertEqual(rec["filename"], "rpt.html")

    def test_multi_client_isolation_and_routing(self) -> None:
        # 1) 主题路由解析与非法路径防御
        self.assertEqual(parse_cmd_topic("ctrl/pc01/cmd", "ctrl", "pc01"), (True, None))
        self.assertEqual(parse_cmd_topic("ctrl/pc01/cmd/phone_A", "ctrl", "pc01"), (True, "phone_A"))
        self.assertEqual(parse_cmd_topic("ctrl/pc01/cmd/../evil", "ctrl", "pc01"), (False, None))
        self.assertEqual(parse_cmd_topic("ctrl/pc01/other/phone_A", "ctrl", "pc01"), (False, None))

        # 2) 独立会话、专属信箱、独立密钥、独立 allow_control 与并发配额互不干扰
        with tempfile.TemporaryDirectory() as tmp:
            cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": self.secret,
                "max_skew_sec": 60,
                "per_client_concurrency": 1,
                "clients": {
                    "admin_phone": {"secret": "admin_only_secret_123456", "allow_control": True, "concurrency": 2},
                    "guest_phone": {"allow_control": False, "concurrency": 1},
                },
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {"enabled": False},
            }
            mgr = ClientSessionManager(cfg, Path(tmp) / "reports")
            s_admin = mgr.get_or_create("admin_phone")
            s_guest = mgr.get_or_create("guest_phone")

            self.assertEqual(s_admin.topic_resp, "ctrl/pc01/resp/admin_phone")
            self.assertEqual(s_guest.topic_resp, "ctrl/pc01/resp/guest_phone")
            self.assertEqual(s_admin.topic_file, "ctrl/pc01/file/admin_phone")
            self.assertEqual(s_guest.topic_file, "ctrl/pc01/file/guest_phone")
            self.assertNotEqual(s_admin.reports_dir, s_guest.reports_dir)
            self.assertTrue(s_admin.allow_control)
            self.assertFalse(s_guest.allow_control)
            self.assertIsNot(s_admin.mcp_bridge, s_guest.mcp_bridge)

            # 单客户端占满配额时，不影响另一个客户端获取配额
            self.assertTrue(s_guest.try_acquire())
            self.assertFalse(s_guest.try_acquire())  # guest 已满 1
            self.assertTrue(s_admin.try_acquire())   # admin 独立不受影响
            s_guest.release()
            s_admin.release()

            # 3) 跨客户端主题篡改与独立密钥拦截
            msg_for_guest = self._make_signed(
                "r-c1", self.now, "ping", {"client_id": "guest_phone"}, secret=self.secret
            )
            # 发到 guest 通道 -> 通过
            code_ok, _, _, _ = verify_and_dispatch(
                msg_for_guest, s_guest.app_secret, s_guest.replay_guard,
                now_ts=self.now, expected_client_id="guest_phone",
            )
            self.assertEqual(code_ok, 0)

            # 截获后重放到另一客户端通道（即便共享同一密钥）-> 403 client_id mismatch
            s_other = mgr.get_or_create("other_phone")
            code_mismatch, _, _, _ = verify_and_dispatch(
                msg_for_guest, s_other.app_secret, s_other.replay_guard,
                now_ts=self.now, expected_client_id="other_phone",
            )
            self.assertEqual(code_mismatch, 403)

            # guest 密钥尝试访问 admin 独立密钥会话 -> 401
            msg_wrong_secret = self._make_signed(
                "r-c2", self.now, "ping", {"client_id": "admin_phone"}, secret=self.secret
            )
            code_401, _, _, _ = verify_and_dispatch(
                msg_wrong_secret, s_admin.app_secret, s_admin.replay_guard,
                now_ts=self.now, expected_client_id="admin_phone",
            )
            self.assertEqual(code_401, 401)

            # 4) SQLite 历史与文件归属严格按 client_id 隔离
            db = TaskHistoryStore(Path(tmp) / "history.db")
            db.save_task(
                req_id="req-a", client_id="admin_phone", user_text="/巡检", output_format="html",
                status="ok", reply_text="admin ok", progress_logs=[],
                file_meta={"file_id": "f-admin", "filename": "a.html", "path": "a.html", "mime": "text/html", "size": 10, "sha256": "aaa"},
            )
            db.save_task(
                req_id="req-g", client_id="guest_phone", user_text="/总览", output_format="html",
                status="ok", reply_text="guest ok", progress_logs=[],
                file_meta={"file_id": "f-guest", "filename": "g.html", "path": "g.html", "mime": "text/html", "size": 10, "sha256": "ggg"},
            )
            self.assertEqual([x["req_id"] for x in db.list_tasks(client_id="admin_phone")], ["req-a"])
            self.assertEqual([x["req_id"] for x in db.list_tasks(client_id="guest_phone")], ["req-g"])
            self.assertIsNotNone(db.get_file_record("f-admin", client_id="admin_phone"))
            self.assertIsNone(db.get_file_record("f-admin", client_id="guest_phone"))

    def test_html_js_syntax_and_crypto_match_python(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available for JS cross-check")

        html = (PROTO_DIR / "index.html").read_text(encoding="utf-8")
        js_body = re.findall(r"<script>(.*?)</script>", html, re.S)[-1]
        syntax = subprocess.run(
            [node_bin, "--input-type=commonjs", "--check"],
            input=js_body,
            text=True,
            encoding="utf-8",
            capture_output=True,
        )
        self.assertEqual(syntax.returncode, 0, f"index.html JS 语法错误: {syntax.stderr}")

        m_canon = re.search(r"function canonicalJson\(val\)\s*\{.*?\n    \}", html, re.S)
        m_sha = re.search(r"function sha256BytesFallback\(data\)\s*\{.*?\n    \}", html, re.S)
        m_hex = re.search(r"function bytesToHex\(bytes\)\s*\{.*?\n    \}", html, re.S)
        m_shahex = re.search(r"async function sha256HexBytes\(bytes\)\s*\{.*?\n    \}", html, re.S)
        m_hmac = re.search(r"async function hmacSha256Hex\(secret, message\)\s*\{.*?\n    \}", html, re.S)
        for m in (m_canon, m_sha, m_hex, m_shahex, m_hmac):
            self.assertIsNotNone(m)

        params = {"text": "/巡检 秦岭站", "output_format": "pdf", "nested": [1, {"b": True, "a": None}]}
        req_id = "req-chat-999"
        ts = 1796276000
        action = "chat"
        py_canon = canonical_json(params)
        py_sig = compute_hmac_sha256(self.secret, req_id, ts, action, params)
        py_msg = build_sign_message(req_id, ts, action, params)
        py_file_sha = hashlib.sha256("秦岭站PDF内容".encode("utf-8")).hexdigest()

        js_script = f"""
        const window = {{}};
        {m_canon.group(0)}
        {m_sha.group(0)}
        {m_hex.group(0)}
        {m_shahex.group(0)}
        {m_hmac.group(0)}
        (async () => {{
          const params = {json.dumps(params, ensure_ascii=False)};
          const canon = canonicalJson(params);
          const msg = {json.dumps(req_id)} + "\\n" + {ts} + "\\n" + {json.dumps(action)} + "\\n" + canon;
          const sigFallback = await hmacSha256Hex({json.dumps(self.secret)}, msg);
          const fileSha = await sha256HexBytes(new TextEncoder().encode("秦岭站PDF内容"));
          console.log(JSON.stringify({{ canon, msg, sigFallback, fileSha }}));
        }})();
        """
        proc = subprocess.run(
            [node_bin, "-e", js_script],
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        out = json.loads(proc.stdout.strip())
        self.assertEqual(out["canon"], py_canon)
        self.assertEqual(out["msg"], py_msg)
        self.assertEqual(out["sigFallback"], py_sig)
        self.assertEqual(out["fileSha"], py_file_sha)

    def test_llm_agent_forced_summary_on_max_turns(self) -> None:
        from unittest.mock import patch

        bridge = QinlingMCPBridge(
            mcp_dir="d:/qinling/mcp",
            allow_control=False,
            llm_cfg={
                "enabled": True,
                "base_url": "https://example.invalid/v1",
                "api_key": "fake-key",
                "model": "fake-model",
                "max_turns": 2,
                "timeout_sec": 10,
                "reasoning_effort": "low",
            },
        )
        sent_payloads: list[dict] = []

        class _FakeResp:
            def __init__(self, body: dict) -> None:
                self._body = body

            def raise_for_status(self) -> None:
                return None

            def json(self) -> dict:
                return self._body

        class _FakeClient:
            def __init__(self, *args, **kwargs) -> None:
                pass

            def __enter__(self):
                return self

            def __exit__(self, *args) -> None:
                return None

            def post(self, url, headers=None, json=None):
                sent_payloads.append(json)
                if "tools" in json:
                    turn_idx = len(sent_payloads)
                    return _FakeResp(
                        {
                            "choices": [
                                {
                                    "message": {
                                        "role": "assistant",
                                        "content": "",
                                        "tool_calls": [
                                            {
                                                "id": f"tc-{turn_idx}-a",
                                                "type": "function",
                                                "function": {
                                                    "name": "hub_call_tool",
                                                    "arguments": '{"service":"scada","tool_name":"scada_get_overview","arguments":{}}',
                                                },
                                            },
                                            {
                                                "id": f"tc-{turn_idx}-b",
                                                "type": "function",
                                                "function": {
                                                    "name": "hub_call_tool",
                                                    "arguments": '{"service":"scada","tool_name":"scada_get_energy_flow","arguments":{}}',
                                                },
                                            },
                                        ],
                                    }
                                }
                            ]
                        }
                    )
                return _FakeResp(
                    {"choices": [{"message": {"role": "assistant", "content": "汇总结论：当前风电功率 46.20 kW。"}}]}
                )

        with patch("httpx.Client", _FakeClient), patch.object(
            bridge, "invoke_hub_tool", return_value={"wind_power_kw": 46.2}
        ):
            reply, report, steps = bridge.handle_chat("当前秦岭站风力发电功率是多少？")

        # 前 2 轮带 tools，第 3 轮触发无工具强制总结
        self.assertEqual(len(sent_payloads), 3)
        self.assertIn("tools", sent_payloads[0])
        self.assertIn("tools", sent_payloads[1])
        self.assertNotIn("tools", sent_payloads[2])
        self.assertEqual(sent_payloads[0].get("reasoning_effort"), "low")
        self.assertIn("46.20 kW", reply)
        self.assertNotIn("已达到最大工具调用轮数", reply)
        self.assertTrue(any("scada.scada_get_overview" in s for s in steps))
        # 结果文档仅呈现纯净业务结论，不包含内部工具轨迹与执行过程日志
        self.assertEqual(len(report.sections), 1)
        self.assertEqual(report.steps, [])

    def test_preset_mcp_modules_cover_all_registered_services(self) -> None:
        bridge = QinlingMCPBridge(mcp_dir="d:/qinling/mcp", allow_control=False, llm_cfg={"enabled": False})
        svcs = bridge.invoke_hub_tool("hub_list_services")["services"]
        registered = {s["name"] for s in svcs}
        preset = {item["service"] for item in PRESET_MCP_MODULES}
        self.assertEqual(preset, registered, f"预置模块与已注册服务不一致: 缺少 {registered - preset}")

        prompt = _build_mcp_preset_prompt()
        for name in registered:
            self.assertIn(f"service='{name}'", prompt)
        self.assertIn("fes", prompt)
        self.assertIn("analysis", prompt)

        tool_names = {t["function"]["name"] for t in bridge._llm_tool_definitions()}
        self.assertIn("describe_database", tool_names)
        self.assertIn("list_analysis_files", tool_names)

    def test_per_client_context_memory_persistence_and_reset(self) -> None:
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as tmp:
            db = TaskHistoryStore(Path(tmp) / "history.db")
            # 模拟 user_a 曾经历过一次 /新对话，再询问新能源情况
            db.save_task(
                req_id="old-1", client_id="user_a", user_text="很早以前的问题",
                output_format="html", status="ok", reply_text="旧回答", progress_logs=[],
            )
            db.save_task(
                req_id="rst-1", client_id="user_a", user_text="/新对话",
                output_format="html", status="ok", reply_text="已清空", progress_logs=[],
            )
            db.save_task(
                req_id="new-1", client_id="user_a", user_text="当前新能源发电情况如何？",
                output_format="html", status="ok", reply_text="风电 46.2 kW，光伏 50.28 kW。", progress_logs=[],
            )
            db.save_task(
                req_id="b-1", client_id="user_b", user_text="柴发功率多少？",
                output_format="html", status="ok", reply_text="柴发 93.53 kW。", progress_logs=[],
            )

            cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": self.secret,
                "max_skew_sec": 60,
                "per_client_concurrency": 2,
                "clients": {},
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {
                    "enabled": True,
                    "base_url": "https://example.invalid/v1",
                    "api_key": "fake-key",
                    "model": "fake-model",
                    "max_turns": 3,
                    "max_history_turns": 1024,
                    "timeout_sec": 10,
                },
            }
            mgr = ClientSessionManager(cfg, Path(tmp) / "reports", history_store=db)
            sa = mgr.get_or_create("user_a")
            sb = mgr.get_or_create("user_b")

            # 1) 验证默认 1024 轮与重启自动恢复（只恢复 /新对话 之后的记录，且与 user_b 严格隔离）
            self.assertEqual(sa.mcp_bridge._max_history_turns, 1024)
            ha = sa.mcp_bridge.get_history_snapshot()
            hb = sb.mcp_bridge.get_history_snapshot()
            self.assertEqual(len(ha), 2)
            self.assertEqual(ha[0]["content"], "当前新能源发电情况如何？")
            self.assertIn("46.2 kW", ha[1]["content"])
            self.assertEqual(len(hb), 2)
            self.assertEqual(hb[0]["content"], "柴发功率多少？")

            # 2) 验证 user_a 追问时，LLM 收到的 messages 完整携带上一轮上下文
            captured: list[dict] = []

            class _FakeResp:
                def raise_for_status(self) -> None:
                    return None

                def json(self) -> dict:
                    return {"choices": [{"message": {"role": "assistant", "content": "承接上文：新能源合计 96.48 kW。"}}]}

            class _FakeClient:
                def __init__(self, *args, **kwargs) -> None:
                    pass

                def __enter__(self):
                    return self

                def __exit__(self, *args) -> None:
                    return None

                def post(self, url, headers=None, json=None):
                    captured.append(json)
                    return _FakeResp()

            with patch("httpx.Client", _FakeClient):
                reply, _, _ = sa.mcp_bridge.handle_chat("那它们加起来一共多少？")

            self.assertIn("96.48", reply)
            sent_msgs = captured[0]["messages"]
            self.assertEqual(sent_msgs[1]["role"], "user")
            self.assertEqual(sent_msgs[1]["content"], "当前新能源发电情况如何？")
            self.assertEqual(sent_msgs[2]["role"], "assistant")
            self.assertEqual(sent_msgs[3]["content"], "那它们加起来一共多少？")
            # 已追加到 user_a 历史中（共 2 轮 = 4 条），且不影响 user_b
            self.assertEqual(len(sa.mcp_bridge.get_history_snapshot()), 4)
            self.assertEqual(len(sb.mcp_bridge.get_history_snapshot()), 2)

            # 3) 验证 /新对话 清空 user_a 上下文但不影响 user_b
            rst_reply, _, _ = sa.mcp_bridge.handle_chat("/新对话")
            self.assertIn("已清空", rst_reply)
            self.assertEqual(len(sa.mcp_bridge.get_history_snapshot()), 0)
            self.assertEqual(len(sb.mcp_bridge.get_history_snapshot()), 2)

    def test_visual_html_extraction_and_antigravity_engine_routing(self) -> None:
        raw_text = (
            "已生成秦岭站新能源可视化页面：\n\n"
            "```html\n<!DOCTYPE html><html><body><h1>风电 46.2 kW</h1></body></html>\n```"
        )
        cleaned, html_code = extract_visual_html(raw_text)
        self.assertNotIn("<!DOCTYPE html>", cleaned)
        self.assertIn("已生成秦岭站新能源可视化页面", cleaned)
        self.assertIn("<h1>风电 46.2 kW</h1>", html_code)

        # 验证 export_report 优先直出 raw_html 而非套静态壳
        rep = ReportContent(title="测试", summary=cleaned, raw_html=html_code)
        with tempfile.TemporaryDirectory() as tmp:
            meta = export_report(rep, "html", Path(tmp), "vis_test")
            exported = Path(meta["path"]).read_text(encoding="utf-8")
            self.assertEqual(exported, html_code)

        # 验证 auto 模式下 Google Gemini 自动路由到 antigravity 引擎，非 Google 网关走 openai_compat
        b_google = QinlingMCPBridge(
            llm_cfg={
                "enabled": True,
                "engine": "auto",
                "base_url": "https://generativelanguage.googleapis.com/v1beta/openai",
                "api_key": "fake",
                "model": "gemini-4-hydrogen",
            }
        )
        self.assertEqual(b_google._resolve_llm_engine(), "antigravity")

        b_ds = QinlingMCPBridge(
            llm_cfg={
                "enabled": True,
                "engine": "auto",
                "base_url": "https://api.deepseek.com/v1",
                "api_key": "fake",
                "model": "deepseek-chat",
            }
        )
        self.assertEqual(b_ds._resolve_llm_engine(), "openai_compat")

    def test_per_client_task_cancellation_isolated(self) -> None:
        import threading
        from mcp_bridge import TaskCancelledError

        with tempfile.TemporaryDirectory() as tmp:
            cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": self.secret,
                "max_skew_sec": 60,
                "per_client_concurrency": 1,
                "clients": {},
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {"enabled": False},
            }
            mgr = ClientSessionManager(cfg, Path(tmp) / "reports")
            s_a = mgr.get_or_create("client_a")
            s_b = mgr.get_or_create("client_b")

            # 模拟 client_a 正在执行一个耗时任务且并发槽已满
            self.assertTrue(s_a.try_acquire())
            ev_a = s_a.register_cancel("req-a-slow")
            ev_b = s_b.register_cancel("req-b-ok")

            # 中止 client_a 仅置位 ev_a，不影响 client_b
            cancelled = s_a.cancel_tasks(target_req_id="req-a-slow")
            self.assertEqual(cancelled, ["req-a-slow"])
            self.assertTrue(ev_a.is_set())
            self.assertFalse(ev_b.is_set())

            # 携带已置位 cancel_event 执行 handle_chat 立刻抛出 TaskCancelledError，且不污染上下文
            with self.assertRaises(TaskCancelledError):
                s_a.mcp_bridge.handle_chat("/服务", cancel_event=ev_a)
            self.assertEqual(s_a.mcp_bridge.get_history_snapshot(), [])

            # client_b 未被取消，正常完成执行
            reply_b, _, _ = s_b.mcp_bridge.handle_chat("/帮助", cancel_event=ev_b)
            self.assertIn("/巡检", reply_b)

            s_a.unregister_cancel("req-a-slow")
            s_a.release()
            s_b.unregister_cancel("req-b-ok")

    def test_compact_tool_result_shrinks_huge_forecast_payload(self) -> None:
        huge_series = [
            {
                "timestamp": f"2026-12-03T{i // 4:02d}:{(i % 4) * 15:02d}:00Z",
                "wind_speed_mps": 4.5 + i * 0.01,
                "temperature_c": -12.0 + i * 0.05,
                "solar_radiation_wm2": 200.0 + i,
                "detail_blob": "x" * 1200,
            }
            for i in range(96)
        ]
        raw_payload = {
            "service": "forecast",
            "tool_name": "forecast_get_overview",
            "result": {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            {
                                "point_id": "P001",
                                "focus_summary": {"count": 96, "max_wind_speed_mps": 5.45},
                                "series": huge_series,
                            },
                            ensure_ascii=False,
                        ),
                    }
                ]
            },
        }
        raw_len = len(json.dumps(raw_payload, ensure_ascii=False))
        self.assertGreater(raw_len, 100000)

        compacted = compact_tool_result(
            raw_payload,
            max_chars=8000,
            max_list_items=12,
            convergence_hint="请立即收敛作答",
        )
        compacted_str = json.dumps(compacted, ensure_ascii=False)
        self.assertLessEqual(len(compacted_str), 8600)
        self.assertEqual(compacted.get("_convergence_hint"), "请立即收敛作答")
        self.assertIn("max_wind_speed_mps", compacted_str)

    def test_single_instance_lock_prevents_duplicate_agent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lock_path = Path(tmp) / "pc_agent_pc01.lock"
            lock1 = SingleInstanceLock(lock_path)
            lock2 = SingleInstanceLock(lock_path)
            try:
                self.assertTrue(lock1.acquire())
                self.assertFalse(lock2.acquire())
            finally:
                lock1.release()
                lock2.release()
            # 释放后新实例可正常抢锁
            lock3 = SingleInstanceLock(lock_path)
            try:
                self.assertTrue(lock3.acquire())
            finally:
                lock3.release()

    def test_antigravity_runner_auto_heals_corrupted_session(self) -> None:
        import asyncio
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as tmp:
            bridge = QinlingMCPBridge(
                llm_cfg={"enabled": True, "engine": "antigravity", "api_key": "fake", "model": "gemini-4-hydrogen"},
                client_id="heal-user",
                artifact_dir=Path(tmp) / "reports",
                sessions_dir=Path(tmp) / "sessions",
            )
            bridge.append_history("新能源功率多少？", "总功率 96.48 kW。")
            runner = AntigravitySessionRunner(
                bridge=bridge,
                client_id="heal-user",
                artifact_dir=Path(tmp) / "reports",
                sessions_dir=Path(tmp) / "sessions",
            )
            seen_cids: list[str] = []
            seen_prompts: list[str] = []

            class _FlakyAgent:
                def __init__(self, cfg) -> None:
                    self.cfg = cfg
                    seen_cids.append(cfg.conversation_id)
                    seen_prompts.append(str(cfg.system_instructions))

                async def __aenter__(self):
                    if len(seen_cids) == 1:
                        raise RuntimeError("Failed to initialize conversation at ws://localhost:58925/")
                    return self

                async def __aexit__(self, *args):
                    return None

            steps_seen: list[str] = []
            with patch("google.antigravity.Agent", _FlakyAgent):
                agent = asyncio.run(
                    runner._ensure_agent_async("BASE_PROMPT", lambda _s, m, _p: steps_seen.append(m))
                )
            self.assertIsNotNone(agent)
            self.assertEqual(len(seen_cids), 2)
            self.assertNotEqual(seen_cids[0], seen_cids[1])
            self.assertIn("96.48 kW", seen_prompts[1])
            self.assertTrue(any("自愈" in s for s in steps_seen))
            self.assertEqual(runner._read_epoch(), 2)

    def test_visual_report_renders_markdown_svg_without_process_noise(self) -> None:
        from report_builder import render_html

        md_answer = (
            "### 当前负荷功率\n"
            "- **常规负荷功率**：**298.98 kW**\n"
            "- **制氢负荷功率**：**50.01 kW**\n"
            "- **全站总负荷功率**：**348.99 kW**\n\n"
            "### 同期供电结构\n"
            "- 光伏：**50.28 kW**｜风电：**46.20 kW**｜柴发：**93.53 kW**｜储能：**164.43 kW**\n\n"
            "> 异常提示：当前数据质量为 `fault`，请关注 RTU 通信状态。"
        )
        rep = ReportContent(
            title="当前负荷功率",
            summary="",
            sections=[ReportSection(heading="分析结论", paragraphs=[md_answer])],
            steps=["[05%] 收到指令", "[25%] 思考中"],
        )
        html_out = render_html(rep)
        # 1) 不包含过程日志、不重复印摘要、不裸露 Markdown 标记
        self.assertNotIn("执行过程日志", html_out)
        self.assertNotIn("Antigravity 智能报告", html_out)
        self.assertNotIn("### 当前负荷功率", html_out)
        self.assertNotIn("**298.98 kW**", html_out)
        # 2) 包含语义化 HTML、自动业务 KPI 与内联 SVG 可视化柱状图
        self.assertIn("<strong>298.98 kW</strong>", html_out)
        self.assertIn('class="kpi-strip"', html_out)
        self.assertIn("<svg viewBox=", html_out)
        self.assertIn("功率对比 (kW)", html_out)
        self.assertIn("callout-warn", html_out)

    def test_dual_engine_config_and_cli_override(self) -> None:
        from pc_agent import load_config, parse_cli_args

        args_ds = parse_cli_args(["--engine", "deepseek", "--model", "deepseek-v4-pro"])
        self.assertEqual(args_ds.engine, "deepseek")
        self.assertEqual(args_ds.model, "deepseek-v4-pro")

        args_ag = parse_cli_args(["custom.json", "-e", "antigravity"])
        self.assertEqual(args_ag.config, "custom.json")
        self.assertEqual(args_ag.engine, "antigravity")

        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = Path(tmp) / "cfg.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "broker_host": "example.emqxsl.cn",
                        "username": "u",
                        "password": "p",
                        "device_id": "pc01",
                        "app_secret": "sec123",
                        "llm": {
                            "enabled": True,
                            "engine": "antigravity",
                            "deepseek": {"api_key": "sk-ds-fake", "model": "deepseek-flash"},
                            "antigravity": {"api_key": "ag-fake", "model": "gemini-4-hydrogen"},
                        },
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            cfg1 = load_config(cfg_path, engine_override="deepseek", model_override="deepseek-v4-pro")
            self.assertEqual(cfg1["llm"]["engine"], "deepseek")
            self.assertEqual(cfg1["llm"]["deepseek"]["model"], "deepseek-v4-pro")
            self.assertEqual(cfg1["llm"]["deepseek"]["api_key"], "sk-ds-fake")
            # 不破坏另一引擎配置
            self.assertEqual(cfg1["llm"]["antigravity"]["model"], "gemini-4-hydrogen")
            self.assertEqual(cfg1["llm"]["antigravity"]["api_key"], "ag-fake")

            cfg2 = load_config(cfg_path, engine_override="antigravity")
            self.assertEqual(cfg2["llm"]["engine"], "antigravity")
            self.assertEqual(cfg2["llm"]["antigravity"]["model"], "gemini-4-hydrogen")

    def test_per_request_engine_override_two_way_routing(self) -> None:
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as tmp:
            bridge = QinlingMCPBridge(
                llm_cfg={
                    "enabled": True,
                    "engine": "deepseek",
                    "deepseek": {"api_key": "sk-ds-fake", "model": "deepseek-flash"},
                    "antigravity": {"api_key": "ag-fake", "model": "gemini-4-hydrogen"},
                },
                client_id="dual-user",
                artifact_dir=Path(tmp) / "reports",
                sessions_dir=Path(tmp) / "ag_sessions",
                dsh_sessions_dir=Path(tmp) / "dsh_sessions",
            )
            self.assertEqual(bridge._resolve_llm_engine(), "deepseek")
            self.assertEqual(bridge._resolve_llm_engine("antigravity"), "antigravity")
            self.assertEqual(bridge._resolve_llm_engine("dsh"), "deepseek")
            self.assertEqual(bridge._resolve_llm_engine("agy"), "antigravity")

            called: list[str] = []

            def fake_ds(user_text, steps, report_step, cancel_event=None):
                called.append(f"deepseek:{user_text}")
                return "DS答复", ReportContent(title=user_text, summary="DS答复"), steps

            def fake_ag(user_text, steps, report_step, cancel_event=None):
                called.append(f"antigravity:{user_text}")
                return "AG答复", ReportContent(title=user_text, summary="AG答复"), steps

            with patch.object(bridge, "_run_deepseek_agent", side_effect=fake_ds), patch.object(
                bridge, "_run_antigravity_agent", side_effect=fake_ag
            ):
                r1, _, _ = bridge.handle_chat("查负荷", engine_override="deepseek")
                r2, _, _ = bridge.handle_chat("查光伏", engine_override="antigravity")

            self.assertEqual(r1, "DS答复")
            self.assertEqual(r2, "AG答复")
            self.assertEqual(called, ["deepseek:查负荷", "antigravity:查光伏"])

            # 若显式指定未配置密钥的引擎，返回明确提示而非静默切换
            bridge_only_ds = QinlingMCPBridge(
                llm_cfg={
                    "enabled": True,
                    "engine": "deepseek",
                    "deepseek": {"api_key": "sk-ds-fake", "model": "deepseek-flash"},
                    "antigravity": {"api_key": "", "model": "gemini-4-hydrogen"},
                }
            )
            tip, _, _ = bridge_only_ds.handle_chat("查负荷", engine_override="antigravity")
            self.assertIn("未就绪", tip)
            self.assertIn("antigravity", tip)

    def test_deepseek_harness_runner_patch_and_mock_chat(self) -> None:
        import os
        from types import SimpleNamespace
        from unittest.mock import patch
        from mcp_bridge import DeepSeekHarnessSessionRunner

        with tempfile.TemporaryDirectory() as tmp:
            bridge = QinlingMCPBridge(
                mcp_dir="d:/qinling/mcp",
                llm_cfg={
                    "enabled": True,
                    "engine": "deepseek",
                    "deepseek": {
                        "api_key": "sk-ds-fake",
                        "model": "deepseek-flash",
                        "reasoning_effort": "high",
                    },
                },
                client_id="dsh-user",
                artifact_dir=Path(tmp) / "reports",
                dsh_sessions_dir=Path(tmp) / "dsh_sessions",
            )
            runner = DeepSeekHarnessSessionRunner(
                bridge=bridge,
                client_id="dsh-user",
                artifact_dir=Path(tmp) / "reports",
                sessions_dir=Path(tmp) / "dsh_sessions",
            )

            patch_path = runner._write_patch_file("秦岭测试系统指令")
            parsed_patch = json.loads(patch_path.read_text(encoding="utf-8"))
            self.assertIsInstance(parsed_patch, list)
            ids = {item["id"] for item in parsed_patch}
            self.assertIn("system-prompt", ids)
            if Path("d:/qinling/mcp/server.py").exists():
                self.assertIn("mcp-manager", ids)

            class _FakeSession:
                def run(self, text, on_notification=None, time_zone=None):
                    if on_notification:
                        on_notification(
                            SimpleNamespace(
                                method="session.event",
                                payload={
                                    "event": {
                                        "type": "tool/call",
                                        "data": {
                                            "name": "mcp__qinling-energy-hub__hub_call_tool",
                                            "arguments": '{"service":"scada","tool_name":"scada_get_overview","arguments":{}}',
                                        },
                                    }
                                },
                            )
                        )
                    # 模拟模型在工作目录写入可视化 HTML
                    (runner.artifact_dir / "dashboard.html").write_text(
                        "<!DOCTYPE html><html><body><h1>298.98 kW</h1></body></html>",
                        encoding="utf-8",
                    )
                    return SimpleNamespace(
                        final_response="当前常规负荷为 **298.98 kW**。",
                        finish_reason="completed",
                        events=[],
                    )

            captured_cfgs = []

            class _FakeHarness:
                def __init__(self, cfg) -> None:
                    self.cfg = cfg
                    captured_cfgs.append(cfg)

                def start(self) -> None:
                    return None

                def start_session(self, sid: str):
                    return _FakeSession()

                def close(self) -> None:
                    return None

            progress_msgs: list[str] = []
            with patch("deepseek_harness.DeepSeekHarness", _FakeHarness):
                reply, trace, ws_html = runner.chat(
                    "当前负荷多少？",
                    "秦岭测试系统指令",
                    lambda _s, m, _p: progress_msgs.append(m),
                )

            self.assertEqual(len(captured_cfgs), 1)
            if os.name == "nt":
                self.assertEqual(os.path.splitdrive(captured_cfgs[0].runtime_cwd or "")[0].upper(), "C:")

            self.assertIn("298.98 kW", reply)
            self.assertEqual(len(trace), 1)
            self.assertEqual(trace[0][1], "scada.scada_get_overview")
            self.assertTrue(any("scada.scada_get_overview" in m for m in progress_msgs))
            self.assertIn("<h1>298.98 kW</h1>", ws_html)

            # 重置会话递增 epoch
            self.assertEqual(runner._read_epoch(), 1)
            runner.reset_session()
            self.assertEqual(runner._read_epoch(), 2)

            # 模拟历史残留会话导致 session.run 抛出 already exists，验证自动递增 epoch 自愈成功
            attempts = []

            class _ConflictSession:
                def __init__(self, sid: str) -> None:
                    self.sid = sid

                def run(self, text, on_notification=None, time_zone=None):
                    attempts.append(self.sid)
                    if len(attempts) == 1:
                        raise RuntimeError(f'session "{self.sid}" already exists')
                    return SimpleNamespace(final_response="自愈成功", finish_reason="completed", events=[])

            class _ConflictHarness:
                def __init__(self, cfg) -> None:
                    self.cfg = cfg

                def start(self) -> None:
                    return None

                def resume_session(self, sid: str):
                    raise RuntimeError("corrupted session")

                def start_session(self, sid: str):
                    return _ConflictSession(sid)

                def close(self) -> None:
                    return None

            with patch("deepseek_harness.DeepSeekHarness", _ConflictHarness):
                healed_reply, _, _ = runner.chat("重试提问", "秦岭测试系统指令", lambda *_a: None)
            self.assertEqual(healed_reply, "自愈成功")
            self.assertEqual(len(attempts), 2)
            self.assertNotEqual(attempts[0], attempts[1])
            self.assertEqual(runner._read_epoch(), 3)

    def test_mid_run_steer_for_deepseek_and_antigravity_isolated(self) -> None:
        import asyncio
        import threading
        from types import SimpleNamespace
        from unittest.mock import patch
        from google.antigravity.types import Text
        from mcp_bridge import DeepSeekHarnessSessionRunner

        with tempfile.TemporaryDirectory() as tmp:
            # 1) 验证 DeepSeek Harness 原生 session_prompt 运行中注入
            bridge_ds = QinlingMCPBridge(
                llm_cfg={"enabled": True, "engine": "deepseek", "deepseek": {"api_key": "sk-fake", "model": "deepseek-flash"}},
                client_id="steer-ds",
                artifact_dir=Path(tmp) / "ds_rep",
                dsh_sessions_dir=Path(tmp) / "ds_sess",
            )
            runner_ds = DeepSeekHarnessSessionRunner(
                bridge=bridge_ds,
                client_id="steer-ds",
                artifact_dir=Path(tmp) / "ds_rep",
                sessions_dir=Path(tmp) / "ds_sess",
            )
            bridge_ds._dsh_runner = runner_ds

            injected_prompts = []
            started_ev = threading.Event()
            release_ev = threading.Event()

            class _SteerClient:
                def session_prompt(self, sid, blocks, time_zone=None):
                    injected_prompts.append((sid, blocks))
                    release_ev.set()
                    return "mid-steer-1"

            class _SlowSession:
                def run(self, text, on_notification=None, time_zone=None):
                    started_ev.set()
                    release_ev.wait(timeout=3.0)
                    return SimpleNamespace(final_response="已按修正输出", finish_reason="completed", events=[])

            class _SteerHarness:
                def __init__(self, cfg) -> None:
                    self.client = _SteerClient()

                def start(self) -> None:
                    return None

                def resume_session(self, sid: str):
                    raise RuntimeError("not found")

                def start_session(self, sid: str):
                    return _SlowSession()

                def close(self) -> None:
                    return None

            holder = {}

            def _run_ds():
                with patch("deepseek_harness.DeepSeekHarness", _SteerHarness):
                    holder["res"] = runner_ds.chat("初始长任务", "SYS", lambda *_a: None)

            t = threading.Thread(target=_run_ds)
            t.start()
            self.assertTrue(started_ev.wait(timeout=3.0))
            ok, mode = bridge_ds.steer_active("只输出关键指标表")
            t.join(timeout=5.0)
            self.assertTrue(ok)
            self.assertEqual(mode, "deepseek_inbox")
            self.assertEqual(len(injected_prompts), 1)
            self.assertIn("只输出关键指标表", injected_prompts[0][1][0]["text"])
            self.assertEqual(holder["res"][0], "已按修正输出")

            # 2) 验证 Google Antigravity 保留会话热转向（Cancel & Re-steer）
            bridge_ag = QinlingMCPBridge(
                llm_cfg={"enabled": True, "engine": "antigravity", "antigravity": {"api_key": "ag-fake", "model": "gemini-4-hydrogen"}},
                client_id="steer-ag",
                artifact_dir=Path(tmp) / "ag_rep",
                sessions_dir=Path(tmp) / "ag_sess",
            )
            runner_ag = AntigravitySessionRunner(
                bridge=bridge_ag,
                client_id="steer-ag",
                artifact_dir=Path(tmp) / "ag_rep",
                sessions_dir=Path(tmp) / "ag_sess",
            )
            bridge_ag._ag_runner = runner_ag

            ag_prompts = []
            ag_started = threading.Event()

            class _FakeResp:
                def __init__(self, idx: int) -> None:
                    self.idx = idx
                    self.cancelled = False

                async def cancel(self) -> None:
                    self.cancelled = True

                @property
                def chunks(self):
                    async def _gen():
                        if self.idx == 1:
                            ag_started.set()
                            for _ in range(50):
                                if self.cancelled:
                                    raise asyncio.CancelledError()
                                await asyncio.sleep(0.02)
                            yield Text(step_index=0, text="旧回答")
                        else:
                            yield Text(step_index=0, text="修正后的最终可视化结果")
                    return _gen()

            class _FakeAgAgent:
                async def chat(self, prompt: str):
                    ag_prompts.append(prompt)
                    return _FakeResp(len(ag_prompts))

            async def _fake_ensure(_sys, _cb):
                return _FakeAgAgent()

            ag_holder = {}

            def _run_ag():
                with patch.object(runner_ag, "_ensure_agent_async", side_effect=_fake_ensure):
                    ag_holder["res"] = runner_ag.chat("查当前负荷", "SYS", lambda *_a: None)

            t2 = threading.Thread(target=_run_ag)
            t2.start()
            self.assertTrue(ag_started.wait(timeout=3.0))
            ok_ag, mode_ag = bridge_ag.steer_active("补充同比曲线并做成深色图表")
            t2.join(timeout=5.0)
            runner_ag.close()
            self.assertTrue(ok_ag)
            self.assertEqual(mode_ag, "antigravity_resteer")
            self.assertEqual(len(ag_prompts), 2)
            self.assertIn("查当前负荷", ag_prompts[1])
            self.assertIn("补充同比曲线并做成深色图表", ag_prompts[1])
            self.assertEqual(ag_holder["res"][0], "修正后的最终可视化结果")

    def test_history_store_delete_clear_and_time_filter_isolated(self) -> None:
        import time

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            store = TaskHistoryStore(tmp_path / "hist.db")
            f1 = tmp_path / "r1.html"
            f2 = tmp_path / "r2.html"
            f3 = tmp_path / "r3.html"
            for f in (f1, f2, f3):
                f.write_text("<html>ok</html>", encoding="utf-8")

            store.save_task(
                req_id="req-a1", client_id="cli_a", user_text="光伏出力预测",
                output_format="html", status="ok", reply_text="50 kW", progress_logs=[],
                file_meta={"file_id": "fid1", "filename": "r1.html", "path": str(f1), "mime": "text/html", "size": 15, "sha256": "aaa"},
            )
            store.save_task(
                req_id="req-a2", client_id="cli_a", user_text="风电实时负荷",
                output_format="html", status="ok", reply_text="46 kW", progress_logs=[],
                file_meta={"file_id": "fid2", "filename": "r2.html", "path": str(f2), "mime": "text/html", "size": 15, "sha256": "bbb"},
            )
            store.save_task(
                req_id="req-b1", client_id="cli_b", user_text="柴发巡检",
                output_format="html", status="ok", reply_text="93 kW", progress_logs=[],
                file_meta={"file_id": "fid3", "filename": "r3.html", "path": str(f3), "mime": "text/html", "size": 15, "sha256": "ccc"},
            )

            # 1) 跨客户端越权删除被拒
            self.assertFalse(store.delete_task("req-b1", client_id="cli_a"))
            self.assertTrue(f3.exists())

            # 2) 本客户端定点删除成功并清理关联报告文件
            self.assertTrue(store.delete_task("req-a1", client_id="cli_a"))
            self.assertFalse(f1.exists())
            self.assertEqual([r["req_id"] for r in store.list_tasks(client_id="cli_a")], ["req-a2"])

            # 3) 按时间范围 + 关键字组合过滤
            now_ts = int(time.time())
            hits_in = store.list_tasks(keyword="风电", client_id="cli_a", start_ts=now_ts - 60, end_ts=now_ts + 60)
            self.assertEqual(len(hits_in), 1)
            hits_out = store.list_tasks(keyword="风电", client_id="cli_a", start_ts=now_ts + 3600)
            self.assertEqual(len(hits_out), 0)

            # 4) 按客户端清空不影响其他客户端
            cleared = store.clear_tasks(client_id="cli_a")
            self.assertEqual(cleared, 1)
            self.assertFalse(f2.exists())
            self.assertEqual(store.list_tasks(client_id="cli_a"), [])
            self.assertEqual([r["req_id"] for r in store.list_tasks(client_id="cli_b")], ["req-b1"])
            self.assertTrue(f3.exists())

    def test_screen_readonly_channel_isolation_and_anti_crosstalk(self) -> None:
        from pc_agent import (
            compute_screen_secret,
            parse_screen_req_topic,
            verify_screen_request,
        )

        # 1) 只读大屏主题解析
        self.assertEqual(
            parse_screen_req_topic("ctrl/pc01/screen_req/mob-aaa111/scr1-99aa", "ctrl", "pc01"),
            (True, "mob-aaa111", "scr1-99aa"),
        )
        self.assertEqual(
            parse_screen_req_topic("ctrl/pc01/screen_req/mob-aaa111", "ctrl", "pc01"),
            (False, None, None),
        )
        self.assertEqual(
            parse_screen_req_topic("ctrl/pc01/screen_req/../scr1", "ctrl", "pc01"),
            (False, None, None),
        )

        master_secret = "master-secret-key-xyz"
        sec_a = compute_screen_secret(master_secret, "mob-a")
        sec_b = compute_screen_secret(master_secret, "mob-b")
        self.assertNotEqual(sec_a, sec_b)
        self.assertNotEqual(sec_a, master_secret)

        guard = ReplayGuard(ttl_sec=120)
        now = 1700000000

        def _sign(secret: str, req_id: str, action: str, params: dict) -> str:
            sig = compute_hmac_sha256(secret, req_id, now, action, params)
            return json.dumps({"req_id": req_id, "ts": now, "action": action, "params": params, "sig": sig})

        # 2) 合法只读拉取（history_list / history_fetch_file）通过
        raw_ok = _sign(sec_a, "sreq-1", "history_list", {"target_client_id": "mob-a", "screen_id": "scr-1", "limit": 20})
        code, _, parsed, _ = verify_screen_request(
            raw_ok, master_secret, guard, target_client_id="mob-a", screen_id="scr-1", now_ts=now
        )
        self.assertEqual(code, 0)
        self.assertEqual(parsed["action"], "history_list")

        # 3) 重放同 req_id 被拒 409
        code_rep, _, _, _ = verify_screen_request(
            raw_ok, master_secret, guard, target_client_id="mob-a", screen_id="scr-1", now_ts=now
        )
        self.assertEqual(code_rep, 409)

        # 4) 跨手机防串台：用手机 A 的只读密钥查询手机 B，必被拒 401
        raw_cross = _sign(sec_a, "sreq-cross", "history_list", {"target_client_id": "mob-b", "screen_id": "scr-1"})
        code_cross, _, _, _ = verify_screen_request(
            raw_cross, master_secret, guard, target_client_id="mob-b", screen_id="scr-1", now_ts=now
        )
        self.assertEqual(code_cross, 401)

        # 5) 载荷 binding 与主题不匹配必被拒 403
        raw_mismatch = _sign(sec_a, "sreq-mis", "history_list", {"target_client_id": "mob-a", "screen_id": "scr-other"})
        code_mis, _, _, _ = verify_screen_request(
            raw_mismatch, master_secret, guard, target_client_id="mob-a", screen_id="scr-1", now_ts=now
        )
        self.assertEqual(code_mis, 403)

        # 6) 任何写操作（chat / cancel / steer / history_delete / history_clear）一律 403 read-only 拒绝
        for forbidden_act in ("chat", "cancel", "steer", "history_delete", "history_clear", "ping"):
            raw_w = _sign(
                sec_a,
                f"sreq-w-{forbidden_act}",
                forbidden_act,
                {"target_client_id": "mob-a", "screen_id": "scr-1", "text": "恶意指令"},
            )
            c_w, m_w, _, _ = verify_screen_request(
                raw_w, master_secret, guard, target_client_id="mob-a", screen_id="scr-1", now_ts=now
            )
            self.assertEqual(c_w, 403, f"expected 403 for {forbidden_act}, got {c_w} {m_w}")
            self.assertIn("read-only", m_w)

    def test_screen_html_js_syntax_css_vars_and_derived_secret_match(self) -> None:
        from pc_agent import compute_screen_secret

        html_path = Path(__file__).resolve().parent / "screen.html"
        self.assertTrue(html_path.exists())
        html = html_path.read_text(encoding="utf-8")

        # 1) 确认无写操作输入框、无上行 cmd 主题、无远端删除/清空调用且 CSS 变量零缺失
        self.assertNotIn("<textarea", html)
        self.assertNotIn('"history_delete"', html)
        self.assertNotIn('"history_clear"', html)
        self.assertNotIn("/cmd/", html)
        style = re.search(r"<style>(.*?)</style>", html, re.S).group(1)
        defined = set(re.findall(r"(--[a-zA-Z0-9_-]+)\s*:", style))
        used = set(re.findall(r"var\((--[a-zA-Z0-9_-]+)", style))
        self.assertEqual(sorted(used - defined), [])

        # 2) 使用 node 校验 screen.html 内嵌 JS 语法，并验证派生密钥与 Python compute_screen_secret 完全一致
        if shutil.which("node") is None:
            self.skipTest("node 未安装，跳过前端 JS 语法与跨端派生密钥检查")
        script_m = re.search(r"<script>\s*([\s\S]*?)\s*</script>\s*</body>", html)
        self.assertIsNotNone(script_m)
        js_code = script_m.group(1)

        with tempfile.TemporaryDirectory() as tmp:
            js_file = Path(tmp) / "screen.js"
            js_file.write_text(js_code, encoding="utf-8")
            chk = subprocess.run(["node", "--check", str(js_file)], capture_output=True, text=True)
            self.assertEqual(chk.returncode, 0, chk.stderr)

            # 提取 hmacSha256Hex 及依赖验证与 Python compute_screen_secret 一致
            extract_end = js_code.index("/* ==================== 3.")
            crypto_js = js_code[:extract_end]
            probe = (
                "const window = {};\n"
                + crypto_js
                + "\n(async () => {\n"
                + "  const s = await hmacSha256Hex('demo-master-secret', 'screen:mob-12345678');\n"
                + "  console.log(s);\n"
                + "})();\n"
            )
            probe_file = Path(tmp) / "probe.js"
            probe_file.write_text(probe, encoding="utf-8")
            res = subprocess.run(["node", str(probe_file)], capture_output=True, text=True, check=True)
            self.assertEqual(res.stdout.strip(), compute_screen_secret("demo-master-secret", "mob-12345678"))

    def test_session_idle_reap_monotonic_seq_and_active_snapshots(self) -> None:
        """验证闲置会话子进程回收、单调 seq 零碰撞与运行中任务快照完整返回。"""
        import time

        with tempfile.TemporaryDirectory() as tmp:
            cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": "sec-idle",
                "max_skew_sec": 60,
                "per_client_concurrency": 2,
                "clients": {},
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {"enabled": False},
            }
            mgr = ClientSessionManager(cfg, Path(tmp) / "reports")
            s_idle = mgr.get_or_create("mob_idle")
            s_busy = mgr.get_or_create("mob_busy")

            # 单调递增 seq 与运行中快照
            s_busy.register_cancel("req_live")
            s_busy.start_active_task("req_live", prompt="执行日前优化", engine="deepseek", output_format="html")
            seqs = [s_busy.next_seq("req_live") for _ in range(5)]
            self.assertEqual(seqs, [1, 2, 3, 4, 5])
            s_busy.append_active_log("req_live", "08:00:01 [30%] 正在查询风电预测", 30)
            snaps = s_busy.get_active_snapshots()
            self.assertEqual(len(snaps), 1)
            self.assertEqual(snaps[0]["req_id"], "req_live")
            self.assertEqual(snaps[0]["percent"], 30)
            self.assertEqual(len(snaps[0]["logs"]), 1)

            # 模拟 s_idle 空闲超时、s_busy 仍有活跃任务不被回收
            s_busy.try_acquire()
            s_idle.last_active_ts = time.time() - 7200
            closed_flags: list[str] = []
            s_idle.mcp_bridge.close = lambda: closed_flags.append("idle_closed")  # type: ignore[method-assign]
            reaped = mgr.reap_idle_sessions(idle_sec=1800, max_sessions=16)
            self.assertEqual(reaped, 1)
            self.assertEqual(closed_flags, ["idle_closed"])
            self.assertEqual(mgr.stats()["session_count"], 1)
            s_busy.release()
            s_busy.unregister_cancel("req_live")
            self.assertEqual(s_busy.get_active_snapshots(), [])

    def test_gzip_file_chunks_missing_retransmit_and_history_prune(self) -> None:
        """验证大 HTML 报告 gzip 压缩传输、缺片精准补传与 SQLite WAL 自动配额清理。"""
        import base64
        import gzip
        import hashlib
        from pc_agent import RemoteControlAgent

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            # 1) 验证 TaskHistoryStore 配额自动清理最旧记录与文件
            store = TaskHistoryStore(tmp_path / "hist.db", max_tasks_per_client=20)
            rpt_dir = tmp_path / "reports"
            rpt_dir.mkdir(parents=True, exist_ok=True)
            first_file = rpt_dir / "old_0.html"
            for i in range(23):
                fp = rpt_dir / f"old_{i}.html"
                fp.write_text(f"<html><body>report {i}</body></html>", encoding="utf-8")
                store.save_task(
                    req_id=f"r_{i:02d}",
                    client_id="mob_prune",
                    user_text=f"q {i}",
                    output_format="html",
                    status="ok",
                    reply_text=f"ans {i}",
                    progress_logs=[],
                    file_meta={
                        "file_id": f"fid_{i}",
                        "filename": fp.name,
                        "path": str(fp),
                        "mime": "text/html",
                        "size": fp.stat().st_size,
                        "sha256": hashlib.sha256(fp.read_bytes()).hexdigest(),
                    },
                )
            remaining = store.list_tasks(client_id="mob_prune", limit=50)
            self.assertEqual(len(remaining), 20)
            self.assertFalse(first_file.exists())

            # 2) 验证 >16KB HTML 自动 gzip 压缩及按 chunk_indices 精准补传
            big_html = ("<!doctype html><html><body>" + ("<div>秦岭站微电网调度数据行</div>\n" * 2000) + "</body></html>").encode("utf-8")
            big_path = rpt_dir / "big_dashboard.html"
            big_path.write_bytes(big_html)
            raw_sha = hashlib.sha256(big_html).hexdigest()

            published: list[tuple[str, dict]] = []

            class DummyInfo:
                def wait_for_publish(self, timeout: float = 5.0) -> None:
                    return None

            agent = RemoteControlAgent.__new__(RemoteControlAgent)
            agent.cfg = {"max_file_mb": 5.0}
            agent._publish_json = lambda topic, obj, qos=1, retain=False, **_kw: (published.append((topic, obj)), DummyInfo())[1]  # type: ignore[method-assign]
            agent._emit_progress = lambda *a, **kw: None  # type: ignore[method-assign]

            sess_cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": "sec-gz",
                "max_skew_sec": 60,
                "per_client_concurrency": 2,
                "clients": {},
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {"enabled": False},
            }
            sess = ClientSessionManager(sess_cfg, rpt_dir).get_or_create("mob_gz")
            sess.register_cancel("req_gz")
            file_meta = {
                "file_id": "fid_big",
                "filename": "big_dashboard.html",
                "path": str(big_path),
                "format": "html",
                "mime": "text/html; charset=utf-8",
                "size": len(big_html),
                "sha256": raw_sha,
            }
            agent._send_file_chunks(sess, "req_gz", file_meta, emit_transfer_progress=False)
            self.assertGreaterEqual(len(published), 1)
            self.assertEqual(published[0][1]["encoding"], "gzip")
            self.assertLess(published[0][1]["wire_size"], len(big_html) // 3)
            # 拼装 gzip 字节解压后 SHA-256 必须与原始 HTML 完全一致
            wire_bytes = b"".join(base64.b64decode(item[1]["data_b64"]) for item in published)
            restored = gzip.decompress(wire_bytes)
            self.assertEqual(hashlib.sha256(restored).hexdigest(), raw_sha)

            # 精准补传指定分片（chunk_indices=[0]）
            published.clear()
            agent._send_file_chunks(sess, "req_gz", file_meta, emit_transfer_progress=False, chunk_indices=[0])
            self.assertEqual(len(published), 1)
            self.assertEqual(published[0][1]["chunk_idx"], 0)

    def test_mcp_shared_registry_14_tools_and_circuit_breaker(self) -> None:
        """验证双引擎 14 工具对齐、非法 JSON 入参显式报错、进程内共享 MCP 注册表与离线熔断器。"""
        from mcp_bridge import AntigravitySessionRunner, QinlingMCPBridge

        with tempfile.TemporaryDirectory() as tmp:
            b1 = QinlingMCPBridge(mcp_dir="d:/qinling/mcp", allow_control=False, client_id="c1", artifact_dir=Path(tmp))
            b2 = QinlingMCPBridge(mcp_dir="d:/qinling/mcp", allow_control=True, client_id="c2", artifact_dir=Path(tmp))

            # Antigravity 原生工具应完整暴露 14 个工具，且非法 JSON 返回错误而非静默空字典
            runner = AntigravitySessionRunner(bridge=b1, client_id="c1", artifact_dir=Path(tmp), sessions_dir=Path(tmp) / "s")
            tools = runner._build_native_tools()
            tool_names = {fn.__name__ for fn in tools}
            self.assertEqual(len(tools), 14)
            for req_tool in ("hub_list_resources", "hub_read_resource", "hub_list_prompts", "hub_get_prompt"):
                self.assertIn(req_tool, tool_names)
            hub_call_fn = next(fn for fn in tools if fn.__name__ == "hub_call_tool")
            bad_res = hub_call_fn("scada", "get_point", "{bad json")
            self.assertIn("error", bad_res)

            # 若本机存在 d:\qinling\mcp，则进一步验证共享底层注册表与离线熔断器
            if Path(r"d:\qinling\mcp").exists():
                b1._ensure_loaded()
                b2._ensure_loaded()
                self.assertIs(b1._registry, b2._registry)
                self.assertFalse(b1.invoke_hub_tool("hub_list_services")["allow_control"])
                self.assertTrue(b2.invoke_hub_tool("hub_list_services")["allow_control"])

                # 验证熔断器连续失败 2 次后触发快速失败
                reg = b1._registry
                reg._record_failure("scada", "conn refused", 5.0)
                reg._record_failure("scada", "conn refused", 5.0)
                metrics = reg.get_service_metrics("scada")["scada"]
                self.assertTrue(metrics["circuit_open"])
                with self.assertRaises(Exception) as ctx:
                    reg._check_circuit_open("scada")
                self.assertIn("熔断", str(ctx.exception))
                # 清理测试注入的熔断状态，避免影响同进程后续测试
                reg._record_success("scada", 1.0)

    def test_scale_30_150_runner_reap_256_screens_and_chunk_cache(self) -> None:
        """验证 30 操作 / 150 浏览场景下的短闲置子进程回收、256 屏防重放、热点分片缓存与 QoS 分流。"""
        import hashlib
        import threading
        import time
        from collections import OrderedDict
        from pc_agent import RemoteControlAgent

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": "sec-scale",
                "max_skew_sec": 60,
                "per_client_concurrency": 2,
                "clients": {},
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {"enabled": False},
            }
            mgr = ClientSessionManager(cfg, tmp_path / "reports")

            # 1) 30 个操作端同时在线均不被 max_sessions=64 淘汰；5 分钟无对话仅收子进程、保会话
            sessions = [mgr.get_or_create(f"op_{i:02d}") for i in range(30)]
            self.assertEqual(mgr.stats()["session_count"], 30)
            closed_cnt = {"n": 0}
            for s in sessions[:10]:
                s.last_llm_active_ts = time.time() - 600
                s.mcp_bridge.close = lambda: closed_cnt.__setitem__("n", closed_cnt["n"] + 1)  # type: ignore[method-assign]
            reaped = mgr.reap_idle_sessions(idle_sec=3600, runner_idle_sec=300, max_sessions=64)
            self.assertEqual(reaped, 10)
            self.assertEqual(closed_cnt["n"], 10)
            # 会话仍在（零互踢），但重子进程已释放
            self.assertEqual(mgr.stats()["session_count"], 30)
            self.assertTrue(all(s.runner_released for s in sessions[:10]))

            # 2) 单机挂载 150 块只读大屏，所有防重放表完整保留（上限 256）
            s0 = sessions[0]
            for idx in range(150):
                s0.get_screen_replay_guard(f"scr_{idx:03d}")
            self.assertEqual(len(s0._screen_replay_guards), 150)

            # 3) 热点文件分片缓存（命中后零重复读盘）与进度 QoS 分流
            html_bytes = ("<html><body>" + ("秦岭微电网看板行\n" * 1500) + "</body></html>").encode("utf-8")
            fp = tmp_path / "hot.html"
            fp.write_bytes(html_bytes)
            sha = hashlib.sha256(html_bytes).hexdigest()

            class DummyInfo:
                def wait_for_publish(self, timeout: float = 5.0) -> None:
                    return None

            pub_log: list[tuple[str, dict, int]] = []
            agent = RemoteControlAgent.__new__(RemoteControlAgent)
            agent.cfg = {"max_file_mb": 5.0}
            agent._chunk_cache_lock = threading.Lock()
            agent._chunk_cache = OrderedDict()
            agent._publish_json = lambda topic, obj, qos=1, retain=False: (pub_log.append((topic, obj, qos)), DummyInfo())[1]  # type: ignore[method-assign]

            fmeta = {
                "file_id": "fid_hot",
                "filename": "hot.html",
                "path": str(fp),
                "format": "html",
                "mime": "text/html",
                "size": len(html_bytes),
                "sha256": sha,
            }
            p1 = agent._get_prepared_file_chunks(fmeta)
            fp.unlink()  # 删除磁盘文件后再次获取，应直接命中内存 LRU 缓存
            p2 = agent._get_prepared_file_chunks(fmeta)
            self.assertIs(p1, p2)
            self.assertEqual(p2["encoding"], "gzip")

            # 进度 QoS 分流：思考步骤用 QoS 0，关键生命周期（start/done/queued）保留 QoS 1
            s0.register_cancel("req_qos")
            agent._emit_progress(s0, "req_qos", 0, "start", "开始", 5)
            agent._emit_progress(s0, "req_qos", 1, "thinking", "思考中", 30)
            agent._emit_progress(s0, "req_qos", 2, "queued", "排队中", 6)
            agent._emit_progress(s0, "req_qos", 3, "done", "完成", 100)
            qos_map = {item[1]["stage"]: item[2] for item in pub_log}
            self.assertEqual(qos_map["start"], 1)
            self.assertEqual(qos_map["thinking"], 0)
            self.assertEqual(qos_map["queued"], 1)
            self.assertEqual(qos_map["done"], 1)

    def test_history_summary_only_and_get_item_readonly_isolation(self) -> None:
        """验证 history_list 列表瘦身模式与 history_get_item 按客户端隔离的完整正文拉取。"""
        from pc_agent import SCREEN_ALLOWED_ACTIONS

        self.assertIn("history_get_item", SCREEN_ALLOWED_ACTIONS)
        with tempfile.TemporaryDirectory() as tmp:
            store = TaskHistoryStore(Path(tmp) / "hist.db")
            long_reply = "详细调度分析结论。" * 120  # > 1000 字
            store.save_task(
                req_id="req_long_1",
                client_id="mob_a",
                user_text="日前对比分析",
                output_format="none",
                status="ok",
                reply_text=long_reply,
                progress_logs=["08:00:01 [20%] step1", "08:00:05 [80%] step2"],
                file_meta=None,
            )

            # 列表瘦身模式：裁剪正文至 400 字、标明 reply_truncated=True 且清空冗余 progress_logs
            slim = store.list_tasks(client_id="mob_a", limit=10, summary_only=True)
            self.assertEqual(len(slim), 1)
            self.assertTrue(slim[0]["reply_truncated"])
            self.assertEqual(len(slim[0]["reply_text"]), 400)
            self.assertEqual(slim[0]["progress_logs"], [])

            # 按需单条详情：完整返回正文与步骤，且严格按 client_id 隔离
            detail_ok = store.get_task_detail("req_long_1", client_id="mob_a")
            self.assertIsNotNone(detail_ok)
            self.assertFalse(detail_ok["reply_truncated"])
            self.assertEqual(detail_ok["reply_text"], long_reply)
            self.assertEqual(len(detail_ok["progress_logs"]), 2)
            self.assertIsNone(store.get_task_detail("req_long_1", client_id="mob_other"))

    def test_binary_gzip_mqtt_json_frame_and_4kb_threshold(self) -> None:
        """验证 >=2KB 下行 JSON 自动采用 MQTT 原生二进制 gzip 帧（零 Base64 膨胀）及 4KB HTML 压缩阈值。"""
        import gzip
        import hashlib
        import json
        import threading
        from collections import OrderedDict
        from pc_agent import RemoteControlAgent

        published: list[tuple[str, bytes, int, bool]] = []

        class DummyClient:
            def publish(self, topic: str, payload: bytes, qos: int = 1, retain: bool = False):
                published.append((topic, payload, qos, retain))
                return None

        agent = RemoteControlAgent.__new__(RemoteControlAgent)
        agent.client = DummyClient()
        agent.cfg = {"max_file_mb": 5.0}
        agent._chunk_cache_lock = threading.Lock()
        agent._chunk_cache = OrderedDict()

        # 1) 大 JSON（>2KB）非保留消息 -> 原生二进制 gzip 帧（魔数 0x1f 0x8b）
        big_resp = {"req_id": "r1", "code": 0, "data": {"reply": "秦岭站新能源调度优化深度分析报告表格数据。" * 200}}
        raw_len = len(json.dumps(big_resp, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        agent._publish_json("ctrl/pc01/resp/m1", big_resp, qos=1, retain=False)
        wire = published[-1][1]
        self.assertIsInstance(wire, (bytes, bytearray))
        self.assertEqual(wire[:2], b"\x1f\x8b")
        self.assertLess(len(wire), raw_len // 3)
        self.assertEqual(json.loads(gzip.decompress(wire).decode("utf-8")), big_resp)

        # 2) retain=True 保留状态或小 JSON -> 保持明文 UTF-8 JSON
        agent._publish_json("ctrl/pc01/status", big_resp, qos=1, retain=True)
        self.assertNotEqual(published[-1][1][:2], b"\x1f\x8b")
        agent._publish_json("ctrl/pc01/resp/m1", {"ok": True}, qos=1, retain=False)
        self.assertNotEqual(published[-1][1][:2], b"\x1f\x8b")

        # 3) 中小型 HTML（约 6KB，>=4KB 新阈值）触发文件 gzip 压缩
        with tempfile.TemporaryDirectory() as tmp:
            med_html = ("<html><body>" + ("<div>秦岭站微电网测点汇总行</div>\n" * 160) + "</body></html>").encode("utf-8")
            self.assertGreater(len(med_html), 4096)
            self.assertLess(len(med_html), 16384)
            fp = Path(tmp) / "med.html"
            fp.write_bytes(med_html)
            prep = agent._get_prepared_file_chunks(
                {
                    "file_id": "fid_med",
                    "filename": "med.html",
                    "path": str(fp),
                    "format": "html",
                    "mime": "text/html",
                    "size": len(med_html),
                    "sha256": hashlib.sha256(med_html).hexdigest(),
                }
            )
            self.assertEqual(prep["encoding"], "gzip")
            self.assertLess(prep["wire_size"], len(med_html) // 3)

    def test_fast_health_shortcut_and_warm_pool_retention(self) -> None:
        """验证纯探活短句极速直通（免进 LLM）及热池会话 30 分钟保活免反复冷启。"""
        import time
        from mcp_bridge import QinlingMCPBridge

        with tempfile.TemporaryDirectory() as tmp:
            # 1) 纯探活短句直接走 _cmd_health，绝不触发 LLM 编排
            bridge = QinlingMCPBridge(mcp_dir="d:/qinling/mcp", llm_cfg={"enabled": True, "engine": "deepseek"})
            called = {"health": 0, "llm": 0}
            bridge.invoke_hub_tool = lambda name, args=None: (  # type: ignore[method-assign]
                called.__setitem__("health", called["health"] + 1),
                {"mcp_services": [{"service": "scada", "online": True, "latency_ms": 12.0, "tool_count": 29}], "fes_services": {}},
            )[1]
            bridge._run_deepseek_agent = lambda *a, **kw: called.__setitem__("llm", called["llm"] + 1)  # type: ignore[method-assign]
            reply, rep, _steps = bridge.handle_chat("你现在可用吗？")
            self.assertEqual(called["health"], 1)
            self.assertEqual(called["llm"], 0)
            self.assertIn("1 / 1", reply)
            self.assertIn("巡检", rep.title)

            # 2) 热池保活：仅 1 个活跃主会话空闲 10 分钟仍在热池内不被杀，空闲超 30 分钟才回收
            cfg = {
                "device_id": "pc01",
                "topic_prefix": "ctrl",
                "app_secret": "sec-warm",
                "max_skew_sec": 60,
                "per_client_concurrency": 2,
                "clients": {},
                "mcp": {"mcp_dir": "d:/qinling/mcp", "config_path": "", "allow_control": False},
                "llm": {"enabled": False},
            }
            mgr = ClientSessionManager(cfg, Path(tmp) / "reports")
            s_main = mgr.get_or_create("mob_main")
            closed = {"n": 0}
            s_main.mcp_bridge.close = lambda: closed.__setitem__("n", closed["n"] + 1)  # type: ignore[method-assign]
            s_main.last_llm_active_ts = time.time() - 600  # 10 分钟前
            mgr.reap_idle_sessions(idle_sec=3600, runner_idle_sec=300, warm_runners=6, warm_runner_idle_sec=1800)
            self.assertEqual(closed["n"], 0)
            self.assertFalse(s_main.runner_released)

            s_main.last_llm_active_ts = time.time() - 2000  # 超过 30 分钟
            mgr.reap_idle_sessions(idle_sec=3600, runner_idle_sec=300, warm_runners=6, warm_runner_idle_sec=1800)
            self.assertEqual(closed["n"], 1)
            self.assertTrue(s_main.runner_released)


if __name__ == "__main__":
    unittest.main(verbosity=2)
