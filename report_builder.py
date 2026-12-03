#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
三格式报告生成器（HTML / PDF / Word）与电脑端 SQLite 任务历史留痕模块。

特性：
1. HTML：零依赖生成移动端与打印双友好结构化报告。
2. PDF：自动调用本机 Edge / Chrome 无头打印，将 HTML 高保真导出为中文 PDF。
3. Word (.docx)：基于 python-docx 生成标准排版文档（含标题、指标表、数据表、过程日志）。
4. TaskHistoryStore：本地 SQLite 持久化历史任务与附件索引，支持手机端跨设备拉取与重下报告。
"""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import html as html_lib
import json
import shutil
import sqlite3
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple


MIME_MAP = {
    "html": "text/html; charset=utf-8",
    "pdf": "application/pdf",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
}


@dataclass
class ReportSection:
    """报告单个分节结构。"""

    heading: str
    paragraphs: List[str] = field(default_factory=list)
    table_headers: List[str] = field(default_factory=list)
    table_rows: List[List[str]] = field(default_factory=list)
    code_block: str = ""


@dataclass
class ReportContent:
    """统一的报告中间数据模型，支持一键渲染为 HTML / PDF / DOCX（支持直出交互式 raw_html）。"""

    title: str
    summary: str
    subtitle: str = ""
    metrics: List[Tuple[str, str]] = field(default_factory=list)
    sections: List[ReportSection] = field(default_factory=list)
    steps: List[str] = field(default_factory=list)
    raw_html: str = ""
    created_at: str = field(default_factory=lambda: datetime.now().strftime("%Y-%m-%d %H:%M:%S"))


def _esc(val: Any) -> str:
    return html_lib.escape(str(val if val is not None else ""))


def render_html(report: ReportContent) -> str:
    """将 ReportContent 渲染为移动端高可读且打印友好的自包含 HTML 字符串。"""
    metrics_html = ""
    if report.metrics:
        items = "".join(
            f'<div class="metric"><span class="m-label">{_esc(k)}</span>'
            f'<span class="m-val">{_esc(v)}</span></div>'
            for k, v in report.metrics
        )
        metrics_html = f'<div class="metric-strip">{items}</div>'

    sections_parts: List[str] = []
    for sec in report.sections:
        part = [f'<section class="sec"><h2>{_esc(sec.heading)}</h2>']
        for p in sec.paragraphs:
            if p.strip():
                part.append(f"<p>{_esc(p).replace(chr(10), '<br/>')}</p>")
        if sec.table_headers:
            ths = "".join(f"<th>{_esc(h)}</th>" for h in sec.table_headers)
            rows_html = []
            for row in sec.table_rows:
                tds = "".join(f"<td>{_esc(c)}</td>" for c in row)
                rows_html.append(f"<tr>{tds}</tr>")
            body_html = "".join(rows_html) if rows_html else f'<tr><td colspan="{len(sec.table_headers)}" class="empty">—</td></tr>'
            part.append(
                f'<div class="tbl-wrap"><table><thead><tr>{ths}</tr></thead><tbody>{body_html}</tbody></table></div>'
            )
        if sec.code_block.strip():
            part.append(f'<pre class="code-box">{_esc(sec.code_block)}</pre>')
        part.append("</section>")
        sections_parts.append("\n".join(part))

    steps_html = ""
    if report.steps:
        lis = "".join(f"<li>{_esc(s)}</li>" for s in report.steps)
        steps_html = f'<section class="sec"><h2>执行过程日志</h2><ol class="steps">{lis}</ol></section>'

    summary_html = _esc(report.summary).replace("\n", "<br/>")
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{_esc(report.title)}</title>
  <style>
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: "Inter", "PingFang SC", "Microsoft YaHei", "Segoe UI", Arial, sans-serif;
      font-size: 14px;
      line-height: 1.6;
      color: #0F172A;
      background: #F8FAFC;
      padding: 16px;
    }}
    .page {{
      max-width: 920px;
      margin: 0 auto;
      background: #FFFFFF;
      border: 1px solid #E2E8F0;
      border-radius: 10px;
      padding: 20px 22px;
      box-shadow: 0 2px 10px rgba(15, 23, 42, 0.04);
    }}
    header {{
      border-bottom: 1px solid #E2E8F0;
      padding-bottom: 12px;
      margin-bottom: 14px;
    }}
    h1 {{
      font-size: 20px;
      font-weight: 700;
      color: #0F172A;
      margin-bottom: 4px;
    }}
    .meta {{
      font-size: 12px;
      color: #64748B;
      font-family: "JetBrains Mono", Consolas, monospace;
    }}
    .summary-box {{
      background: #F1F5F9;
      border-left: 3px solid #2563EB;
      padding: 10px 12px;
      border-radius: 4px;
      margin-bottom: 14px;
      white-space: normal;
      word-break: break-word;
    }}
    .metric-strip {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-bottom: 16px;
    }}
    .metric {{
      background: #F8FAFC;
      border: 1px solid #E2E8F0;
      border-radius: 6px;
      padding: 6px 10px;
      display: inline-flex;
      align-items: center;
      gap: 8px;
    }}
    .m-label {{ font-size: 12px; color: #64748B; }}
    .m-val {{ font-size: 13px; font-weight: 700; font-family: "JetBrains Mono", Consolas, monospace; color: #0F172A; }}
    .sec {{ margin-bottom: 16px; }}
    h2 {{
      font-size: 15px;
      font-weight: 600;
      color: #1E293B;
      margin-bottom: 8px;
      padding-bottom: 4px;
      border-bottom: 1px solid #F1F5F9;
    }}
    p {{ margin-bottom: 8px; color: #1E293B; word-break: break-word; }}
    .tbl-wrap {{ overflow-x: auto; margin-bottom: 8px; }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 12.5px;
    }}
    th, td {{
      border: 1px solid #E2E8F0;
      padding: 6px 8px;
      text-align: left;
      vertical-align: middle;
      word-break: break-word;
    }}
    th {{
      background: #F1F5F9;
      color: #334155;
      font-weight: 600;
      white-space: nowrap;
    }}
    tr:nth-child(even) td {{ background: #FAFBFD; }}
    td.empty {{ text-align: center; color: #94A3B8; }}
    .code-box {{
      background: #0F172A;
      color: #E2E8F0;
      padding: 10px 12px;
      border-radius: 6px;
      font-family: "JetBrains Mono", Consolas, monospace;
      font-size: 12px;
      overflow-x: auto;
      white-space: pre-wrap;
      word-break: break-all;
    }}
    .steps {{
      padding-left: 20px;
      font-size: 12.5px;
      color: #475569;
      font-family: "JetBrains Mono", Consolas, monospace;
    }}
    .steps li {{ margin-bottom: 3px; }}
    @media print {{
      body {{ background: #FFFFFF; padding: 0; }}
      .page {{ border: none; box-shadow: none; padding: 0; max-width: none; }}
      .code-box {{ background: #F1F5F9; color: #0F172A; border: 1px solid #CBD5E1; }}
    }}
  </style>
</head>
<body>
  <div class="page">
    <header>
      <h1>{_esc(report.title)}</h1>
      <div class="meta">{_esc(report.created_at)}{(' · ' + _esc(report.subtitle)) if report.subtitle else ''}</div>
    </header>
    <div class="summary-box">{summary_html}</div>
    {metrics_html}
    {''.join(sections_parts)}
    {steps_html}
  </div>
</body>
</html>
"""


def find_headless_browser() -> Optional[Path]:
    """定位本机可用的 Edge 或 Chrome 可执行文件，用于高保真 HTML -> PDF 导出。"""
    candidates = [
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        shutil.which("msedge"),
        shutil.which("chrome"),
        shutil.which("chromium"),
    ]
    for item in candidates:
        if item:
            p = Path(item)
            if p.exists():
                return p
    return None


def _export_pdf_via_browser(html_path: Path, pdf_path: Path, timeout_sec: int = 30) -> Path:
    browser = find_headless_browser()
    if browser is None:
        raise RuntimeError("未找到本机 Edge/Chrome 浏览器，无法生成 PDF")

    # 兼容新旧版 Chromium 无头打印参数
    cmd = [
        str(browser),
        "--headless",
        "--disable-gpu",
        "--no-sandbox",
        "--print-to-pdf-no-header",
        f"--print-to-pdf={str(pdf_path.resolve())}",
        html_path.resolve().as_uri(),
    ]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout_sec,
        check=False,
    )
    if not pdf_path.exists() or pdf_path.stat().st_size == 0:
        raise RuntimeError(f"PDF 导出失败 (rc={proc.returncode}): {proc.stderr.strip()[:200]}")
    return pdf_path


def _export_docx(report: ReportContent, docx_path: Path) -> Path:
    try:
        from docx import Document
        from docx.oxml.ns import qn
        from docx.shared import Pt
    except ImportError as exc:
        raise RuntimeError("未安装 python-docx，请执行: pip install python-docx") from exc

    doc = Document()
    normal_style = doc.styles["Normal"]
    normal_style.font.name = "Microsoft YaHei"
    normal_style.font.size = Pt(10.5)
    normal_style._element.rPr.rFonts.set(qn("w:eastAsia"), "Microsoft YaHei")

    doc.add_heading(report.title, level=1)
    meta_line = report.created_at + (f"  |  {report.subtitle}" if report.subtitle else "")
    doc.add_paragraph(meta_line)

    if report.summary:
        p = doc.add_paragraph()
        run = p.add_run(report.summary)
        run.bold = False

    if report.metrics:
        tbl = doc.add_table(rows=1, cols=2)
        tbl.style = "Table Grid"
        hdr = tbl.rows[0].cells
        hdr[0].text = "指标项"
        hdr[1].text = "数值"
        for k, v in report.metrics:
            row = tbl.add_row().cells
            row[0].text = str(k)
            row[1].text = str(v)

    for sec in report.sections:
        doc.add_heading(sec.heading, level=2)
        for text in sec.paragraphs:
            if text.strip():
                doc.add_paragraph(text)
        if sec.table_headers:
            tbl = doc.add_table(rows=1, cols=len(sec.table_headers))
            tbl.style = "Table Grid"
            for idx, h in enumerate(sec.table_headers):
                cell = tbl.rows[0].cells[idx]
                cell.text = str(h)
                if cell.paragraphs and cell.paragraphs[0].runs:
                    cell.paragraphs[0].runs[0].bold = True
            for rdata in sec.table_rows:
                rcells = tbl.add_row().cells
                for idx in range(len(sec.table_headers)):
                    rcells[idx].text = str(rdata[idx]) if idx < len(rdata) else ""
        if sec.code_block.strip():
            code_p = doc.add_paragraph()
            run = code_p.add_run(sec.code_block[:12000])
            run.font.name = "Consolas"
            run.font.size = Pt(9)

    if report.steps:
        doc.add_heading("执行过程日志", level=2)
        for step in report.steps:
            doc.add_paragraph(step, style="List Bullet")

    doc.save(str(docx_path))
    return docx_path


def export_report(
    report: ReportContent,
    fmt: str,
    out_dir: Path,
    base_name: str,
) -> Dict[str, Any]:
    """
    导出指定格式报告（html / pdf / docx），返回文件元数据字典。
    """
    fmt_clean = (fmt or "html").strip().lower()
    if fmt_clean == "word":
        fmt_clean = "docx"
    if fmt_clean not in {"html", "pdf", "docx"}:
        raise ValueError(f"不支持的报告格式: {fmt}")

    out_dir.mkdir(parents=True, exist_ok=True)
    safe_base = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in base_name)[:48] or "report"

    html_content = report.raw_html if (report.raw_html and report.raw_html.strip()) else render_html(report)
    html_path = out_dir / f"{safe_base}.html"

    if fmt_clean == "html":
        html_path.write_text(html_content, encoding="utf-8")
        target = html_path
    elif fmt_clean == "pdf":
        tmp_html = out_dir / f"{safe_base}_src.html"
        tmp_html.write_text(html_content, encoding="utf-8")
        target = out_dir / f"{safe_base}.pdf"
        try:
            _export_pdf_via_browser(tmp_html, target)
        finally:
            try:
                tmp_html.unlink(missing_ok=True)
            except Exception:
                pass
    else:
        target = out_dir / f"{safe_base}.docx"
        _export_docx(report, target)

    raw_bytes = target.read_bytes()
    sha256_hex = hashlib.sha256(raw_bytes).hexdigest()
    return {
        "file_id": f"{safe_base}_{sha256_hex[:8]}",
        "filename": target.name,
        "path": str(target.resolve()),
        "format": fmt_clean,
        "mime": MIME_MAP[fmt_clean],
        "size": len(raw_bytes),
        "sha256": sha256_hex,
    }


class TaskHistoryStore:
    """电脑端 SQLite 任务对话与报告附件历史库。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    req_id TEXT PRIMARY KEY,
                    client_id TEXT NOT NULL DEFAULT 'default',
                    created_ts INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    user_text TEXT NOT NULL,
                    output_format TEXT NOT NULL,
                    status TEXT NOT NULL,
                    reply_text TEXT NOT NULL,
                    progress_json TEXT NOT NULL,
                    file_id TEXT,
                    filename TEXT,
                    file_path TEXT,
                    mime TEXT,
                    file_size INTEGER,
                    sha256 TEXT
                )
                """
            )
            cols = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)").fetchall()}
            if "client_id" not in cols:
                conn.execute("ALTER TABLE tasks ADD COLUMN client_id TEXT NOT NULL DEFAULT 'default'")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_ts ON tasks(created_ts DESC)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_client_ts ON tasks(client_id, created_ts DESC)")

    def save_task(
        self,
        *,
        req_id: str,
        client_id: str = "default",
        user_text: str,
        output_format: str,
        status: str,
        reply_text: str,
        progress_logs: List[str],
        file_meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        now_ts = int(time.time())
        now_str = datetime.fromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M:%S")
        fm = file_meta or {}
        cid = (client_id or "default").strip() or "default"
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO tasks (
                    req_id, client_id, created_ts, created_at, user_text, output_format, status,
                    reply_text, progress_json, file_id, filename, file_path, mime, file_size, sha256
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    req_id,
                    cid,
                    now_ts,
                    now_str,
                    user_text,
                    output_format,
                    status,
                    reply_text,
                    json.dumps(progress_logs, ensure_ascii=False),
                    fm.get("file_id"),
                    fm.get("filename"),
                    fm.get("path"),
                    fm.get("mime"),
                    fm.get("size"),
                    fm.get("sha256"),
                ),
            )

    def list_tasks(
        self,
        keyword: str = "",
        limit: int = 30,
        client_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 2048))
        kw = (keyword or "").strip()
        conds: List[str] = []
        args: List[Any] = []
        if client_id is not None:
            conds.append("client_id = ?")
            args.append(client_id)
        if kw:
            like = f"%{kw}%"
            conds.append("(user_text LIKE ? OR reply_text LIKE ? OR filename LIKE ?)")
            args.extend([like, like, like])
        where_sql = ("WHERE " + " AND ".join(conds)) if conds else ""
        args.append(safe_limit)

        with self._lock, self._connect() as conn:
            rows = conn.execute(
                f"""
                SELECT req_id, client_id, created_ts, created_at, user_text, output_format, status,
                       reply_text, progress_json, file_id, filename, mime, file_size, sha256
                FROM tasks
                {where_sql}
                ORDER BY created_ts DESC, rowid DESC
                LIMIT ?
                """,
                tuple(args),
            ).fetchall()

        result: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                item["progress_logs"] = json.loads(item.pop("progress_json", "[]"))
            except Exception:
                item["progress_logs"] = []
            result.append(item)
        return result

    def get_file_record(
        self,
        file_id: str,
        client_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            if client_id is not None:
                row = conn.execute(
                    """
                    SELECT file_id, client_id, filename, file_path, mime, file_size, sha256
                    FROM tasks
                    WHERE file_id = ? AND client_id = ?
                    LIMIT 1
                    """,
                    (file_id, client_id),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT file_id, client_id, filename, file_path, mime, file_size, sha256
                    FROM tasks
                    WHERE file_id = ?
                    LIMIT 1
                    """,
                    (file_id,),
                ).fetchone()
        return dict(row) if row else None
