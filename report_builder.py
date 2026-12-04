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
import re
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


def _render_inline_md(escaped_line: str) -> str:
    """将已转义的单行文本中的行内 Markdown 转为安全 HTML。"""
    codes: List[str] = []

    def _stash_code(m: re.Match[str]) -> str:
        codes.append(f"<code>{m.group(1)}</code>")
        return f"\x00C{len(codes) - 1}\x00"

    s = re.sub(r"`([^`\n]+)`", _stash_code, escaped_line)
    s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
    s = re.sub(r"__([^_]+)__", r"<strong>\1</strong>", s)
    return re.sub(r"\x00C(\d+)\x00", lambda m: codes[int(m.group(1))], s)


def _render_markdown_html(raw_text: str) -> str:
    """零依赖安全 Markdown → HTML 渲染器（支持标题、列表、表格、引用告警、代码块、分隔线）。"""
    src = (raw_text or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not src:
        return ""

    blocks: List[str] = []

    def _stash_block(m: re.Match[str]) -> str:
        body = m.group(2).rstrip("\n")
        blocks.append(f'<pre class="code-box"><code>{_esc(body)}</code></pre>')
        return f"\n\x00B{len(blocks) - 1}\x00\n"

    src = re.sub(r"```([a-zA-Z0-9_-]*)\n([\s\S]*?)```", _stash_block, src)
    lines = src.split("\n")
    out: List[str] = []
    i = 0

    sep_re = re.compile(r"^\s*\|?(\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?\s*$")

    def _split_row(line: str) -> List[str]:
        core = line.strip().strip("|")
        return [_render_inline_md(_esc(c.strip())) for c in core.split("|")]

    while i < len(lines):
        line = lines[i]
        trimmed = line.strip()
        if not trimmed:
            i += 1
            continue

        bm = re.match(r"^\x00B(\d+)\x00$", trimmed)
        if bm:
            out.append(blocks[int(bm.group(1))])
            i += 1
            continue

        if re.match(r"^([-*_]){3,}$", trimmed):
            out.append("<hr />")
            i += 1
            continue

        hm = re.match(r"^(#{1,4})\s+(.+)$", trimmed)
        if hm:
            lvl = min(4, len(hm.group(1)) + 1)
            out.append(f"<h{lvl}>{_render_inline_md(_esc(hm.group(2)))}</h{lvl}>")
            i += 1
            continue

        if trimmed.startswith(">"):
            q_lines: List[str] = []
            while i < len(lines) and lines[i].strip().startswith(">"):
                q_lines.append(_render_inline_md(_esc(re.sub(r"^>\s?", "", lines[i].strip()))))
                i += 1
            q_html = "<br/>".join(q_lines)
            cls = "callout callout-warn" if any(k in q_html for k in ("告警", "异常", "滞后", "离线", "fault", "警告", "注意")) else "callout"
            out.append(f'<div class="{cls}">{q_html}</div>')
            continue

        if "|" in trimmed and i + 1 < len(lines) and sep_re.match(lines[i + 1]):
            headers = _split_row(lines[i])
            i += 2
            rows: List[List[str]] = []
            while i < len(lines) and lines[i].strip() and "|" in lines[i]:
                rows.append(_split_row(lines[i]))
                i += 1
            ths = "".join(f"<th>{h}</th>" for h in headers)
            trs = "".join(
                "<tr>" + "".join(f"<td>{r[idx] if idx < len(r) else ''}</td>" for idx in range(len(headers))) + "</tr>"
                for r in rows
            )
            out.append(f'<div class="tbl-wrap"><table><thead><tr>{ths}</tr></thead><tbody>{trs}</tbody></table></div>')
            continue

        if re.match(r"^\s*[-*•]\s+", line):
            items: List[str] = []
            while i < len(lines) and re.match(r"^\s*[-*•]\s+", lines[i]):
                item_txt = re.sub(r"^\s*[-*•]\s+", "", lines[i])
                items.append(f"<li>{_render_inline_md(_esc(item_txt))}</li>")
                i += 1
            out.append(f"<ul>{''.join(items)}</ul>")
            continue

        if re.match(r"^\s*\d+[.)]\s+", line):
            items = []
            while i < len(lines) and re.match(r"^\s*\d+[.)]\s+", lines[i]):
                item_txt = re.sub(r"^\s*\d+[.)]\s+", "", lines[i])
                items.append(f"<li>{_render_inline_md(_esc(item_txt))}</li>")
                i += 1
            out.append(f"<ol>{''.join(items)}</ol>")
            continue

        p_lines: List[str] = []
        while (
            i < len(lines)
            and lines[i].strip()
            and not re.match(r"^\x00B\d+\x00$", lines[i].strip())
            and not re.match(r"^(#{1,4})\s+", lines[i].strip())
            and not re.match(r"^([-*_]){3,}$", lines[i].strip())
            and not lines[i].strip().startswith(">")
            and not re.match(r"^\s*[-*•]\s+", lines[i])
            and not re.match(r"^\s*\d+[.)]\s+", lines[i])
            and not ("|" in lines[i] and i + 1 < len(lines) and sep_re.match(lines[i + 1]))
        ):
            p_lines.append(_render_inline_md(_esc(lines[i])))
            i += 1
        out.append(f"<p>{'<br/>'.join(p_lines)}</p>")

    return "\n".join(out)


_METRIC_PAIR_RE = re.compile(
    r"([A-Za-z0-9\u4e00-\u9fa5/_·\-]{2,18})(?:[（(][^）)\n]{1,24}[）)])?\s*[：:]\s*"
    r"(-?\d+(?:\.\d+)?)\s*(万\s*kWh|kWh|MWh|kW|MW|W/m²|W/m2|m/s|°C|℃|%|hPa|MPa|Hz|V|A|台|条|天)"
)


def _clean_md_plain(text: str) -> str:
    s = re.sub(r"`([^`]+)`", r"\1", text or "")
    s = re.sub(r"\*\*([^*]+)\*\*", r"\1", s)
    s = re.sub(r"__([^_]+)__", r"\1", s)
    return s


def _extract_business_visuals(text: str) -> Tuple[List[Tuple[str, str]], List[Tuple[str, List[Tuple[str, float]]]]]:
    """
    自动从业务分析文本中提取核心带单位指标，生成顶部 KPI 条与同量纲可视化图表分组。
    返回 (kpi_metrics, chart_groups)，其中 chart_groups = [(unit, [(label, value), ...]), ...]。
    """
    plain = _clean_md_plain(text)
    seen_labels: set[str] = set()
    extracted: List[Tuple[str, float, str]] = []

    for raw_line in plain.splitlines():
        line = re.sub(r"^\s*[-*•>#\d.)]+\s*", "", raw_line).strip()
        if not line or line.startswith("|"):
            continue
        # 按中英文分隔符拆分同一行里的多个指标（如 "光伏：50.28 kW｜风电：46.20 kW"）
        segments = re.split(r"[｜|；;，,（(]", line)
        for seg in segments:
            for m in _METRIC_PAIR_RE.finditer(seg):
                label = m.group(1).strip(" -*•:：")
                if not label or len(label) > 16 or label in seen_labels:
                    continue
                if any(bad in label for bad in ("数据时间", "预测批次", "时间窗", "健康度", "有效", "告警", "离线")):
                    continue
                try:
                    val = float(m.group(2))
                except ValueError:
                    continue
                unit = m.group(3).replace(" ", "").replace("℃", "°C").replace("W/m2", "W/m²")
                seen_labels.add(label)
                extracted.append((label, val, unit))

    kpis: List[Tuple[str, str]] = []
    for label, val, unit in extracted[:8]:
        val_str = f"{val:g}" if abs(val - round(val)) < 1e-6 else f"{val:.2f}".rstrip("0").rstrip(".")
        kpis.append((label, f"{val_str} {unit}"))

    by_unit: Dict[str, List[Tuple[str, float]]] = {}
    for label, val, unit in extracted:
        if unit in {"台", "条", "天"}:
            continue
        by_unit.setdefault(unit, []).append((label, val))

    chart_groups: List[Tuple[str, List[Tuple[str, float]]]] = []
    # 优先展示功率、电量、占比、气象等至少有 2 个对比项的图表分组
    for unit, items in by_unit.items():
        if len(items) >= 2:
            chart_groups.append((unit, items[:10]))

    return kpis, chart_groups[:3]


def _render_svg_bar_chart(unit: str, items: List[Tuple[str, float]]) -> str:
    """生成高颜值、零外链、打印友好的内联 SVG 横向对比柱状图。"""
    palette = ["#38BDF8", "#34D399", "#FBBF24", "#818CF8", "#FB7185", "#2DD4BF", "#60A5FA", "#A78BFA"]
    max_abs = max((abs(v) for _, v in items), default=1.0) or 1.0
    row_h = 32
    top_pad = 10
    bottom_pad = 8
    label_w = 132
    val_w = 96
    bar_max_w = 300
    svg_w = label_w + bar_max_w + val_w + 16
    svg_h = top_pad + len(items) * row_h + bottom_pad

    rows_svg: List[str] = []
    for idx, (label, val) in enumerate(items):
        y = top_pad + idx * row_h
        bar_w = max(4.0, (abs(val) / max_abs) * bar_max_w)
        color = palette[idx % len(palette)]
        val_str = f"{val:g}" if abs(val - round(val)) < 1e-6 else f"{val:.2f}".rstrip("0").rstrip(".")
        short_label = label if len(label) <= 11 else (label[:10] + "…")
        rows_svg.append(
            f'<g transform="translate(0,{y})">'
            f'<text x="{label_w - 10}" y="19" text-anchor="end" class="svg-lbl">{_esc(short_label)}</text>'
            f'<rect x="{label_w}" y="6" width="{bar_max_w}" height="16" rx="4" class="svg-track" />'
            f'<rect x="{label_w}" y="6" width="{bar_w:.1f}" height="16" rx="4" fill="{color}" />'
            f'<text x="{label_w + bar_max_w + 10}" y="19" text-anchor="start" class="svg-val">{_esc(val_str)} {_esc(unit)}</text>'
            f"</g>"
        )

    unit_title_map = {
        "kW": "功率对比",
        "MW": "功率对比",
        "kWh": "电量对比",
        "万kWh": "累计电量对比",
        "%": "比例指标",
        "°C": "温度指标",
        "m/s": "风速指标",
        "W/m²": "太阳辐照度",
    }
    chart_title = f"{unit_title_map.get(unit, '数值对比')} ({unit})"
    return (
        f'<div class="chart-card">'
        f'<div class="chart-title">{_esc(chart_title)}</div>'
        f'<svg viewBox="0 0 {svg_w} {svg_h}" class="bar-svg" role="img" aria-label="{_esc(chart_title)}">'
        f'{"".join(rows_svg)}'
        f"</svg></div>"
    )


def render_html(report: ReportContent) -> str:
    """将 ReportContent 渲染为铺满视口、图文并茂、无过程噪音的现代可视化结果文档。"""
    # 收集全部正文用于自动提炼业务指标与 SVG 可视化图表
    body_corpus_parts: List[str] = []
    for sec in report.sections:
        body_corpus_parts.extend(p for p in sec.paragraphs if p.strip())
    if not body_corpus_parts and report.summary.strip():
        body_corpus_parts.append(report.summary.strip())
    corpus = "\n\n".join(body_corpus_parts)

    auto_kpis, chart_groups = _extract_business_visuals(corpus)
    final_metrics = list(report.metrics) if report.metrics else auto_kpis

    metrics_html = ""
    if final_metrics:
        items = "".join(
            f'<div class="kpi-item"><span class="kpi-label">{_esc(k)}</span>'
            f'<span class="kpi-val">{_esc(v)}</span></div>'
            for k, v in final_metrics
        )
        metrics_html = f'<div class="kpi-strip">{items}</div>'

    charts_html = ""
    if chart_groups:
        cards = "".join(_render_svg_bar_chart(unit, grp) for unit, grp in chart_groups)
        charts_html = f'<aside class="charts-col">{cards}</aside>'

    sections_parts: List[str] = []
    for sec in report.sections:
        part: List[str] = ['<section class="doc-card">']
        if sec.heading and sec.heading.strip() not in {"分析结论", "结论"}:
            part.append(f'<h2 class="card-title">{_esc(sec.heading)}</h2>')
        for p in sec.paragraphs:
            if p.strip():
                part.append(f'<div class="md-body">{_render_markdown_html(p)}</div>')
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
            part.append(f'<pre class="code-box"><code>{_esc(sec.code_block)}</code></pre>')
        part.append("</section>")
        sections_parts.append("\n".join(part))

    if not sections_parts and report.summary.strip():
        sections_parts.append(f'<section class="doc-card"><div class="md-body">{_render_markdown_html(report.summary)}</div></section>')

    layout_cls = "doc-grid has-charts" if charts_html else "doc-grid"
    subtitle_part = f" · {_esc(report.subtitle)}" if report.subtitle else ""

    return f"""<!DOCTYPE html>
<html lang="zh-CN" data-theme="precision-dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{_esc(report.title)}</title>
  <style>
    :root {{
      color-scheme: dark;
      --bg-canvas: #0B0F19;
      --bg-surface: #111827;
      --bg-subtle: #1E293B;
      --table-stripe: #141D2E;
      --text-primary: #F8FAFC;
      --text-secondary: #94A3B8;
      --accent: #38BDF8;
      --accent-soft: rgba(56, 189, 248, 0.12);
      --warn: #FBBF24;
      --warn-soft: rgba(251, 191, 36, 0.12);
      --md-code-bg: #0B1220;
      --md-code-fg: #7DD3FC;
      --md-pre-fg: #E2E8F0;
      --scrollbar-thumb: #334155;
      --border: 1px solid rgba(255, 255, 255, 0.09);
      --font-sans: "Inter", "PingFang SC", "Microsoft YaHei", "Segoe UI", Arial, sans-serif;
      --font-mono: "JetBrains Mono", "Fira Code", Consolas, ui-monospace, monospace;
    }}
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    html, body {{
      width: 100%;
      min-height: 100%;
      background: var(--bg-canvas);
      color: var(--text-primary);
      font-family: var(--font-sans);
      font-size: 13.5px;
      line-height: 1.65;
      -webkit-font-smoothing: antialiased;
    }}
    * {{ scrollbar-width: thin; scrollbar-color: var(--scrollbar-thumb) var(--bg-surface); }}
    ::-webkit-scrollbar {{ width: 6px; height: 6px; }}
    ::-webkit-scrollbar-thumb {{ background: var(--scrollbar-thumb); border-radius: 3px; }}

    .doc-shell {{
      width: 100%;
      padding: 12px 16px 20px;
      display: flex;
      flex-direction: column;
      gap: 10px;
    }}
    .doc-header {{
      display: flex;
      align-items: baseline;
      justify-content: space-between;
      flex-wrap: wrap;
      gap: 8px;
      padding-bottom: 8px;
      border-bottom: var(--border);
    }}
    .doc-header h1 {{
      font-size: 17px;
      font-weight: 700;
      color: var(--text-primary);
      letter-spacing: 0.01em;
    }}
    .doc-meta {{
      font-size: 11.5px;
      color: var(--text-secondary);
      font-family: var(--font-mono);
      font-variant-numeric: tabular-nums;
    }}

    /* 顶部紧凑单行业务 KPI 条 */
    .kpi-strip {{
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      background: var(--bg-surface);
      border: var(--border);
      border-radius: 8px;
      padding: 4px 6px;
      gap: 2px;
    }}
    .kpi-item {{
      display: inline-flex;
      align-items: baseline;
      gap: 7px;
      padding: 4px 12px;
      border-right: var(--border);
    }}
    .kpi-item:last-child {{ border-right: none; }}
    .kpi-label {{ font-size: 12px; color: var(--text-secondary); white-space: nowrap; }}
    .kpi-val {{
      font-size: 14px;
      font-weight: 700;
      color: var(--accent);
      font-family: var(--font-mono);
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }}

    /* 主网格：有图时桌面端自适应双栏铺满，无图时全宽铺满 */
    .doc-grid {{
      display: grid;
      grid-template-columns: minmax(0, 1fr);
      gap: 12px;
      align-items: start;
    }}
    .doc-grid.has-charts {{
      grid-template-columns: minmax(0, 1.15fr) minmax(320px, 0.85fr);
    }}
    .main-col, .charts-col {{
      display: flex;
      flex-direction: column;
      gap: 10px;
      min-width: 0;
    }}

    .doc-card, .chart-card {{
      background: var(--bg-surface);
      border: var(--border);
      border-radius: 9px;
      padding: 12px 15px;
      min-width: 0;
    }}
    .card-title, .chart-title {{
      font-size: 13.5px;
      font-weight: 600;
      color: var(--text-primary);
      margin-bottom: 9px;
      padding-bottom: 5px;
      border-bottom: var(--border);
    }}

    /* 内联 SVG 可视化图表 */
    .bar-svg {{ width: 100%; height: auto; display: block; }}
    .svg-lbl {{ fill: var(--text-secondary); font-size: 12px; font-family: var(--font-sans); }}
    .svg-track {{ fill: var(--bg-subtle); }}
    .svg-val {{ fill: var(--text-primary); font-size: 12px; font-weight: 600; font-family: var(--font-mono); }}

    /* Markdown 富文本排版 */
    .md-body {{ display: flex; flex-direction: column; gap: 8px; }}
    .md-body h2 {{ font-size: 14.5px; font-weight: 600; color: var(--accent); margin-top: 4px; }}
    .md-body h3, .md-body h4 {{ font-size: 13.5px; font-weight: 600; color: var(--text-primary); margin-top: 4px; }}
    .md-body p {{ color: var(--text-primary); word-break: break-word; }}
    .md-body strong {{ color: var(--text-primary); font-weight: 600; }}
    .md-body hr {{ border: 0; border-top: var(--border); margin: 4px 0; }}
    .md-body ul, .md-body ol {{ padding-left: 18px; display: flex; flex-direction: column; gap: 4px; }}
    .md-body li {{ color: var(--text-primary); }}
    .md-body li::marker {{ color: var(--accent); }}
    .md-body code {{
      font-family: var(--font-mono);
      font-size: 12px;
      padding: 1px 5px;
      border-radius: 4px;
      background: var(--md-code-bg);
      border: var(--border);
      color: var(--md-code-fg);
      font-variant-numeric: tabular-nums;
    }}
    .callout {{
      padding: 8px 11px;
      border-left: 3px solid var(--accent);
      background: var(--accent-soft);
      border-radius: 0 6px 6px 0;
      color: var(--text-primary);
      font-size: 12.5px;
    }}
    .callout-warn {{
      border-left-color: var(--warn);
      background: var(--warn-soft);
      color: var(--warn);
    }}

    .tbl-wrap {{ overflow-x: auto; border: var(--border); border-radius: 6px; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 12.5px; }}
    th, td {{
      border-bottom: var(--border);
      padding: 6px 9px;
      text-align: left;
      vertical-align: middle;
      word-break: break-word;
    }}
    th {{
      background: var(--bg-subtle);
      color: var(--text-secondary);
      font-weight: 600;
      white-space: nowrap;
    }}
    tbody tr:nth-child(even) td {{ background: var(--table-stripe); }}
    tbody tr:last-child td {{ border-bottom: none; }}
    td.empty {{ text-align: center; color: var(--text-secondary); }}

    .code-box {{
      background: var(--md-code-bg);
      color: var(--md-pre-fg);
      border: var(--border);
      padding: 10px 12px;
      border-radius: 6px;
      font-family: var(--font-mono);
      font-size: 12px;
      overflow-x: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }}

    @media (max-width: 900px) {{
      .doc-grid.has-charts {{ grid-template-columns: minmax(0, 1fr); }}
      .doc-shell {{ padding: 10px 10px 16px; }}
      .kpi-item {{ padding: 4px 8px; }}
    }}

    @media print {{
      :root {{
        color-scheme: light;
        --bg-canvas: #FFFFFF;
        --bg-surface: #FFFFFF;
        --bg-subtle: #F1F5F9;
        --table-stripe: #F8FAFC;
        --text-primary: #0F172A;
        --text-secondary: #475569;
        --accent: #0284C7;
        --border: 1px solid #CBD5E1;
      }}
      body, .doc-shell {{ background: #FFFFFF; color: #0F172A; padding: 0; }}
      .doc-header h1, .card-title, .chart-title, .md-body p, .md-body li, .md-body strong, .md-body h3 {{ color: #0F172A; }}
      .md-body code {{ background: #F1F5F9; color: #0369A1; }}
      .callout-warn {{ background: #FFFBEB; color: #92400E; }}
      .svg-lbl, .svg-val {{ fill: #0F172A; }}
      .svg-track {{ fill: #E2E8F0; }}
      .doc-grid.has-charts {{ grid-template-columns: minmax(0, 1fr); }}
    }}
  </style>
</head>
<body>
  <div class="doc-shell">
    <header class="doc-header">
      <h1>{_esc(report.title)}</h1>
      <div class="doc-meta">{_esc(report.created_at)}{subtitle_part}</div>
    </header>
    {metrics_html}
    <div class="{layout_cls}">
      <div class="main-col">{''.join(sections_parts)}</div>
      {charts_html}
    </div>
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

    corpus = "\n\n".join(p for sec in report.sections for p in sec.paragraphs if p.strip()) or report.summary
    auto_kpis, _ = _extract_business_visuals(corpus)
    final_metrics = list(report.metrics) if report.metrics else auto_kpis

    if final_metrics:
        tbl = doc.add_table(rows=1, cols=2)
        tbl.style = "Table Grid"
        hdr = tbl.rows[0].cells
        hdr[0].text = "关键指标"
        hdr[1].text = "数值"
        for k, v in final_metrics:
            row = tbl.add_row().cells
            row[0].text = str(k)
            row[1].text = str(v)

    for sec in report.sections:
        if sec.heading and sec.heading.strip() not in {"分析结论", "结论"}:
            doc.add_heading(sec.heading, level=2)
        for text in sec.paragraphs:
            for line in (text or "").splitlines():
                t = line.strip()
                if not t or re.match(r"^([-*_]){3,}$", t):
                    continue
                hm = re.match(r"^(#{1,4})\s+(.+)$", t)
                if hm:
                    doc.add_heading(_clean_md_plain(hm.group(2)), level=min(3, len(hm.group(1))))
                elif re.match(r"^[-*•]\s+", t):
                    doc.add_paragraph(_clean_md_plain(re.sub(r"^[-*•]\s+", "", t)), style="List Bullet")
                else:
                    doc.add_paragraph(_clean_md_plain(re.sub(r"^>\s?", "", t)))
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
    """电脑端 SQLite 任务对话与报告附件历史库（WAL 并发模式 + 自动配额清理）。"""

    def __init__(self, db_path: Path, *, max_tasks_per_client: int = 300) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.max_tasks_per_client = max(20, int(max_tasks_per_client))
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = NORMAL")
            except Exception:
                pass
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
        if self.max_tasks_per_client > 0:
            self.prune_old_tasks(client_id=cid, keep_limit=self.max_tasks_per_client)

    def prune_old_tasks(self, client_id: str, keep_limit: int = 300) -> int:
        """按客户端保留最近 keep_limit 条记录，自动清理超限旧历史与对应磁盘报告文件。"""
        safe_keep = max(1, int(keep_limit))
        stale_files: List[str] = []
        removed = 0
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                """
                SELECT req_id, file_path
                FROM tasks
                WHERE client_id = ?
                ORDER BY created_ts DESC, rowid DESC
                LIMIT -1 OFFSET ?
                """,
                (client_id, safe_keep),
            ).fetchall()
            if rows:
                stale_ids = [r["req_id"] for r in rows]
                stale_files = [r["file_path"] for r in rows if r["file_path"]]
                placeholders = ",".join("?" for _ in stale_ids)
                cur = conn.execute(
                    f"DELETE FROM tasks WHERE client_id = ? AND req_id IN ({placeholders})",
                    tuple([client_id] + stale_ids),
                )
                removed = max(0, int(cur.rowcount))
        for fp in stale_files:
            try:
                Path(fp).unlink(missing_ok=True)
            except Exception:
                pass
        return removed

    def list_tasks(
        self,
        keyword: str = "",
        limit: int = 30,
        client_id: Optional[str] = None,
        start_ts: Optional[int] = None,
        end_ts: Optional[int] = None,
        summary_only: bool = False,
        summary_chars: int = 400,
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
        if start_ts is not None and int(start_ts) > 0:
            conds.append("created_ts >= ?")
            args.append(int(start_ts))
        if end_ts is not None and int(end_ts) > 0:
            conds.append("created_ts <= ?")
            args.append(int(end_ts))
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
        cap = max(80, int(summary_chars))
        for row in rows:
            item = dict(row)
            if summary_only:
                item.pop("progress_json", None)
                item["progress_logs"] = []
                full_reply = str(item.get("reply_text") or "")
                if len(full_reply) > cap:
                    item["reply_text"] = full_reply[:cap]
                    item["reply_truncated"] = True
                else:
                    item["reply_truncated"] = False
            else:
                try:
                    item["progress_logs"] = json.loads(item.pop("progress_json", "[]"))
                except Exception:
                    item["progress_logs"] = []
                item["reply_truncated"] = False
            result.append(item)
        return result

    def get_task_detail(
        self,
        req_id: str,
        client_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """按 req_id 与 client_id 严格隔离查询单条完整任务详情（含完整正文与进度日志）。"""
        rid = (req_id or "").strip()
        if not rid:
            return None
        with self._lock, self._connect() as conn:
            if client_id is not None:
                row = conn.execute(
                    """
                    SELECT req_id, client_id, created_ts, created_at, user_text, output_format, status,
                           reply_text, progress_json, file_id, filename, mime, file_size, sha256
                    FROM tasks
                    WHERE req_id = ? AND client_id = ?
                    LIMIT 1
                    """,
                    (rid, client_id),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT req_id, client_id, created_ts, created_at, user_text, output_format, status,
                           reply_text, progress_json, file_id, filename, mime, file_size, sha256
                    FROM tasks
                    WHERE req_id = ?
                    LIMIT 1
                    """,
                    (rid,),
                ).fetchone()
        if row is None:
            return None
        item = dict(row)
        try:
            item["progress_logs"] = json.loads(item.pop("progress_json", "[]"))
        except Exception:
            item["progress_logs"] = []
        item["reply_truncated"] = False
        return item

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

    def delete_task(self, req_id: str, client_id: Optional[str] = None) -> bool:
        """按 client_id 隔离定点删除单条历史任务，并顺带清理其生成的报告文件。"""
        rid = (req_id or "").strip()
        if not rid:
            return False
        file_path_str: Optional[str] = None
        deleted = False
        with self._lock, self._connect() as conn:
            if client_id is not None:
                row = conn.execute(
                    "SELECT file_path FROM tasks WHERE req_id = ? AND client_id = ?",
                    (rid, client_id),
                ).fetchone()
                if row is not None:
                    file_path_str = row["file_path"]
                    cur = conn.execute(
                        "DELETE FROM tasks WHERE req_id = ? AND client_id = ?",
                        (rid, client_id),
                    )
                    deleted = cur.rowcount > 0
            else:
                row = conn.execute("SELECT file_path FROM tasks WHERE req_id = ?", (rid,)).fetchone()
                if row is not None:
                    file_path_str = row["file_path"]
                    cur = conn.execute("DELETE FROM tasks WHERE req_id = ?", (rid,))
                    deleted = cur.rowcount > 0
        if deleted and file_path_str:
            try:
                Path(file_path_str).unlink(missing_ok=True)
            except Exception:
                pass
        return deleted

    def clear_tasks(self, client_id: Optional[str] = None) -> int:
        """按 client_id 隔离清空历史任务及对应报告文件，返回删除条数。"""
        file_paths: List[str] = []
        count = 0
        with self._lock, self._connect() as conn:
            if client_id is not None:
                rows = conn.execute(
                    "SELECT file_path FROM tasks WHERE client_id = ?",
                    (client_id,),
                ).fetchall()
                file_paths = [r["file_path"] for r in rows if r["file_path"]]
                cur = conn.execute("DELETE FROM tasks WHERE client_id = ?", (client_id,))
                count = cur.rowcount
            else:
                rows = conn.execute("SELECT file_path FROM tasks").fetchall()
                file_paths = [r["file_path"] for r in rows if r["file_path"]]
                cur = conn.execute("DELETE FROM tasks")
                count = cur.rowcount
        for fp in file_paths:
            try:
                Path(fp).unlink(missing_ok=True)
            except Exception:
                pass
        return max(0, int(count))
