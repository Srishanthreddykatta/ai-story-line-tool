"""
Build production-styled .xlsx from JSON emitted by Claude (prompts/spreadsheet_generation.txt).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.styles.colors import Color
from openpyxl.utils import get_column_letter

SHEET_ORDER = ["cut_sheet", "branding", "alts", "gaps", "music", "excluded", "runtime", "decisions"]

TAB_COLORS = {
    "cut_sheet": "1B2838",
    "branding": "D4A84B",
    "alts": "2E7D7D",
    "gaps": "E07A5F",
    "music": "6B4E71",
    "excluded": "757575",
    "runtime": "2E7D32",
    "decisions": "5C6BC0",
}

DEFAULT_HEADERS: dict[str, list[str]] = {
    "cut_sheet": [
        "#",
        "SECTION",
        "TYPE",
        "START",
        "END",
        "CONTENT",
        "TONE",
        "EST. SEC",
        "CUMULATIVE",
        "EDITOR NOTES",
    ],
    "branding": [
        "SHOW",
        "TAKE #",
        "START",
        "END",
        "VERBATIM QUOTE",
        "QUALITY",
        "CAMERA",
        "RECOMMENDED",
        "NOTES",
    ],
    "alts": [
        "TOPIC",
        "TAKE #",
        "START",
        "END",
        "QUOTE (first 100 chars)",
        "WORD COUNT",
        "TONE",
        "STATUS",
        "SELECTION RATIONALE",
    ],
    "gaps": ["REFERENCE", "WHY VIEWER WOULDN'T KNOW", "HOW ADDRESSED", "STATUS"],
    "music": ["SECTION", "MUSIC BED", "NOTES"],
    "excluded": [
        "START",
        "END",
        "CONTENT TAG",
        "WORD COUNT",
        "EMOTIONAL WEIGHT",
        "REASON EXCLUDED",
        "RECONSIDER?",
    ],
    "runtime": ["SECTION", "IP WORDS", "VO WORDS", "EST. RUNTIME", "NOTES"],
    "decisions": ["DECISION", "TYPE", "RATIONALE", "IMPACT"],
}

DEFAULT_WIDTHS: dict[str, list[float]] = {
    "cut_sheet": [5, 20, 8, 14, 14, 65, 28, 12, 14, 50],
    "branding": [20, 8, 14, 14, 65, 18, 18, 14, 45],
    "alts": [22, 8, 14, 14, 55, 12, 28, 20, 50],
    "gaps": [28, 42, 42, 14],
    "music": [24, 28, 55],
    "excluded": [14, 14, 25, 12, 16, 50, 14],
    "runtime": [24, 12, 12, 14, 50],
    "decisions": [30, 14, 65, 35],
}

TIMESTAMP_COLS_1BASE: dict[str, list[int]] = {
    "cut_sheet": [4, 5],
    "branding": [3, 4],
    "alts": [3, 4],
    "gaps": [],
    "music": [],
    "excluded": [1, 2],
    "runtime": [],
    "decisions": [],
}


def _rgb(hex6: str) -> str:
    h = hex6.strip().lstrip("#")
    return "FF" + h if len(h) == 6 else h


def _fill(hex6: str) -> PatternFill:
    r = _rgb(hex6)
    return PatternFill(start_color=r, end_color=r, fill_type="solid")


F_BANNER_NAVY = _fill("1B2A4A")
F_SLATE = _fill("1B2838")
F_SECTION_STEEL = _fill("415A77")
F_VO = _fill("E8F0FE")
F_WHITE = _fill("FFFFFF")
F_ALT = _fill("FFF3E0")
F_GAP = _fill("FFCDD2")
F_RUNTIME = _fill("E8F5E9")
F_STRIPE_A = _fill("F7F5F2")
F_STRIPE_B = _fill("FFFFFF")
F_GOLD_REC = _fill("FFF8E1")
F_GROUP = _fill("2E75B6")
F_SELECTED = _fill("E0F5F1")
F_SILENCE = _fill("FDEBE6")
F_RECON_YES = _fill("E0F5F1")
F_RECON_MAYBE = _fill("FFF8E0")
F_TOTALS = _fill("E8F5E9")
F_CALC = _fill("F5F5F5")
F_ASSESS_OK = _fill("E8F5E9")
F_ASSESS_OVER = _fill("FDEBE6")
F_TRIM = _fill("FFF8E1")

THIN_G = Side(style="thin", color=_rgb("D0D0D0"))
THIN_CC = Side(style="thin", color=_rgb("CCCCCC"))
MED_NAVY = Side(style="medium", color=_rgb("1B2838"))
MED_GOLD = Side(style="medium", color=_rgb("D4A84B"))

B_ALL = Border(left=THIN_G, right=THIN_G, top=THIN_G, bottom=THIN_G)
B_HEADER_BOTTOM = Border(left=THIN_G, right=THIN_G, top=THIN_G, bottom=MED_GOLD)
B_SECTION_TOP = Border(left=THIN_G, right=THIN_G, top=MED_NAVY, bottom=Side(style="thin", color=_rgb("D4A84B")))

FONT_BANNER = Font(name="Calibri", size=14, bold=True, color=_rgb("FFFFFF"))
FONT_SUB = Font(name="Calibri", size=10, italic=True, color=_rgb("D4A84B"))
FONT_HEAD = Font(name="Calibri", size=9, bold=True, color=_rgb("FFFFFF"))
FONT_BODY = Font(name="Calibri", size=10)
FONT_BODY_B = Font(name="Calibri", size=10, bold=True)
FONT_VO = Font(name="Calibri", size=10, italic=True, color=_rgb("1B4F72"))
FONT_ALT = Font(name="Calibri", size=10, italic=True, color=_rgb("666666"))
FONT_GAP = Font(name="Calibri", size=10, bold=True, color=_rgb("C62828"))
FONT_RT = Font(name="Calibri", size=10, bold=True, color=_rgb("1B5E20"))
FONT_SEC_WHITE = Font(name="Calibri", size=10, bold=True, color=_rgb("FFFFFF"))
FONT_GROUP_WHITE = Font(name="Calibri", size=10, bold=True, color=_rgb("FFFFFF"))
FONT_SILENCE = Font(name="Calibri", size=10, bold=True, color=_rgb("BF360C"))
FONT_WEAK = Font(name="Calibri", size=10, color=_rgb("666666"))
FONT_CALC = Font(name="Calibri", size=10, italic=True, color=_rgb("555555"))

ALIGN_T = Alignment(vertical="top", wrap_text=True)
ALIGN_TC = Alignment(horizontal="center", vertical="top", wrap_text=True)
ALIGN_TL = Alignment(horizontal="left", vertical="top", wrap_text=True)
ALIGN_CC = Alignment(horizontal="center", vertical="center", wrap_text=True)


def _safe_sheet_title(name: str) -> str:
    illegal = "[]:*?/\\"
    s = "".join("_" if c in illegal else c for c in str(name))[:31]
    return s or "Sheet"


def _pad_cells(cells: list, n: int) -> list:
    c = [("" if x is None else str(x)) for x in (cells or [])]
    while len(c) < n:
        c.append("")
    return c[:n]


def _status_font(val: str) -> Font:
    s = str(val)
    if "✅" in s:
        return Font(name="Calibri", size=10, bold=True, color=_rgb("2E7D32"))
    if "⚠️" in s:
        return Font(name="Calibri", size=10, bold=True, color=_rgb("F57C00"))
    if "❌" in s:
        return Font(name="Calibri", size=10, bold=True, color=_rgb("E07A5F"))
    return FONT_BODY


def write_styled_cutsheet_xlsx(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    wb.remove(wb.active)

    sheets_raw = data.get("sheets")
    if not isinstance(sheets_raw, list):
        raise ValueError("JSON must contain a 'sheets' array")

    by_id: dict[str, dict] = {}
    for sh in sheets_raw:
        if isinstance(sh, dict) and sh.get("id"):
            by_id[str(sh["id"])] = sh

    for sid in SHEET_ORDER:
        _add_styled_sheet(wb, sid, by_id.get(sid, {}))

    wb.save(path)


def _add_styled_sheet(wb: Workbook, sid: str, sh: dict) -> None:
    headers = list(sh.get("headers") or DEFAULT_HEADERS.get(sid, []))
    if not headers:
        headers = ["A"]

    excel_name = sh.get("excel_name") or sid.replace("_", " ").title()
    ws = wb.create_sheet(title=_safe_sheet_title(excel_name))

    tc = TAB_COLORS.get(sid, "4A4A4A")
    ws.sheet_properties.tabColor = Color(rgb=_rgb(tc))

    ncols = len(headers)
    last = get_column_letter(ncols)

    banner_title = str(sh.get("banner_title") or excel_name)
    banner_sub = str(sh.get("banner_subtitle") or "")

    ws.merge_cells(f"A1:{last}1")
    c1 = ws.cell(row=1, column=1, value=banner_title)
    c1.fill = F_BANNER_NAVY
    c1.font = FONT_BANNER
    c1.alignment = ALIGN_CC

    ws.merge_cells(f"A2:{last}2")
    c2 = ws.cell(row=2, column=1, value=banner_sub)
    c2.fill = F_BANNER_NAVY
    c2.font = FONT_SUB
    c2.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)

    for col_idx, h in enumerate(headers, start=1):
        cell = ws.cell(row=3, column=col_idx, value=h)
        cell.fill = F_SLATE
        cell.font = FONT_HEAD
        cell.alignment = ALIGN_CC
        cell.border = B_HEADER_BOTTOM

    widths = DEFAULT_WIDTHS.get(sid, [12] * ncols)
    for i in range(ncols):
        w = widths[i] if i < len(widths) else 12
        ws.column_dimensions[get_column_letter(i + 1)].width = float(w)

    wrap_cols = set()
    if sid == "cut_sheet":
        wrap_cols = {6, 10}
    elif sid == "branding":
        wrap_cols = {5, 9}
    elif sid == "alts":
        wrap_cols = {5, 9}
    elif sid == "gaps":
        wrap_cols = {2, 3}
    elif sid == "music":
        wrap_cols = {2, 3}
    elif sid == "excluded":
        wrap_cols = {3, 6}
    elif sid == "runtime":
        wrap_cols = {5}
    elif sid == "decisions":
        wrap_cols = {1, 3, 4}

    ts_cols = set(TIMESTAMP_COLS_1BASE.get(sid, []))

    rows_in = sh.get("rows")
    if not isinstance(rows_in, list):
        rows_in = []

    stripe = False
    data_start_row = 4

    for r_off, rowdef in enumerate(rows_in):
        r = data_start_row + r_off
        if not isinstance(rowdef, dict):
            rowdef = {"kind": "data", "cells": list(rowdef) if isinstance(rowdef, (list, tuple)) else []}

        kind = str(rowdef.get("kind") or "data").lower()
        cells = _pad_cells(list(rowdef.get("cells") or []), ncols)

        fill = None
        font = FONT_BODY
        border = B_ALL
        use_stripe = False
        applied_stripe_fill = False

        if sid == "cut_sheet":
            if kind == "section_header":
                fill = F_SECTION_STEEL
                font = FONT_SEC_WHITE
                border = Border(left=THIN_G, right=THIN_G, top=MED_NAVY, bottom=Side(style="thin", color=_rgb("D4A84B")))
            elif kind == "vo":
                fill = F_VO
                font = FONT_VO
            elif kind == "ip":
                fill = F_WHITE
                use_stripe = True
            elif kind == "alt":
                fill = F_ALT
                font = FONT_ALT
            elif kind == "gap":
                fill = F_GAP
                font = FONT_GAP
            elif kind == "runtime":
                fill = F_RUNTIME
                font = FONT_RT
            else:
                use_stripe = True

        elif sid == "branding":
            if kind == "group_header":
                fill = F_GROUP
                font = FONT_GROUP_WHITE
            elif kind == "recommended":
                fill = F_GOLD_REC
            else:
                use_stripe = True

        elif sid == "alts":
            if kind == "topic_header":
                fill = F_GROUP
                font = FONT_GROUP_WHITE
            elif kind == "selected":
                fill = F_SELECTED
                font = FONT_BODY_B
            elif kind == "alt_close":
                fill = F_ALT
            elif kind == "weaker":
                fill = F_STRIPE_B if stripe else F_STRIPE_A
                font = FONT_WEAK
                applied_stripe_fill = True
            else:
                use_stripe = True

        elif sid == "gaps":
            use_stripe = True

        elif sid == "music":
            if kind == "silence":
                fill = F_SILENCE
                font = FONT_SILENCE
            else:
                use_stripe = True

        elif sid == "excluded":
            if kind == "reconsider_yes":
                fill = F_RECON_YES
            elif kind == "reconsider_maybe":
                fill = F_RECON_MAYBE
            else:
                use_stripe = True

        elif sid == "runtime":
            if kind == "totals":
                fill = F_TOTALS
                font = FONT_RT
            elif kind == "calculation":
                fill = F_CALC
                font = FONT_CALC
            elif kind == "assessment":
                has_check = any("✅" in str(c) for c in cells)
                fill = F_ASSESS_OK if has_check else F_ASSESS_OVER
                font = FONT_BODY_B
            elif kind == "trim":
                fill = F_TRIM
                font = FONT_BODY
            else:
                use_stripe = True

        elif sid == "decisions":
            use_stripe = True

        if use_stripe and fill is None:
            fill = F_STRIPE_B if stripe else F_STRIPE_A
            applied_stripe_fill = True

        for col_idx, val in enumerate(cells, start=1):
            cell = ws.cell(row=r, column=col_idx, value=val)
            if fill:
                cell.fill = fill
            cf = font
            if sid == "gaps" and col_idx == 4:
                cf = _status_font(str(val))
            cell.font = cf
            cell.border = border
            al = ALIGN_TL if col_idx in wrap_cols or sid in ("cut_sheet", "branding", "alts", "gaps", "music", "excluded", "runtime", "decisions") else ALIGN_T
            if col_idx in wrap_cols:
                al = ALIGN_T
            cell.alignment = al
            if col_idx in ts_cols:
                cell.number_format = "@"

        if applied_stripe_fill:
            stripe = not stripe

    ws.freeze_panes = f"A{data_start_row}"
    ws.auto_filter.ref = f"A3:{last}3"


def cut_sheet_xlsx_path_for_stem(stem: str, out_dir: Path) -> Path:
    """Stable on-disk name per transcript stem (for skip checks and saves)."""
    safe = re.sub(r'[<>:"/\\|?*]+', "", stem).strip().replace(" ", "_") or "cut_sheet"
    return out_dir / f"{safe}_cut_sheet.xlsx"
