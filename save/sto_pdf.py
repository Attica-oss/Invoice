"""Generate STO supporting PDF directly from notebook datasets (no Excel/COM)."""

import math
import os
import tempfile
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from html import escape
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import (
    BaseDocTemplate,
    Frame,
    # KeepTogether,
    LongTable,
    NextPageTemplate,
    PageBreak,
    PageTemplate,
    Paragraph,
    Spacer,
    TableStyle,
)

try:
    from .sto_summary import cover_rows, invoice_total, records, short_date
except ImportError:
    from sto_summary import cover_rows, invoice_total, records, short_date

BLUE = colors.HexColor("#D9E8F5")
NAVY = colors.HexColor("#254B80")
GREEN = colors.HexColor("#E2EFDA")


def text_value(v, key=""):
    if v is None or type(v).__name__ in ("NAType", "NaTType"):
        return "-"
    if isinstance(v, float) and not math.isfinite(v):
        return "-"
    if isinstance(v, datetime):
        return v.strftime("%d/%m/%Y %H:%M")
    if isinstance(v, date):
        return v.strftime("%d/%m/%Y")
    if isinstance(v, time):
        return (
            v.strftime("%H:%M:%S")
            if "duration" in key or "hours_of_service" in key
            else v.strftime("%H:%M")
        )
    if isinstance(v, timedelta):
        m = int(v.total_seconds() // 60)
        return f"{m // 60:02}:{m % 60:02}"
    if isinstance(v, (int, float, Decimal)) and not isinstance(v, bool):
        if not v:
            return "-"
        if "tonnage" in key.lower():
            return f"{v:,.3f}"
        if any(
            x in key.lower()
            for x in ("price", "invoice_value", "discount", "value ($)")
        ) or key.lower() in ("value", "total"):
            return f"{v:,.2f}"
        return f"{v:,.3f}".rstrip("0").rstrip(".") if v % 1 else f"{v:,.0f}"
    return str(v)


def para(v, style):
    return Paragraph(escape(str(v)).replace("\n", "<br/>"), style)


def detail_table(frame, width, totals=(), highlight=False):
    rows = records(frame)
    if not rows:
        return None
    keys = list(rows[0])
    if not keys:
        return None
    font = 8 if len(keys) <= 10 else 7
    weights = [
        3.4
        if any(
            x in k.lower() for x in ("remarks", "comment", "purpose", "operation_type")
        )
        else 1.6
        if any(
            x in k.lower()
            for x in (
                "vessel",
                "customer",
                "service",
                "destination",
                "description",
                "side_working",
                "storage_type",
                "date_in",
                "date_out",
                "datetime",
            )
        )
        else 1.0
        for k in keys
    ]
    widths = [width * w / sum(weights) for w in weights]
    header = ParagraphStyle(
        "header",
        fontName="Helvetica-Bold",
        fontSize=font,
        leading=font + 1.6,
        alignment=1,
        textColor=colors.HexColor("#172F4C"),
    )
    body = ParagraphStyle("body", fontName="Helvetica", fontSize=font, leading=font + 2)
    numeric = ParagraphStyle("numeric", parent=body, alignment=2)
    data = [[para(k.replace("_", " ").title(), header) for k in keys]]
    for r in rows:
        data.append(
            [
                para(
                    text_value(r.get(k), k),
                    numeric if isinstance(r.get(k), (int, float, Decimal)) else body,
                )
                for k in keys
            ]
        )
    valid = [k for k in totals if k in keys]
    if valid:
        aggregate = {}
        for k in valid:
            vals = [r[k] for r in rows if r.get(k) is not None]
            try:
                aggregate[k] = sum(
                    (
                        Decimal(str(v))
                        for v in vals
                        if str(v).lower() not in ("nan", "nat")
                    ),
                    Decimal(0),
                )
            except Exception as exc:
                raise ValueError(f"Cannot total {k}") from exc
        data.append(
            [
                para(
                    "Total"
                    if i == 0 and k not in aggregate
                    else text_value(aggregate[k], k)
                    if k in aggregate
                    else "",
                    header,
                )
                for i, k in enumerate(keys)
            ]
        )
    table = LongTable(
        data, colWidths=widths, repeatRows=1, hAlign="CENTER", splitByRow=1
    )
    style = [
        ("BACKGROUND", (0, 0), (-1, 0), BLUE),
        ("LINEABOVE", (0, 0), (-1, 0), 0.7, NAVY),
        ("LINEBELOW", (0, 0), (-1, 0), 0.7, NAVY),
        (
            "ROWBACKGROUNDS",
            (0, 1),
            (-1, -1),
            [colors.white, colors.HexColor("#F1F1F1")],
        ),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("LEFTPADDING", (0, 0), (-1, -1), 3),
        ("RIGHTPADDING", (0, 0), (-1, -1), 3),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]
    if valid:
        style.extend(
            [
                ("BACKGROUND", (0, -1), (-1, -1), BLUE),
                ("LINEABOVE", (0, -1), (-1, -1), 0.7, NAVY),
            ]
        )
    if highlight:
        for i, r in enumerate(rows, 1):
            if "salt loading" in str(r.get("purpose", "")).lower():
                style.append(("BACKGROUND", (0, i), (-1, i), GREEN))
            elif "overtime" in str(r.get("overtime", "")).lower():
                style.append(
                    ("BACKGROUND", (0, i), (-1, i), colors.HexColor("#FFF2CC"))
                )
    table.setStyle(TableStyle(style))
    return table


def draw_cover(canvas, doc, c):
    w, h = A4
    x = 42
    right = w - 42
    top = h - 58
    bottom = top - 298
    canvas.setStrokeColor(colors.black)
    canvas.rect(x, bottom, right - x, 298)
    label = x + 211
    a = label + 3
    b = right - 42
    canvas.setFont("Helvetica", 11)
    canvas.drawRightString(label, top - 17, "Date:")
    canvas.drawCentredString(a + 39, top - 17, short_date(c["start_date"]))
    canvas.drawCentredString((a + b) / 2, top - 17, "to")
    canvas.drawCentredString(b - 38, top - 17, short_date(c["end_date"]))
    canvas.setFillColor(GREEN)
    canvas.rect(a, top - 72, b - a, 49, fill=1, stroke=0)
    canvas.setFillColor(colors.black)
    for offset, key, title, bold in [
        (34, "vessel", "Vessel:", False),
        (51, "customer", "Ship Owner/Operator:", True),
        (67, "sto_number", "STO Number", False),
    ]:
        canvas.setFont("Helvetica", 11)
        canvas.drawRightString(label, top - offset, title)
        canvas.setFont("Helvetica-Bold" if bold else "Helvetica", 12 if bold else 11)
        s = str(c[key])
        fs = 12 if bold else 11
        while canvas.stringWidth(s, canvas._fontname, fs) > b - a - 6 and fs > 6:
            fs -= 0.5
        canvas.setFont(canvas._fontname, fs)
        canvas.drawCentredString((a + b) / 2, top - offset, s)
    y = top - 101
    for lab, service, val, unit in cover_rows(c):
        if service == "Total Moves":
            canvas.line(a, y + 12, b - 52, y + 12)
            canvas.line(a, y + 10, b - 52, y + 10)
        canvas.setFont("Helvetica", 11)
        canvas.drawRightString(label, y, lab)
        if service:
            canvas.drawString(a + 15, y, service)
        vx = b - 55 if service else a + 65
        canvas.drawRightString(vx, y, val)
        canvas.setFont("Helvetica-Oblique", 10)
        canvas.drawString(vx + 12, y, unit)
        y -= 19 if lab else 16
    canvas.setFillColor(GREEN)
    canvas.rect(x + 52, bottom + 15, 253, 22, fill=1, stroke=0)
    canvas.setFillColor(colors.black)
    canvas.setFont("Helvetica-Bold", 11)
    canvas.drawRightString(x + 218, bottom + 22, "Total Invoice Value:")
    canvas.drawRightString(x + 299, bottom + 22, f"$ {invoice_total(c):,.2f}")


def export_sto_pdf(config, sections, output_path):
    """sections: iterable of (section title, [(table title, frame, totals), ...])."""
    if not config.get("pricing_ok", True):
        raise ValueError("Resolve pricing errors before export.")
    invoice_total(config)  # validate before creating any file
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        i = 2
        while path.with_name(f"{path.stem} ({i}){path.suffix}").exists():
            i += 1
        path = path.with_name(f"{path.stem} ({i}){path.suffix}")
    fd, tmp = tempfile.mkstemp(suffix=".pdf", dir=path.parent)
    os.close(fd)
    try:
        doc = BaseDocTemplate(
            tmp,
            pagesize=A4,
            title=f"{config['sto_number']} - {config['vessel']}",
            author="IPHS",
        )
        lw, lh = landscape(A4)
        width = lw - 56

        def detail_page(canvas, doc):
            canvas.setFont("Helvetica", 9)
            canvas.drawCentredString(
                lw / 2,
                lh - 21,
                f"{config['sto_number']} - {config['vessel']} {config['customer']} - {short_date(config['start_date'])} to {short_date(config['end_date'])}",
            )
            canvas.drawRightString(lw - 28, 18, f"Page {doc.page}")

        doc.addPageTemplates(
            [
                PageTemplate(
                    id="cover",
                    frames=[Frame(30, 30, A4[0] - 60, A4[1] - 60)],
                    pagesize=A4,
                    onPage=lambda canvas, d: draw_cover(canvas, d, config),
                ),
                PageTemplate(
                    id="detail",
                    frames=[
                        Frame(
                            28,
                            32,
                            width,
                            lh - 72,
                            leftPadding=0,
                            rightPadding=0,
                            topPadding=0,
                            bottomPadding=0,
                        )
                    ],
                    pagesize=landscape(A4),
                    onPage=detail_page,
                ),
            ]
        )
        heading = ParagraphStyle(
            "section",
            fontName="Helvetica-Bold",
            fontSize=13,
            leading=17,
            textColor=NAVY,
            spaceAfter=8,
            keepWithNext=True,
        )
        sub = ParagraphStyle(
            "sub",
            fontName="Helvetica-Bold",
            fontSize=10,
            leading=14,
            textColor=NAVY,
            spaceBefore=8,
            spaceAfter=4,
            keepWithNext=True,
        )
        story = [Spacer(1, 1)]
        for title, blocks in sections:
            if not blocks:
                continue
            if title == "Handling Activity":
                if not any(
                    records(frame)
                    for caption, frame, totals in blocks
                    if caption
                    in (
                        "Daily handling",
                        "Extra Men",
                        "Additional Stevedores (Overtime)",
                        "Well to Well (Transfer)",
                    )
                ):
                    continue
            elif not records(blocks[0][1]):
                continue
            tables = []
            for caption, frame, totals in blocks:
                table = detail_table(
                    frame,
                    width,
                    totals,
                    highlight=title in ("Forklift Service", "Net List"),
                )
                if table is not None:
                    tables.append((caption, table))
            if not tables:
                continue
            if len(story) == 1:
                story.append(NextPageTemplate("detail"))
            story.extend([PageBreak(), para(title, heading)])
            for caption, table in tables:
                if caption:
                    story.append(para(caption, sub))
                story.extend([table, Spacer(1, 10)])
        doc.build(story)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    return path
