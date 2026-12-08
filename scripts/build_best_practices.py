#!/usr/bin/env python3
"""Build editable Word and professional PDF copies from the Markdown guide.

Markdown remains the source of truth. This builder uses ReportLab for PDF and
the standard library for a small, valid OOXML document, so release generation
does not add a runtime dependency to CORA.
"""

from __future__ import annotations

import html
from pathlib import Path
import re
from zipfile import ZIP_DEFLATED, ZipFile

from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import (
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "docs/manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.md"
OUTPUT = SOURCE.parent
BASENAME = SOURCE.stem


def inline_text(value: str) -> str:
    """Remove Markdown decoration for Word paragraphs."""
    value = re.sub(r"\[([^]]+)\]\(([^)]+)\)", r"\1", value)
    value = re.sub(r"[`*_]", "", value)
    return value


def inline_reportlab(value: str) -> str:
    value = html.escape(inline_text(value), quote=False)
    value = re.sub(r"`([^`]+)`", r'<font name="Courier">\1</font>', value)
    return value


def parse_blocks(text: str) -> list[tuple[str, object]]:
    lines = text.splitlines()
    blocks: list[tuple[str, object]] = []
    paragraph: list[str] = []
    code: list[str] = []
    table: list[list[str]] = []
    in_code = False

    def flush_paragraph() -> None:
        nonlocal paragraph
        if paragraph:
            blocks.append(("paragraph", " ".join(p.strip() for p in paragraph)))
            paragraph = []

    def flush_table() -> None:
        nonlocal table
        if table:
            blocks.append(("table", table))
            table = []

    for line in lines:
        if line.startswith("```"):
            if in_code:
                blocks.append(("code", "\n".join(code)))
                code = []
            else:
                flush_paragraph()
                flush_table()
            in_code = not in_code
            continue
        if in_code:
            code.append(line)
            continue
        if not line.strip():
            flush_paragraph()
            flush_table()
            continue
        heading = re.match(r"^(#{1,6})\s+(.*)$", line)
        if heading:
            flush_paragraph()
            flush_table()
            blocks.append((f"h{len(heading.group(1))}", heading.group(2)))
            continue
        if line.strip().startswith("|"):
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if all(re.fullmatch(r"[-: ]+", cell or "-") for cell in cells):
                continue
            flush_paragraph()
            table.append(cells)
            continue
        flush_table()
        item = re.match(r"^\s*[-*]\s+(.*)$", line)
        numbered = re.match(r"^\s*\d+[.)]\s+(.*)$", line)
        if item:
            flush_paragraph()
            blocks.append(("bullet", item.group(1)))
        elif numbered:
            flush_paragraph()
            blocks.append(("number", numbered.group(1)))
        else:
            paragraph.append(line)
    flush_paragraph()
    flush_table()
    if in_code:
        blocks.append(("code", "\n".join(code)))
    return blocks


def xml_escape(value: str) -> str:
    return html.escape(value, quote=False)


def w_run(value: str, *, bold: bool = False, italic: bool = False) -> str:
    props = ""
    if bold:
        props += "<w:b/>"
    if italic:
        props += "<w:i/>"
    return f"<w:r>{('<w:rPr>' + props + '</w:rPr>') if props else ''}<w:t xml:space=\"preserve\">{xml_escape(value)}</w:t></w:r>"


def w_paragraph(value: str = "", *, style: str = "Normal", bullet: bool = False) -> str:
    ppr = f"<w:pPr><w:pStyle w:val=\"{style}\"/></w:pPr>"
    if bullet:
        ppr = f"<w:pPr><w:pStyle w:val=\"ListBullet\"/></w:pPr>"
    return f"<w:p>{ppr}{w_run(inline_text(value))}</w:p>"


def w_table(rows: list[list[str]]) -> str:
    xml = ['<w:tbl><w:tblPr><w:tblBorders><w:top w:val="single" w:sz="4"/><w:left w:val="single" w:sz="4"/><w:bottom w:val="single" w:sz="4"/><w:right w:val="single" w:sz="4"/><w:insideH w:val="single" w:sz="4"/><w:insideV w:val="single" w:sz="4"/></w:tblBorders></w:tblPr>']
    for row_index, row in enumerate(rows):
        xml.append("<w:tr>")
        for cell in row:
            content = w_run(inline_text(cell), bold=row_index == 0)
            xml.append(f"<w:tc><w:tcPr><w:tcW w:w=\"2400\" w:type=\"dxa\"/></w:tcPr><w:p>{content}</w:p></w:tc>")
        xml.append("</w:tr>")
    xml.append("</w:tbl>")
    return "".join(xml)


def build_docx(blocks: list[tuple[str, object]], target: Path) -> None:
    body: list[str] = []
    for kind, value in blocks:
        if kind == "table":
            body.append(w_table(value))  # type: ignore[arg-type]
        elif kind == "code":
            body.append(w_paragraph(value, style="Code"))  # type: ignore[arg-type]
        elif kind == "bullet":
            body.append(w_paragraph(value, bullet=True))  # type: ignore[arg-type]
        elif kind == "number":
            body.append(w_paragraph(value, style="ListNumber"))  # type: ignore[arg-type]
        elif kind.startswith("h"):
            body.append(w_paragraph(value, style=f"Heading{min(int(kind[1:]), 3)}"))  # type: ignore[arg-type]
        else:
            body.append(w_paragraph(value))  # type: ignore[arg-type]
    document = f'''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>{''.join(body)}<w:sectPr><w:pgSz w:w="11906" w:h="16838"/><w:pgMar w:top="1000" w:right="1000" w:bottom="1000" w:left="1000"/></w:sectPr></w:body></w:document>'''
    styles = '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:style w:type="paragraph" w:default="1" w:styleId="Normal"><w:name w:val="Normal"/><w:rPr><w:sz w:val="21"/><w:szCs w:val="21"/></w:rPr></w:style><w:style w:type="paragraph" w:styleId="Code"><w:name w:val="Code"/><w:basedOn w:val="Normal"/><w:rPr><w:rFonts w:ascii="Courier New" w:hAnsi="Courier New"/><w:sz w:val="17"/></w:rPr></w:style><w:style w:type="paragraph" w:styleId="ListBullet"><w:name w:val="List Bullet"/><w:basedOn w:val="Normal"/><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="1"/></w:numPr></w:pPr></w:style><w:style w:type="paragraph" w:styleId="ListNumber"><w:name w:val="List Number"/><w:basedOn w:val="Normal"/><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="2"/></w:numPr></w:pPr></w:style></w:styles>'''
    content_types = '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/><Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/></Types>'''
    rels = '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>'''
    document_rels = '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>'''
    with ZipFile(target, "w", ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", content_types)
        archive.writestr("_rels/.rels", rels)
        archive.writestr("word/document.xml", document)
        archive.writestr("word/styles.xml", styles)
        archive.writestr("word/_rels/document.xml.rels", document_rels)


def build_pdf(blocks: list[tuple[str, object]], target: Path) -> None:
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="GuideTitle", parent=styles["Title"], fontName="Helvetica-Bold", fontSize=20, leading=24, textColor=colors.HexColor("#123b55"), spaceAfter=12))
    styles.add(ParagraphStyle(name="GuideH2", parent=styles["Heading2"], fontName="Helvetica-Bold", fontSize=15, leading=18, textColor=colors.HexColor("#0b6070"), spaceBefore=14, spaceAfter=7))
    styles.add(ParagraphStyle(name="GuideH3", parent=styles["Heading3"], fontName="Helvetica-Bold", fontSize=11.5, leading=14, textColor=colors.HexColor("#264b5f"), spaceBefore=10, spaceAfter=5))
    styles.add(ParagraphStyle(name="GuideBody", parent=styles["BodyText"], fontName="Helvetica", fontSize=9.2, leading=12, spaceAfter=5))
    styles.add(ParagraphStyle(name="GuideBullet", parent=styles["BodyText"], fontName="Helvetica", fontSize=9.2, leading=12, leftIndent=13, firstLineIndent=-8, bulletIndent=2, spaceAfter=3))
    styles.add(ParagraphStyle(name="GuideCode", parent=styles["Code"], fontName="Courier", fontSize=7.1, leading=8.5, backColor=colors.HexColor("#f1f5f6"), borderColor=colors.HexColor("#0b6070"), borderWidth=0.5, borderPadding=5, spaceBefore=4, spaceAfter=7))
    story = []
    for kind, value in blocks:
        if kind == "table":
            rows = [[Paragraph(inline_reportlab(cell), styles["GuideBody"]) for cell in row] for row in value]  # type: ignore[union-attr]
            table = Table(rows, repeatRows=1, hAlign="LEFT")
            table.setStyle(TableStyle([
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#123b55")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#bdcbd1")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("BACKGROUND", (0, 1), (-1, -1), colors.HexColor("#f6f9fa")),
                ("LEFTPADDING", (0, 0), (-1, -1), 4), ("RIGHTPADDING", (0, 0), (-1, -1), 4),
                ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
            ]))
            story.extend([table, Spacer(1, 5)])
        elif kind == "code":
            story.append(Preformatted(value, styles["GuideCode"]))  # type: ignore[arg-type]
        elif kind == "bullet":
            story.append(Paragraph("• " + inline_reportlab(value), styles["GuideBullet"]))  # type: ignore[arg-type]
        elif kind == "number":
            story.append(Paragraph("• " + inline_reportlab(value), styles["GuideBullet"]))  # type: ignore[arg-type]
        elif kind == "h1":
            story.append(Paragraph(inline_reportlab(value), styles["GuideTitle"]))  # type: ignore[arg-type]
        elif kind == "h2":
            story.append(Paragraph(inline_reportlab(value), styles["GuideH2"]))  # type: ignore[arg-type]
        elif kind.startswith("h"):
            story.append(Paragraph(inline_reportlab(value), styles["GuideH3"]))  # type: ignore[arg-type]
        else:
            story.append(Paragraph(inline_reportlab(value), styles["GuideBody"]))  # type: ignore[arg-type]

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5)
        canvas.setFillColor(colors.HexColor("#5a6b75"))
        canvas.drawString(17 * mm, 10 * mm, "MINERVA v0.1.0 · CORA Cloud–HPC Orchestrator for Resource Adaptation")
        canvas.drawRightString(A4[0] - 17 * mm, 10 * mm, f"{doc.page}")
        canvas.restoreState()

    document = SimpleDocTemplate(str(target), pagesize=A4, rightMargin=17 * mm, leftMargin=17 * mm, topMargin=16 * mm, bottomMargin=17 * mm, title="Cloud–HPC Workload Adaptation Best Practices", author="CORA release documentation")
    document.build(story, onFirstPage=footer, onLaterPages=footer)


def main() -> int:
    blocks = parse_blocks(SOURCE.read_text(encoding="utf-8"))
    docx = OUTPUT / f"{BASENAME}.docx"
    pdf = OUTPUT / f"{BASENAME}.pdf"
    build_docx(blocks, docx)
    build_pdf(blocks, pdf)
    print(f"source={SOURCE}")
    print(f"docx={docx}")
    print(f"pdf={pdf}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
