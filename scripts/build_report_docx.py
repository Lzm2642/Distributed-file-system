"""Build the Word report from docs/report.md and embedded screenshots.

Usage:
    python scripts/build_report_docx.py
Output:
    docs/分布式文件系统课程设计实验报告.docx
"""
from __future__ import annotations

import argparse
import os
import re
from typing import Iterable

from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK, WD_LINE_SPACING
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor
from PIL import Image

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPORT_MD = os.path.join(PROJECT_ROOT, "docs", "report.md")
OUTPUT_DOCX = os.path.join(
    PROJECT_ROOT, "docs", "分布式文件系统课程设计实验报告.docx"
)
BODY_FONT = "宋体"
HEADING_FONT = "黑体"
LATIN_FONT = "Times New Roman"
CODE_FONT = "Consolas"


# ----------------------------------------------------------------- helpers
def set_run_font(run, name: str = BODY_FONT, east_asia: str | None = None,
                 size: float | None = None, bold: bool | None = None,
                 color: RGBColor | None = None, italic: bool | None = None) -> None:
    run.font.name = name
    rpr = run._element.get_or_add_rPr()
    rfonts = rpr.find(qn("w:rFonts"))
    if rfonts is None:
        rfonts = OxmlElement("w:rFonts")
        rpr.append(rfonts)
    rfonts.set(qn("w:ascii"), name)
    rfonts.set(qn("w:hAnsi"), name)
    rfonts.set(qn("w:eastAsia"), east_asia or name)
    if size is not None:
        run.font.size = Pt(size)
    if bold is not None:
        run.bold = bold
    if italic is not None:
        run.italic = italic
    if color is not None:
        run.font.color.rgb = color


def set_paragraph_shading(paragraph, fill: str) -> None:
    ppr = paragraph._p.get_or_add_pPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), fill)
    ppr.append(shd)


def set_paragraph_border(paragraph, *, left: bool = False,
                         bottom: bool = False, color: str = "BFC9DA") -> None:
    ppr = paragraph._p.get_or_add_pPr()
    pbdr = OxmlElement("w:pBdr")
    if left:
        el = OxmlElement("w:left")
        el.set(qn("w:val"), "single")
        el.set(qn("w:sz"), "12")
        el.set(qn("w:space"), "6")
        el.set(qn("w:color"), color)
        pbdr.append(el)
    if bottom:
        el = OxmlElement("w:bottom")
        el.set(qn("w:val"), "single")
        el.set(qn("w:sz"), "6")
        el.set(qn("w:space"), "2")
        el.set(qn("w:color"), color)
        pbdr.append(el)
    ppr.append(pbdr)


def set_cell_shading(cell, fill: str) -> None:
    tcpr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), fill)
    tcpr.append(shd)


def set_cell_margins(cell, top: int = 20, start: int = 45,
                     bottom: int = 20, end: int = 45) -> None:
    tcpr = cell._tc.get_or_add_tcPr()
    tcmar = OxmlElement("w:tcMar")
    for tag, val in (("top", top), ("start", start), ("bottom", bottom), ("end", end)):
        node = OxmlElement(f"w:{tag}")
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tcmar.append(node)
    tcpr.append(tcmar)


def add_field(paragraph, instruction: str) -> None:
    run = paragraph.add_run()
    fld_begin = OxmlElement("w:fldChar")
    fld_begin.set(qn("w:fldCharType"), "begin")
    instr = OxmlElement("w:instrText")
    instr.set(qn("xml:space"), "preserve")
    instr.text = instruction
    fld_sep = OxmlElement("w:fldChar")
    fld_sep.set(qn("w:fldCharType"), "separate")
    text = OxmlElement("w:t")
    text.text = "1"
    fld_end = OxmlElement("w:fldChar")
    fld_end.set(qn("w:fldCharType"), "end")
    run._r.extend([fld_begin, instr, fld_sep, text, fld_end])
    set_run_font(run, BODY_FONT, size=9)


def preserve_spaces(run) -> None:
    for node in run._r.findall(qn("w:t")):
        node.set(qn("xml:space"), "preserve")


INLINE_RE = re.compile(r"(\*\*.+?\*\*|`[^`]+`)")


def add_inline(paragraph, text: str, *, size: float = 10.5,
               base_font: str = BODY_FONT, color: RGBColor | None = None) -> None:
    pos = 0
    for match in INLINE_RE.finditer(text):
        if match.start() > pos:
            run = paragraph.add_run(text[pos:match.start()])
            set_run_font(run, base_font, size=size, color=color)
        token = match.group(0)
        if token.startswith("**") and token.endswith("**"):
            run = paragraph.add_run(token[2:-2].replace("`", ""))
            set_run_font(run, base_font, size=size, bold=True, color=color)
        else:
            inner = token[1:-1]
            run = paragraph.add_run(inner)
            set_run_font(run, CODE_FONT, east_asia=CODE_FONT, size=max(size - 1.0, 8.0),
                         color=RGBColor(0x1F, 0x4E, 0x79))
        pos = match.end()
    if pos < len(text):
        run = paragraph.add_run(text[pos:])
        set_run_font(run, base_font, size=size, color=color)


def add_code_block(doc: Document, lines: list[str]) -> None:
    for line in lines:
        paragraph = doc.add_paragraph()
        pf = paragraph.paragraph_format
        pf.space_before = Pt(0)
        pf.space_after = Pt(0)
        pf.line_spacing_rule = WD_LINE_SPACING.EXACTLY
        pf.line_spacing = Pt(8.8)
        pf.left_indent = Cm(0.35)
        pf.right_indent = Cm(0.1)
        set_paragraph_shading(paragraph, "F5F7FA")
        set_paragraph_border(paragraph, left=True, color="C9D5E8")
        run = paragraph.add_run(line if line else " ")
        set_run_font(run, CODE_FONT, east_asia=CODE_FONT, size=7.2)
        preserve_spaces(run)
    spacer = doc.add_paragraph()
    spacer.paragraph_format.space_after = Pt(2)
    spacer.paragraph_format.space_before = Pt(0)


def add_table(doc: Document, rows: list[list[str]]) -> None:
    if not rows:
        return
    columns = max(len(row) for row in rows)
    table = doc.add_table(rows=len(rows), cols=columns)
    table.style = "Table Grid"
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = True
    for r_index, row in enumerate(rows):
        tr = table.rows[r_index]
        if r_index == 0:
            trpr = tr._tr.get_or_add_trPr()
            header = OxmlElement("w:tblHeader")
            trpr.append(header)
        for c_index in range(columns):
            cell = tr.cells[c_index]
            cell.text = ""
            set_cell_margins(cell)
            paragraph = cell.paragraphs[0]
            paragraph.paragraph_format.space_before = Pt(0)
            paragraph.paragraph_format.space_after = Pt(0)
            paragraph.paragraph_format.line_spacing = 1.08
            text = row[c_index] if c_index < len(row) else ""
            add_inline(paragraph, text, size=7.7,
                       color=RGBColor(0x1B, 0x1B, 0x1B))
            if r_index == 0:
                for run in paragraph.runs:
                    run.bold = True
                set_cell_shading(cell, "EAF0FA")
    spacer = doc.add_paragraph()
    spacer.paragraph_format.space_after = Pt(2)
    spacer.paragraph_format.space_before = Pt(0)


def add_figure(doc: Document, image_path: str, caption: str) -> None:
    if not os.path.exists(image_path):
        paragraph = doc.add_paragraph()
        add_inline(paragraph, f"[缺少截图：{caption}]", size=9, color=RGBColor(0xC0, 0x00, 0x00))
        return
    with Image.open(image_path) as img:
        width_px, height_px = img.size
    ratio = height_px / width_px if width_px else 0.3
    width_cm = 14.0
    if ratio > 0.75:
        width_cm = 11.6
    elif ratio > 0.5:
        width_cm = 12.8
    paragraph = doc.add_paragraph()
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    paragraph.paragraph_format.space_before = Pt(3)
    paragraph.paragraph_format.space_after = Pt(0.5)
    paragraph.paragraph_format.keep_with_next = True
    run = paragraph.add_run()
    run.add_picture(image_path, width=Cm(width_cm))
    caption_paragraph = doc.add_paragraph()
    caption_paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    caption_paragraph.paragraph_format.space_before = Pt(0)
    caption_paragraph.paragraph_format.space_after = Pt(4)
    add_inline(caption_paragraph, caption, size=8.5,
               color=RGBColor(0x33, 0x3D, 0x4F))
    for run in caption_paragraph.runs:
        run.bold = False


def add_cover(doc: Document, student_id: str = "________", student_name: str = "________") -> None:
    for _ in range(5):
        p = doc.add_paragraph()
        p.paragraph_format.space_after = Pt(0)
    title = doc.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = title.add_run("分布式文件系统")
    set_run_font(run, HEADING_FONT, size=28, bold=True,
                 color=RGBColor(0x1F, 0x3A, 0x68))
    subtitle = doc.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    subtitle.paragraph_format.space_before = Pt(10)
    run = subtitle.add_run("课程设计实验报告")
    set_run_font(run, HEADING_FONT, size=22, bold=True,
                 color=RGBColor(0x1F, 0x3A, 0x68))
    topic = doc.add_paragraph()
    topic.alignment = WD_ALIGN_PARAGRAPH.CENTER
    topic.paragraph_format.space_before = Pt(18)
    run = topic.add_run("所选题目：（六）分布式文件系统    难度：中（★★☆）")
    set_run_font(run, BODY_FONT, size=13, color=RGBColor(0x33, 0x3D, 0x4F))
    for _ in range(4):
        doc.add_paragraph()
    info_lines = [
        ("课程名称", "分布式系统"),
        ("实现语言", "Python 3.10+（仅标准库）"),
        ("学号", student_id),
        ("姓名", student_name),
        ("班级/专业", "________________"),
        ("指导教师", "________________"),
        ("完成日期", "2026 年 12 月 20 日"),
    ]
    table = doc.add_table(rows=len(info_lines), cols=2)
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    for index, (label, value) in enumerate(info_lines):
        row = table.rows[index]
        row.cells[0].width = Cm(4.2)
        row.cells[1].width = Cm(8.6)
        for cell_index, text in enumerate((label, value)):
            cell = row.cells[cell_index]
            cell.text = ""
            paragraph = cell.paragraphs[0]
            paragraph.paragraph_format.space_before = Pt(4)
            paragraph.paragraph_format.space_after = Pt(4)
            run = paragraph.add_run(text)
            if cell_index == 0:
                paragraph.alignment = WD_ALIGN_PARAGRAPH.RIGHT
                set_run_font(run, HEADING_FONT, size=12, bold=True)
            else:
                set_run_font(run, BODY_FONT, size=12)
    page_break = doc.add_paragraph()
    page_break.add_run().add_break(WD_BREAK.PAGE)


def parse_html_escape(text: str) -> str:
    return (text.replace("&lt;", "<").replace("&gt;", ">")
            .replace("&amp;", "&").replace("&quot;", '"'))


def configure_styles(doc: Document) -> None:
    normal = doc.styles["Normal"]
    normal.font.name = BODY_FONT
    normal.font.size = Pt(10.0)
    normal._element.rPr.rFonts.set(qn("w:eastAsia"), BODY_FONT)
    normal.paragraph_format.line_spacing = 1.15
    normal.paragraph_format.space_after = Pt(1.5)
    for style_name, size, before, after, color in (
        ("Heading 1", 14.0, 8, 4, RGBColor(0x1F, 0x3A, 0x68)),
        ("Heading 2", 11.8, 6, 3, RGBColor(0x1F, 0x3A, 0x68)),
        ("Heading 3", 10.5, 5, 2, RGBColor(0x20, 0x20, 0x20)),
    ):
        style = doc.styles[style_name]
        style.font.name = HEADING_FONT
        style.font.size = Pt(size)
        style.font.bold = True
        style.font.color.rgb = color
        style._element.rPr.rFonts.set(qn("w:eastAsia"), HEADING_FONT)
        style.paragraph_format.space_before = Pt(before)
        style.paragraph_format.space_after = Pt(after)
        style.paragraph_format.keep_with_next = True
        style.paragraph_format.line_spacing = 1.1
    for name in ("List Bullet", "List Bullet 2", "List Bullet 3"):
        if name in doc.styles:
            style = doc.styles[name]
            style.font.name = BODY_FONT
            style.font.size = Pt(10.0)
            style._element.rPr.rFonts.set(qn("w:eastAsia"), BODY_FONT)
            style.paragraph_format.space_after = Pt(1.5)
            style.paragraph_format.line_spacing = 1.15


def add_page_setup(doc: Document) -> None:
    section = doc.sections[0]
    section.page_width = Cm(21.0)
    section.page_height = Cm(29.7)
    section.top_margin = Cm(1.8)
    section.bottom_margin = Cm(1.8)
    section.left_margin = Cm(1.9)
    section.right_margin = Cm(1.9)
    section.header_distance = Cm(0.9)
    section.footer_distance = Cm(0.9)

    header = section.header
    hp = header.paragraphs[0]
    hp.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    hr = hp.add_run("分布式文件系统课程设计实验报告")
    set_run_font(hr, BODY_FONT, size=8.5, color=RGBColor(0x80, 0x88, 0x98))
    set_paragraph_border(hp, bottom=True, color="D0D7E5")

    footer = section.footer
    fp = footer.paragraphs[0]
    fp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r1 = fp.add_run("第 ")
    set_run_font(r1, BODY_FONT, size=9)
    add_field(fp, "PAGE")
    r2 = fp.add_run(" 页 / 共 ")
    set_run_font(r2, BODY_FONT, size=9)
    add_field(fp, "NUMPAGES")
    r3 = fp.add_run(" 页")
    set_run_font(r3, BODY_FONT, size=9)


def join_paragraph_lines(lines: list[str]) -> str:
    result = ""
    for line in lines:
        if not result:
            result = line
            continue
        if re.search(r"[\u4e00-\u9fff]$", result) and re.match(r"[\u4e00-\u9fff]", line):
            result += line
        elif result.endswith("`") or line.startswith("`"):
            result += line
        else:
            result += line
    return result


def convert_markdown(md_path: str, output_path: str, student_id: str = "________", student_name: str = "________") -> None:
    with open(md_path, "r", encoding="utf-8") as fh:
        lines = fh.read().splitlines()

    doc = Document()
    configure_styles(doc)
    add_page_setup(doc)
    add_cover(doc, student_id=student_id, student_name=student_name)
    base_dir = os.path.dirname(md_path)

    index = 0
    total = len(lines)
    first_heading_skipped = False
    while index < total:
        raw = lines[index]
        line = raw.rstrip()
        stripped = line.strip()

        if not stripped:
            index += 1
            continue

        # fenced code block
        if stripped.startswith("```"):
            code_lines: list[str] = []
            index += 1
            while index < total and not lines[index].strip().startswith("```"):
                code_lines.append(lines[index].rstrip("\n"))
                index += 1
            index += 1  # skip closing fence
            add_code_block(doc, code_lines)
            continue

        # top-level title (cover already has it)
        if stripped.startswith("# ") and not first_heading_skipped:
            first_heading_skipped = True
            index += 1
            continue

        if stripped.startswith("### "):
            text = stripped[4:].strip()
            paragraph = doc.add_paragraph(style="Heading 2")
            add_inline(paragraph, text, size=11.8, base_font=HEADING_FONT,
                       color=RGBColor(0x1F, 0x3A, 0x68))
            index += 1
            continue
        if stripped.startswith("## "):
            text = stripped[3:].strip()
            paragraph = doc.add_paragraph(style="Heading 1")
            add_inline(paragraph, text, size=14.0, base_font=HEADING_FONT,
                       color=RGBColor(0x1F, 0x3A, 0x68))
            index += 1
            continue
        if stripped.startswith("# "):
            text = stripped[2:].strip()
            paragraph = doc.add_paragraph(style="Heading 1")
            add_inline(paragraph, text, size=14.0, base_font=HEADING_FONT,
                       color=RGBColor(0x1F, 0x3A, 0x68))
            index += 1
            continue

        # blockquotes (consecutive)
        if stripped.startswith(">"):
            quote_lines = []
            while index < total and lines[index].strip().startswith(">"):
                text = lines[index].strip()[1:].strip()
                if text and not text.startswith("说明：本报告按课程 PDF"):
                    quote_lines.append(text)
                index += 1
            for text in quote_lines:
                paragraph = doc.add_paragraph()
                paragraph.paragraph_format.left_indent = Cm(0.45)
                paragraph.paragraph_format.space_after = Pt(2)
                paragraph.paragraph_format.line_spacing = 1.15
                set_paragraph_shading(paragraph, "F3F6FB")
                set_paragraph_border(paragraph, left=True, color="7EA1D8")
                add_inline(paragraph, text, size=9.0,
                           color=RGBColor(0x33, 0x44, 0x5C))
            continue

        # horizontal rule
        if re.match(r"^-{3,}$", stripped):
            paragraph = doc.add_paragraph()
            paragraph.paragraph_format.space_before = Pt(2)
            paragraph.paragraph_format.space_after = Pt(2)
            set_paragraph_border(paragraph, bottom=True, color="D5DCE8")
            index += 1
            continue

        # markdown image
        image_match = re.match(r"^!\[(.*?)\]\((.*?)\)\s*$", stripped)
        if image_match:
            caption = parse_html_escape(image_match.group(1))
            rel_path = image_match.group(2)
            image_path = rel_path if os.path.isabs(rel_path) else os.path.join(base_dir, rel_path)
            add_figure(doc, image_path, caption)
            index += 1
            continue

        # table
        if stripped.startswith("|") and "|" in stripped[1:]:
            table_lines: list[str] = []
            while index < total and lines[index].strip().startswith("|"):
                table_lines.append(lines[index].strip())
                index += 1
            rows: list[list[str]] = []
            for table_line in table_lines:
                if re.match(r"^\|?[\s:|-]+\|?$", table_line) and "-" in table_line:
                    continue
                cells = [cell.strip() for cell in table_line.strip("|").split("|")]
                rows.append([parse_html_escape(cell) for cell in cells])
            if rows:
                add_table(doc, rows)
            continue

        # bullets
        bullet_match = re.match(r"^(\s*)-\s+(.*)$", line)
        if bullet_match:
            indent = len(bullet_match.group(1).expandtabs(4))
            text_lines = [bullet_match.group(2).strip()]
            index += 1
            while index < total:
                nxt = lines[index]
                if not nxt.strip():
                    break
                if not nxt[:1].isspace():
                    break
                nxt_stripped = nxt.strip()
                if (nxt_stripped.startswith(("#", "```", ">", "|", "- ", "!["))
                        or re.match(r"^\d+\.\s+", nxt_stripped)):
                    break
                text_lines.append(nxt_stripped)
                index += 1
            text = join_paragraph_lines(text_lines)
            level = min(indent // 2, 2)
            style_name = "List Bullet" if level == 0 else f"List Bullet {level + 1}"
            if style_name not in doc.styles:
                style_name = "List Bullet"
            paragraph = doc.add_paragraph(style=style_name)
            if level:
                paragraph.paragraph_format.left_indent = Cm(0.65 + 0.55 * level)
            add_inline(paragraph, text, size=10.0)
            continue

        # numbered list
        num_match = re.match(r"^(\s*)(\d+)\.\s+(.*)$", line)
        if num_match:
            indent = len(num_match.group(1).expandtabs(4))
            text = f"{num_match.group(2)}. {num_match.group(3).strip()}"
            paragraph = doc.add_paragraph()
            paragraph.paragraph_format.left_indent = Cm(0.65 + (indent // 2) * 0.4)
            paragraph.paragraph_format.first_line_indent = Cm(-0.45)
            add_inline(paragraph, text, size=10.0)
            index += 1
            continue

        # regular paragraph: collect continuation lines
        paragraph_lines = [stripped]
        index += 1
        while index < total:
            nxt = lines[index]
            nxt_stripped = nxt.strip()
            if not nxt_stripped:
                break
            if (nxt_stripped.startswith(("#", "```", ">", "|", "- ", "!["))
                    or re.match(r"^\d+\.\s+", nxt_stripped)
                    or re.match(r"^-{3,}$", nxt_stripped)):
                break
            paragraph_lines.append(nxt_stripped)
            index += 1
        text = join_paragraph_lines(paragraph_lines)
        paragraph = doc.add_paragraph()
        paragraph.paragraph_format.space_after = Pt(2)
        add_inline(paragraph, text, size=10.0)

    doc.save(output_path)


def main() -> int:
    parser = argparse.ArgumentParser(description="Build DFS Word report")
    parser.add_argument("--student-id", default="________", help="cover student id")
    parser.add_argument("--name", default="________", help="cover student name")
    args = parser.parse_args()
    convert_markdown(REPORT_MD, OUTPUT_DOCX, student_id=args.student_id, student_name=args.name)
    print(f"generated: {OUTPUT_DOCX}")
    print(f"size: {os.path.getsize(OUTPUT_DOCX):,} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
