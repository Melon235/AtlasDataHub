"""Reproducible UTF-8 and packaged office records generated without office software."""

from io import BytesIO
from xml.sax.saxutils import escape
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


def _package(files: dict[str, str]) -> bytes:
    out = BytesIO()
    with ZipFile(out, "w") as archive:
        for path, content in files.items():
            info = ZipInfo(path, (2020, 1, 1, 0, 0, 0))
            archive.writestr(info, content.encode(), compress_type=ZIP_DEFLATED)
    return out.getvalue()


REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"


def _rels(entries: list[tuple[str, str]]) -> str:
    return (
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        + "".join(
            f'<Relationship Id="rId{i}" Type="{REL}/{kind}" Target="{path}"/>'
            for i, (kind, path) in enumerate(entries, 1)
        )
        + "</Relationships>"
    )


def _types(parts: dict[str, str]) -> str:
    return (
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/>'
        + "".join(
            f'<Override PartName="/{path}" ContentType="application/vnd.openxmlformats-officedocument.{kind}+xml"/>'
            for path, kind in parts.items()
        )
        + "</Types>"
    )


def word(title: str, paragraphs: list[str], rows: list[list[str]]) -> bytes:
    ns = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"

    def p(s: str, style: str = "") -> str:
        settings = f'<w:pPr><w:pStyle w:val="{style}"/></w:pPr>' if style else ""
        return f"<w:p>{settings}<w:r><w:t>{escape(s)}</w:t></w:r></w:p>"

    body = (
        p(title, "Heading1") + "".join(p(s) for s in paragraphs) + p("现行指标核算表", "Heading2")
    )
    body += (
        "<w:tbl>"
        + "".join(
            "<w:tr>" + "".join("<w:tc>" + p(cell) + "</w:tc>" for cell in row) + "</w:tr>"
            for row in rows
        )
        + "</w:tbl>"
    )
    return _package(
        {
            "[Content_Types].xml": _types(
                {
                    "word/document.xml": "wordprocessingml.document.main",
                    "word/styles.xml": "wordprocessingml.styles",
                }
            ),
            "_rels/.rels": _rels([("officeDocument", "word/document.xml")]),
            "word/document.xml": f'<w:document xmlns:w="{ns}"><w:body>{body}<w:sectPr/></w:body></w:document>',
            "word/_rels/document.xml.rels": _rels([("styles", "styles.xml")]),
            "word/styles.xml": f'<w:styles xmlns:w="{ns}">'
            + "".join(
                f'<w:style w:type="paragraph" w:styleId="Heading{i}"><w:name w:val="heading {i}"/><w:pPr><w:outlineLvl w:val="{i - 1}"/></w:pPr></w:style>'
                for i in (1, 2)
            )
            + "</w:styles>",
        }
    )


def workbook(title: str, paragraphs: list[str], rows: list[list[str]]) -> bytes:
    ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    sheets = ["核算口径", "复核底稿"]
    parts = {
        "xl/workbook.xml": "spreadsheetml.sheet.main",
        "xl/sharedStrings.xml": "spreadsheetml.sharedStrings",
    }
    strings: list[str] = []
    files = {
        "_rels/.rels": _rels([("officeDocument", "xl/workbook.xml")]),
        "xl/workbook.xml": f'<workbook xmlns="{ns}" xmlns:r="{REL}"><sheets>'
        + "".join(
            f'<sheet name="{s}" sheetId="{i}" r:id="rId{i}"/>' for i, s in enumerate(sheets, 1)
        )
        + "</sheets></workbook>",
        "xl/_rels/workbook.xml.rels": _rels(
            [("worksheet", f"worksheets/sheet{i}.xml") for i in (1, 2)]
            + [("sharedStrings", "sharedStrings.xml")]
        ),
    }
    for i, grid in enumerate(
        (
            rows,
            [
                ["审核项目", "执行说明", "控制阈值"],
                *[[title, s, "5"] for s in paragraphs],
                ["抽检数量", "季度汇总", "=SUM(C2:C3)"],
            ],
        ),
        1,
    ):
        path = f"xl/worksheets/sheet{i}.xml"
        parts[path] = "spreadsheetml.worksheet"
        data = []
        for j, row in enumerate(grid, 1):
            cells = []
            for k, s in enumerate(row):
                ref = chr(65 + k) + str(j)
                if s.startswith("="):
                    cells.append(f'<c r="{ref}"><f>{escape(s[1:])}</f><v>10</v></c>')
                elif s.isdecimal():
                    cells.append(f'<c r="{ref}"><v>{s}</v></c>')
                else:
                    strings.append(s)
                    cells.append(f'<c r="{ref}" t="s"><v>{len(strings) - 1}</v></c>')
            data.append(f'<row r="{j}">' + "".join(cells) + "</row>")
        files[path] = (
            f'<worksheet xmlns="{ns}"><sheetData>' + "".join(data) + "</sheetData></worksheet>"
        )
    files["xl/sharedStrings.xml"] = (
        f'<sst xmlns="{ns}">' + "".join(f"<si><t>{escape(s)}</t></si>" for s in strings) + "</sst>"
    )
    files["[Content_Types].xml"] = _types(parts)
    return _package(files)


def pdf(pages: list[list[str]]) -> bytes:
    """Two-byte character codes with a Unicode map and explicit page/content objects."""
    chars = sorted(set("".join(s for page in pages for s in page)))
    objects: list[bytes] = []

    def obj(s: str) -> None:
        objects.append(s.encode("ascii"))

    def stream(s: str) -> None:
        obj(f"<< /Length {len(s)} >>\nstream\n{s}\nendstream")

    obj("<< /Type /Catalog /Pages 2 0 R >>")
    obj(
        "<< /Type /Pages /Kids ["
        + " ".join(f"{6 + 2 * i} 0 R" for i in range(len(pages)))
        + f"] /Count {len(pages)} >>"
    )
    obj(
        "<< /Type /Font /Subtype /Type0 /BaseFont /STSong-Light /Encoding /UniGB-UCS2-H /DescendantFonts [4 0 R] /ToUnicode 5 0 R >>"
    )
    obj(
        "<< /Type /Font /Subtype /CIDFontType0 /BaseFont /STSong-Light /CIDSystemInfo << /Registry (Adobe) /Ordering (GB1) /Supplement 4 >> >>"
    )
    cmap = "/CIDInit /ProcSet findresource begin\n12 dict begin\nbegincmap\n/CIDSystemInfo << /Registry (Adobe) /Ordering (UCS) /Supplement 0 >> def\n/CMapName /AtlasUnicode def\n/CMapType 2 def\n1 begincodespacerange\n<0000> <FFFF>\nendcodespacerange\n"
    for start in range(0, len(chars), 100):
        group = chars[start : start + 100]
        cmap += (
            f"{len(group)} beginbfchar\n"
            + "".join(f"<{ord(c):04X}> <{ord(c):04X}>\n" for c in group)
            + "endbfchar\n"
        )
    stream(cmap + "endcmap CMapName currentdict /CMap defineresource pop end end")
    for i, lines in enumerate(pages):
        width = max(900, 48 + 10 * max(map(len, lines)))
        obj(
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {width} 842] /Resources << /Font << /F1 3 0 R >> >> /Contents {7 + 2 * i} 0 R >>"
        )
        stream(
            "BT /F1 10 Tf 16 TL 24 800 Td\n"
            + "\nT*\n".join(f"<{s.encode('utf-16-be').hex().upper()}> Tj" for s in lines)
            + "\nET"
        )
    data = bytearray(b"%PDF-1.4\n")
    offsets = []
    for idx, b in enumerate(objects, 1):
        offsets.append(len(data))
        data.extend(f"{idx} 0 obj\n".encode() + b + b"\nendobj\n")
    pos = len(data)
    data.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode())
    for n in offsets:
        data.extend(f"{n:010} 00000 n \n".encode())
    data.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{pos}\n%%EOF\n".encode()
    )
    return bytes(data)
