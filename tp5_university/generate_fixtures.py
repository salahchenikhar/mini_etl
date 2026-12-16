"""Regenerate the self-contained TP 5 Excel workbook using only the standard library."""
from __future__ import annotations

from pathlib import Path
from xml.sax.saxutils import escape
from zipfile import ZIP_DEFLATED, ZipFile


ROOT = Path(__file__).resolve().parent
SHEETS = {
    "Etudiants": [
        ["student_code", "lastname", "firstname", "birth_date", "gender"],
        ["ECO001", "FALL", "Awa", "2004-01-19", "F"],
        ["ECO002", "SARR", "Cheikh", "2003-08-22", "M"],
    ],
    "Notes": [
        ["student_code", "module_code", "grade", "exam_date", "academic_year", "semester", "session_name"],
        ["ECO001", "ECO-M101", "12,5", "2025-01-15", "2024-2025", "S1", "Normale"],
        ["ECO001", "ECO-M102", "9,5", "2025-05-20", "2024-2025", "S1", "Normale"],
        ["ECO002", "ECO-M101", "16,0", "2025-01-15", "2024-2025", "S1", "Normale"],
        ["ECO002", "ECO-M102", "8,0", "2025-05-20", "2024-2025", "S1", "Normale"],
    ],
    "Enseignants": [
        ["teacher_code", "lastname", "firstname", "department_code", "hire_date"],
        ["TECO01", "FALL", "Moussa", "ECO", "2018-09-01"],
        ["TECO02", "SOW", "Khadija", "ECO", "2020-01-10"],
    ],
    "Modules": [
        ["module_code", "module_name", "department_code", "credits", "teacher_code"],
        ["ECO-M101", "Microéconomie", "ECO", "2", "TECO01"],
        ["ECO-M102", "Statistiques économiques", "ECO", "3", "TECO02"],
    ],
}


def column_name(number: int) -> str:
    result = ""
    while number:
        number, remainder = divmod(number - 1, 26)
        result = chr(65 + remainder) + result
    return result


def worksheet_xml(rows: list[list[str]]) -> str:
    rendered = []
    for row_number, row in enumerate(rows, 1):
        cells = []
        for column_number, value in enumerate(row, 1):
            address = f"{column_name(column_number)}{row_number}"
            cells.append(f'<c r="{address}" t="inlineStr"><is><t xml:space="preserve">{escape(str(value))}</t></is></c>')
        rendered.append(f'<row r="{row_number}">{"".join(cells)}</row>')
    return ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            f'<sheetData>{"".join(rendered)}</sheetData></worksheet>')


def main() -> None:
    output = ROOT / "economie.xlsx"
    content_types = ['<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>',
                     '<Default Extension="xml" ContentType="application/xml"/>',
                     '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>']
    workbook_sheets = []
    workbook_rels = []
    for index, name in enumerate(SHEETS, 1):
        content_types.append(f'<Override PartName="/xl/worksheets/sheet{index}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>')
        workbook_sheets.append(f'<sheet name="{escape(name)}" sheetId="{index}" r:id="rId{index}"/>')
        workbook_rels.append(f'<Relationship Id="rId{index}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{index}.xml"/>')
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", '<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">' + "".join(content_types) + "</Types>")
        archive.writestr("_rels/.rels", '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>')
        archive.writestr("xl/workbook.xml", '<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>' + "".join(workbook_sheets) + "</sheets></workbook>")
        archive.writestr("xl/_rels/workbook.xml.rels", '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">' + "".join(workbook_rels) + "</Relationships>")
        for index, rows in enumerate(SHEETS.values(), 1):
            archive.writestr(f"xl/worksheets/sheet{index}.xml", worksheet_xml(rows))
    print(output)


if __name__ == "__main__":
    main()
