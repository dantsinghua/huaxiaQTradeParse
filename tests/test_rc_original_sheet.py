"""只用合成工作簿核对附注列、资源上限和原子发布。"""
import tempfile
import unittest
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts import run_spot_bond_batch as batch
from scripts.batch_checkpoint import ReportRows


class OriginalSheetTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.src = Path(temp.name) / 'source.xlsx'
        self.dest = Path(temp.name) / 'dest.xlsx'

    def make_book(self, target='worksheets/sheet1.xml', prefix=''):
        ns = batch.NS
        with zipfile.ZipFile(self.src, 'w', zipfile.ZIP_DEFLATED) as book:
            book.writestr('xl/workbook.xml', f'<workbook xmlns="{ns}" xmlns:r="{batch.RNS}">'
                          '<sheets><sheet name="S" r:id="r1"/><sheet name="T" r:id="r2"/></sheets></workbook>')
            book.writestr('xl/_rels/workbook.xml.rels', f'<Relationships><Relationship Id="r1" Target="{target}"/>'
                          '<Relationship Id="r2" Target="worksheets/sheet2.xml"/></Relationships>')
            decl = 'xmlns' + (':' + prefix[:-1] if prefix else '')
            sheet = (f'<@worksheet {decl}="{ns}" xmlns:extra="urn:hx:opaque">'
                     '<@dimension ref="A1:E7"/><@sheetData>'
                     '<@row r="2" ht="27" spans="1:5"><@c r="E2" s="1"><@f>3+4</@f><@v>7</@v></@c></@row>'
                     '<@row r="7"><@c r="B7" t="inlineStr"><@is><@t>A&amp;B</@t></@is></@c></@row>'
                     '</@sheetData><@mergeCells><@mergeCell ref="B7:C7"/></@mergeCells>'
                     '<@extLst><@ext uri="urn:hx"><extra:tag attr="&quot;"/></@ext></@extLst></@worksheet>')
            book.writestr('xl/worksheets/sheet1.xml', sheet.replace('@', prefix))
            book.writestr('xl/worksheets/sheet2.xml', f'<worksheet xmlns="{ns}"><sheetData/></worksheet>')
            book.writestr('xl/media/blob.bin', bytes(range(256)) * 4096)

    def test_original_semantics_and_missing_rows(self):
        self.make_book()
        with tempfile.TemporaryFile() as fp:
            rows = ReportRows(fp)
            for n in range(4):
                rows.append({'message_id': f'm{n}', 'result_json': '片' * 32000 if n == 1 else {'ok': n},
                             'primary_intent': 'A&B\x02<测试>'})
            info = batch._append_results_to_original_workbook(
                self.src, self.dest, {('S', 2): [0], ('S', 4): [1], ('S', 9): [2, 3]}, rows)
        self.assertEqual(info['appended_cells'], 39)
        with zipfile.ZipFile(self.src) as before, zipfile.ZipFile(self.dest) as after:
            self.assertIsNone(after.testzip())
            for name in before.namelist():
                if name != 'xl/worksheets/sheet1.xml':
                    self.assertEqual(before.read(name), after.read(name))
            sheet = ET.fromstring(after.read('xl/worksheets/sheet1.xml'))
        ns = '{' + batch.NS + '}'
        data = sheet.find(ns + 'sheetData')
        self.assertEqual([r.get('r') for r in data], ['1', '2', '4', '7', '9'])
        self.assertEqual(sheet.find(ns + 'dimension').get('ref'), 'A1:R9')
        self.assertEqual(sheet.find('.//' + ns + 'mergeCell').get('ref'), 'B7:C7')
        self.assertEqual(sheet.find('.//{urn:hx:opaque}tag').get('attr'), '"')
        self.assertEqual(data[1].get('ht'), '27')
        self.assertNotIn('spans', data[1].attrib)
        cells = {c.get('r'): c for c in data.iter(ns + 'c')}
        self.assertEqual(cells['E2'].get('s'), '1')
        self.assertEqual(cells['E2'].findtext(ns + 'f'), '3+4')
        self.assertEqual(cells['B7'].findtext('.//' + ns + 't'), 'A&B')
        self.assertEqual(cells['G2'].findtext('.//' + ns + 't'), 'A&B <测试>')
        self.assertEqual(cells['R2'].findtext('.//' + ns + 't'), '{"ok": 0}')
        self.assertEqual(cells['F9'].findtext('.//' + ns + 't'), '(1) m2\n---\n(2) m3')
        self.assertEqual(cells['R4'].findtext('.//' + ns + 't'), '片' * batch.CELL_CHAR_LIMIT + '...(详见逐消息解析结果表)')

    def test_absolute_target_and_prefixed_names(self):
        self.make_book('/xl/worksheets/sheet1.xml', 'x:')
        info = batch._append_results_to_original_workbook(self.src, self.dest, {('S', 3): [{'message_id': 'm'}]})
        self.assertEqual(info['appended_cells'], 13)
        with zipfile.ZipFile(self.dest) as book:
            sheet = ET.fromstring(book.read('xl/worksheets/sheet1.xml'))
        self.assertEqual(sheet.findtext(f'.//{{{batch.NS}}}c[@r="F3"]//{{{batch.NS}}}t'), 'm')

    def test_first_row_keeps_both_label_and_value_once(self):
        self.make_book()
        batch._append_results_to_original_workbook(self.src, self.dest, {('S', 1): [{'message_id': 'm1'}]})
        with zipfile.ZipFile(self.dest) as book:
            sheet = ET.fromstring(book.read('xl/worksheets/sheet1.xml'))
        values = sheet.findall(f'.//{{{batch.NS}}}c[@r="F1"]//{{{batch.NS}}}t')
        self.assertEqual([x.text for x in values], ['解析｜消息ID\nm1'])

    def test_bad_target_row_does_not_replace_prior_output_or_source(self):
        self.make_book()
        self.dest.write_bytes(b'previous')
        original = self.src.read_bytes()
        with self.assertRaisesRegex(ValueError, 'XLSX_ANNOTATION_OUT_OF_RANGE'):
            batch._append_results_to_original_workbook(self.src, self.dest, {('S', 1048577): [{}]})
        with self.assertRaisesRegex(ValueError, 'ORIGINAL_WORKBOOK_IS_DESTINATION'):
            batch._append_results_to_original_workbook(self.src, self.src, {('S', 2): [{}]})
        self.assertEqual(self.src.read_bytes(), original)
        self.assertEqual(self.dest.read_bytes(), b'previous')

    def test_streams_members_and_never_materializes_sheet_xml(self):
        self.make_book()
        read = zipfile.ZipFile.read

        def bounded(archive, name, *args, **kwargs):
            if name not in ('xl/workbook.xml', 'xl/_rels/workbook.xml.rels'):
                raise AssertionError('WHOLE_MEMBER_READ')
            return read(archive, name, *args, **kwargs)

        with patch.object(zipfile.ZipFile, 'read', bounded):
            batch._append_results_to_original_workbook(self.src, self.dest, {('S', 7): [{}]})

    def test_abort_preserves_prior_workbook(self):
        self.make_book()
        self.dest.write_bytes(b'previous')
        with patch.object(batch, 'verify_xlsx', side_effect=ValueError('INVALID_OUTPUT')):
            with self.assertRaisesRegex(ValueError, 'INVALID_OUTPUT'):
                batch._append_results_to_original_workbook(self.src, self.dest, {('S', 1): [{}]})
        self.assertEqual(self.dest.read_bytes(), b'previous')
        self.assertEqual(set(self.src.parent.iterdir()), {self.src, self.dest})
