#!/usr/bin/env python3
"""Export evidence snapshots to XLSX without network or model execution.

Uses the standard Office Open XML format and the Python standard library.
All summary values are imported evidence snapshots, not spreadsheet calculations.
"""
import argparse
import ast
import copy
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import zipfile
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape, quoteattr

ROOT = Path(__file__).resolve().parents[1]
NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
RNS = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
PN = 'http://schemas.openxmlformats.org/package/2006/relationships'
KIND = {'REPO_QUOTE':'回购报价', 'REPO_ELEMENTS':'单条询价要素', 'COLLATERAL_REQUEST':'对券请求',
        'COLLATERAL_RESULT':'对券结果', 'BOND_LIST':'债券清单', 'CHAT':'闲聊'}
STATUS = {'success':'标准答案有识别结果', 'direction_unresolved':'原文方向无法判定', 'unsupported':'范围外／输入不支持', 'parse_error':'预期解析错误'}
SAMPLE = {'original':'原始样本','expanded':'扩展样本','synthetic_image':'合成图片'}
LABEL = {
    'funding_direction':'借／出', 'huaxia_repo_direction':'华夏视角正／逆回购', 'direction_subject':'方向表达主体',
    'direction_evidence':'方向原文依据', 'quote_party_raw':'报价主体原文', 'our_account_raw':'本方户原文',
    'counterparty_institution_raw':'对手机构原文', 'counterparty_account_raw':'对手方户原文',
    'our_trader_raw':'本方交易员原文', 'counterparty_trader_raw':'对手交易员原文',
    'tenor':'固定期限', 'tenor_options':'备选期限', 'tenor_min':'期限下限', 'tenor_max':'期限上限',
    'amount_wan':'金额（万元）', 'amount_parts_wan':'明示分笔金额（万元）',
    'amount_min_wan':'金额下限（万元）', 'amount_max_wan':'金额上限（万元）', 'min_ticket_wan':'单笔最低金额（万元）',
    'rate_pct':'利率（%）', 'pricing_conditions':'条件定价（另表明细）', 'collateral_types':'可押券种',
    'rating_requirement_raw':'评级要求原文', 'issuer_requirements_raw':'发行人要求原文',
    'account_requirements_raw':'账户类型要求原文', 'counterparty_requirements_raw':'对手限制原文',
    'custody_market':'托管／市场要求', 'tags':'标签', 'other_requirements_raw':'其他要求原文',
    'bond_items':'债券明细（另表）', 'request_kind':'请求／咨询类型', 'borrower_account_raw':'借入账户原文',
    'lender_account_raw':'借出账户原文', 'account_type_raw':'账户类型原文', 'counterparty_grade_raw':'对手等级原文',
    'bond_code':'标准券码（文本）', 'market':'交易市场', 'bond_name_raw':'债券简称原文',
    'eligibility':'是否通过', 'discount_raw':'折扣原文', 'discount_ratio':'折算率（百分比显示）',
    'face_amount_wan':'券面金额（万元）', 'quantity':'其他数量', 'quantity_unit':'数量单位',
    'discounted_amount_wan':'原文明示折后金额（万元）', 'rating':'评级', 'perpetual_flag':'是否永续', 'reason_raw':'结果原因原文',
    'amount_lt_wan':'金额严格小于（万元）', 'amount_gte_wan':'金额大于等于（万元）',
    'add_bp':'加点（bp）', 'condition_raw':'定价条件原文', 'evidence_text':'分项原文依据',
}
BASE = [('case_id','用例编号'),('item_no','分项序号'),('result_basis','结果性质'),('sample_type','样本类型'),
        ('intent_name','业务类别'),('kind','意图代码'),('expected_status','标准答案状态'),
        ('message_direction','本方发送／接收'),('sender_institution','发送方机构'),
        ('source_sheet','源工作表'),('source_cell','源单元格'),('raw_text','本条原始语料'),
        ('rendered_text','合成图文字（仅审计）')]
NOTICE = '当前业务解析表为独立标注的标准答案，不是Dify实际输出；真实Dify模型测试、图片识别和性能测试均未执行。'


def read_json(path): return json.loads(Path(path).read_text(encoding='utf-8'))
def read_jsonl(path): return [json.loads(line) for line in Path(path).read_text(encoding='utf-8').splitlines() if line.strip()]
def j(value): return json.dumps(value,ensure_ascii=False,separators=(',',':'))


def scalar(value):
    if value is None or value == [] or value == {}: return None
    if isinstance(value,bool): return '是' if value else '否'
    if isinstance(value,(dict,list)): return j(value)
    return value


def colname(n):
    out=''
    while n:
        n,r=divmod(n-1,26);out=chr(65+r)+out
    return out


_XML_ILLEGAL_CTRL_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f]')


def sanitize_xml_text(value):
    return _XML_ILLEGAL_CTRL_RE.sub(' ', str(value))


def txt(value):
    s=sanitize_xml_text(value)
    if len(s)>32767: raise ValueError('Excel cell limit exceeded; do not truncate source')
    return escape(s).replace('\r','&#13;')


class Workbook:
    def __init__(self,title): self.title=title;self.sheets=[]
    def sheet(self,name,columns,rows,note=NOTICE,source='',freeze=2):
        assert len(name)<=31 and not re.search(r'[\\/*?:\[\]]',name)
        assert name not in {s['name'] for s in self.sheets}
        self.sheets.append({'name':name,'columns':columns,'rows':rows,'note':note,'source':source,'freeze':min(freeze,max(0,len(columns)-1))})
    def _cell(self,ref,value,style):
        if value is None:return f'<c r="{ref}" s="{style}"/>'
        if isinstance(value,(int,float)) and not isinstance(value,bool):
            if not math.isfinite(value): raise ValueError('Nonfinite cell')
            return f'<c r="{ref}" s="{style}" t="n"><v>{repr(value)}</v></c>'
        return f'<c r="{ref}" s="{style}" t="inlineStr"><is><t xml:space="preserve">{txt(value)}</t></is></c>'
    def _write_sheet_xml(self, sheet, write):
        columns, rows = sheet['columns'], sheet['rows']
        n = len(columns)
        last = max(4, len(rows) + 4)
        col_refs = [colname(c) for c in range(1, n + 1)]
        pane = f'<pane xSplit="{sheet["freeze"]}" ySplit="4" topLeftCell="{colname(sheet["freeze"]+1)}5" activePane="bottomRight" state="frozen"/>'
        write(
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><worksheet xmlns="{NS}" xmlns:r="{RNS}">'
            f'<dimension ref="A1:{colname(n)}{last}"/><sheetViews><sheetView workbookViewId="0" showGridLines="0">{pane}'
            '<selection pane="bottomRight" activeCell="A5" sqref="A5"/></sheetView></sheetViews>'
            '<sheetFormatPr defaultRowHeight="24"/><cols>'
        )
        for index, (key, label) in enumerate(columns, 1):
            if key in ('raw_text', 'rendered_text', 'expected_json', 'actual_json', 'annotation_note', 'reason', 'detail', 'source', 'evidence', 'requirement', 'scope', 'description', 'result_note'):
                width = 70
            elif key.endswith('_raw') or key in ('pricing_conditions', 'direction_evidence', 'evidence_text'):
                width = 32
            elif key in ('case_id', 'parent_case_id', 'message_id'):
                width = 34
            elif key in ('test_id', 'test_method', 'code_sha256', 'sha256'):
                width = 42
            elif key in ('item_no', 'bond_no', 'part_no', 'condition_no'):
                width = 10
            elif key in ('source_sheet', 'title', 'status', 'expected_status', 'result_basis'):
                width = 26
            else:
                width = max(14, min(28, len(label) * 1.5))
            write(f'<col min="{index}" max="{index}" width="{width}" customWidth="1"/>')
        write('</cols><sheetData>')
        for r, value, style, height in [(1, self.title + '｜' + sheet['name'], 1, 30), (2, sheet['note'], 2, 40), (3, sheet['source'], 3, 28)]:
            write(f'<row r="{r}" ht="{height}" customHeight="1">' + self._cell('A' + str(r), value, style) + '</row>')
        write('<row r="4" ht="42" customHeight="1">' + ''.join(self._cell(col_refs[c] + '4', label + '\n' + key, 4) for c, (key, label) in enumerate(columns)) + '</row>')
        for index, row in enumerate(rows, 5):
            # 每格只执行一次 scalar() 避免重复 json.dumps
            vals = [scalar(row.get(k)) for k, _ in columns]
            long_row = any(len(str(v or '')) > 90 for v in vals)
            base = 5 if index % 2 else 6
            row_parts = [f'<row r="{index}" ht="{72 if long_row else 34}" customHeight="1">']
            idx_str = str(index)
            for c, ((key, _), value) in enumerate(zip(columns, vals)):
                style = base
                if isinstance(value, (int, float)):
                    if key == 'rate_pct':
                        style = 9 if base == 5 else 10
                    elif key == 'discount_ratio':
                        style = 11 if base == 5 else 12
                    else:
                        style = 7 if base == 5 else 8
                elif key in ('bond_code', 'source_cell', 'message_id', 'case_id'):
                    style = 13 if base == 5 else 14
                elif value in ('通过', '已通过固定反例复验', '已通过本地测试'):
                    style = 15
                elif isinstance(value, str) and (value == '未执行' or value.startswith('未执行：')):
                    style = 16
                elif value in ('不通过', '阻塞', '无法连接'):
                    style = 17
                row_parts.append(self._cell(col_refs[c] + idx_str, value, style))
            row_parts.append('</row>')
            write(''.join(row_parts))
        write(
            f'</sheetData><autoFilter ref="A4:{colname(n)}{last}"/>'
            '<mergeCells count="3">' + ''.join(f'<mergeCell ref="A{r}:{colname(n)}{r}"/>' for r in (1, 2, 3)) + '</mergeCells>'
            '<pageMargins left="0.25" right="0.25" top="0.5" bottom="0.5" header="0.2" footer="0.2"/>'
            '<pageSetup paperSize="9" orientation="landscape" fitToWidth="1" fitToHeight="0"/>'
            '<headerFooter><oddFooter>&amp;L华夏理财｜数据快照&amp;R第 &amp;P 页</oddFooter></headerFooter></worksheet>'
        )

    def _sheet_xml(self, sheet):
        parts = []
        self._write_sheet_xml(sheet, parts.append)
        return ''.join(parts)
    def _styles(self):
        fonts='<fonts count="4"><font><sz val="10"/><name val="Arial"/><color rgb="FF263445"/></font><font><b/><sz val="16"/><name val="Arial"/><color rgb="FFFFFFFF"/></font><font><b/><sz val="10"/><name val="Arial"/><color rgb="FFFFFFFF"/></font><font><sz val="10"/><name val="Arial"/><color rgb="FF835000"/></font></fonts>'
        colors=[None,None,'FF17365D','FFFFE8B3','FFF1F5FA','FFEDF7EE','FFFFF4CE','FFFCE8E6']
        fills='<fills count="8"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill>'+''.join(f'<fill><patternFill patternType="solid"><fgColor rgb="{c}"/><bgColor indexed="64"/></patternFill></fill>' for c in colors[2:])+'</fills>'
        borders='<borders count="2"><border><left/><right/><top/><bottom/><diagonal/></border><border><left/><right/><top/><bottom style="hair"><color rgb="FFDCE3EB"/></bottom><diagonal/></border></borders>'
        def xf(font=0,fill=0,num=0,border=1):return f'<xf numFmtId="{num}" fontId="{font}" fillId="{fill}" borderId="{border}" xfId="0" applyAlignment="1" applyNumberFormat="1" applyFill="1"><alignment vertical="top" wrapText="1"/></xf>'
        styles=[xf(border=0),xf(1,2,border=0),xf(3,3,border=0),xf(0,4,border=0),xf(2,2),xf(),xf(fill=4),xf(num=164),xf(fill=4,num=164),xf(num=165),xf(fill=4,num=165),xf(num=166),xf(fill=4,num=166),xf(num=49),xf(fill=4,num=49),xf(fill=5),xf(fill=6),xf(fill=7)]
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><styleSheet xmlns="'+NS+'"><numFmts count="3"><numFmt numFmtId="164" formatCode="#,##0.####"/><numFmt numFmtId="165" formatCode="0.####&quot;%&quot;"/><numFmt numFmtId="166" formatCode="0.00%"/></numFmts>'+fonts+fills+borders+'<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="18">'+''.join(styles)+'</cellXfs><cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>'
    def save(self,path):
        path=Path(path)
        if path.exists():raise FileExistsError(path)
        sheets=''.join(f'<sheet name={quoteattr(s["name"])} sheetId="{i}" r:id="rId{i}"/>' for i,s in enumerate(self.sheets,1))
        workbook=f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook xmlns="{NS}" xmlns:r="{RNS}"><bookViews><workbookView activeTab="0"/></bookViews><sheets>{sheets}</sheets></workbook>'
        relations=''.join(f'<Relationship Id="rId{i}" Type="{RNS}/worksheet" Target="worksheets/sheet{i}.xml"/>' for i in range(1,len(self.sheets)+1))
        relations+=f'<Relationship Id="rId{len(self.sheets)+1}" Type="{RNS}/styles" Target="styles.xml"/>'
        content='<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'+''.join(f'<Override PartName="/xl/worksheets/sheet{i}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>' for i in range(1,len(self.sheets)+1))+'</Types>'
        with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as z:
            z.writestr('[Content_Types].xml',content)
            z.writestr('_rels/.rels',f'<Relationships xmlns="{PN}"><Relationship Id="rId1" Type="{RNS}/officeDocument" Target="xl/workbook.xml"/></Relationships>')
            z.writestr('xl/workbook.xml',workbook)
            z.writestr('xl/_rels/workbook.xml.rels',f'<Relationships xmlns="{PN}">{relations}</Relationships>')
            z.writestr('xl/styles.xml',self._styles())
            for index, sheet in enumerate(self.sheets, 1):
                with z.open(f'xl/worksheets/sheet{index}.xml', 'w') as fp:
                    self._write_sheet_xml(sheet, lambda s, _fp=fp: _fp.write(s.encode('utf-8')))


def field_columns(keys):return [(k,LABEL.get(k,k)) for k in keys]


def common(case,item=None,index=None):
    inp=case['input'];kind=(item or {}).get('kind')
    return {'case_id':case['case_id'],'item_no':index,'result_basis':'标准答案（非Dify实际输出）',
            'sample_type':SAMPLE.get(case['sample_type'],case['sample_type']),'intent_name':KIND.get(kind,kind),
            'kind':kind,'expected_status':STATUS[case['expected']['processing_status']],
            'message_direction':{'sent':'本方发送','received':'本方接收'}.get(inp.get('message_direction')),
            'sender_institution':inp.get('sender_institution'),'source_sheet':case.get('source_sheet'),
            'source_cell':case.get('source_cell'),'raw_text':inp.get('raw_text'),'rendered_text':case.get('rendered_text')}


def validate_file(path,book):
    ns={'s':NS};checked=0
    row_tag = f'{{{NS}}}row'
    f_tag = f'{{{NS}}}f'
    c_tag = f'{{{NS}}}c'
    v_tag = f'{{{NS}}}v'
    is_tag = f'{{{NS}}}is'
    t_tag = f'{{{NS}}}t'
    with zipfile.ZipFile(path) as z:
        assert z.testzip() is None
        for name in z.namelist():
            if name.endswith(('.xml','.rels')) and not name.startswith('xl/worksheets/sheet'):
                ET.fromstring(z.read(name))
        root=ET.fromstring(z.read('xl/workbook.xml'))
        assert [s.attrib['name'] for s in root.find('s:sheets',ns)]==[s['name'] for s in book.sheets]
        for number,sheet in enumerate(book.sheets,1):
            col_refs = [colname(c) for c in range(1, len(sheet['columns']) + 1)]
            row_count = 0
            with z.open(f'xl/worksheets/sheet{number}.xml') as fp:
                for _, elem in ET.iterparse(fp, events=('end',)):
                    if elem.tag == f_tag:
                        raise AssertionError('Unexpected formula')
                    if elem.tag == c_tag and elem.get('t') == 'e':
                        raise AssertionError('Excel error')
                    if elem.tag == row_tag:
                        row_count += 1
                        if row_count >= 5:
                            i = row_count
                            row = sheet['rows'][i - 5]
                            cells = {c.attrib['r']: c for c in elem}
                            idx_str = str(i)
                            for c_idx, (key, _label) in enumerate(sheet['columns']):
                                expected = scalar(row.get(key))
                                cell = cells[col_refs[c_idx] + idx_str]
                                if expected is None:
                                    assert cell.find(v_tag) is None and cell.find(is_tag) is None
                                elif isinstance(expected, (int, float)):
                                    actual = float(cell.find(v_tag).text)
                                    assert math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-12), (sheet['name'], i, key)
                                else:
                                    actual = ''.join(t.text or '' for t in cell.findall(f'.//{t_tag}'))
                                    assert actual == sanitize_xml_text(expected), (sheet['name'], i, key)
                                if key == 'bond_code' and expected is not None:
                                    assert cell.get('t') == 'inlineStr'
                                checked += 1
                        elem.clear()
            assert row_count == len(sheet['rows']) + 4
    rel_file = str(path.relative_to(ROOT)) if path.resolve().is_relative_to(ROOT.resolve()) else path.name
    with path.open('rb') as hfp:
        file_sha = hashlib.file_digest(hfp, 'sha256').hexdigest()
    return {'file':rel_file,'sha256':file_sha,'bytes':path.stat().st_size,
            'sheets':[{'name':s['name'],'data_rows':len(s['rows'])} for s in book.sheets],
            'roundtrip_cells_checked':checked,'formula_cells':0,'excel_error_cells':0,'validation':'passed'}
