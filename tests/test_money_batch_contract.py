"""对资金 Excel 与三种结果视图使用独立的预期。仅包含合成数据。"""
from __future__ import annotations

from io import BytesIO
from unittest import TestCase
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from huaxia.tester_batch_io import template_bytes, import_workbook


EXPECTED = ('发送方','接收方','序号','消息时间','消息内容','意图','交易方向','回购方向','期限','我方报价',
            '我方报量','对方报价','对方报量','成交价格','成交量','本方户','对方户','清算速度',
            '押券要求','债券代码','债券简称','是否可质押','折扣')
NS = '{http://schemas.openxmlformats.org/spreadsheetml/2006/main}'


def money_workbook(rows, mode='gold', headers=None, percent=()):
    """原生单元格类型，独立写入空白工作表与续行。"""
    out = BytesIO()
    with ZipFile(BytesIO(template_bytes(mode, domain='money_market'))) as src, ZipFile(out,'w') as dst:
        path = 'xl/worksheets/sheet1.xml'
        root = ET.fromstring(src.read(path))
        data = root.find(NS + 'sheetData')
        if headers:
            data.clear()
            rows = [headers,*rows]
        for n, fields in enumerate(rows, 1 if headers else 2):
            if not headers:
                fields = (fields[0], None, *fields[1:])
            row = ET.SubElement(data, NS+'row',r=str(n))
            for j, v in enumerate(fields):
                if v is None:
                    continue
                ref = f'{chr(65+j)}{n}'
                c = ET.SubElement(row,NS+'c',r=ref)
                if isinstance(v,str):
                    c.set('t','inlineStr')
                    ET.SubElement(ET.SubElement(c,NS+'is'),NS+'t').text = v
                else:
                    c.set('t','n')
                    ET.SubElement(c,NS+'v').text = str(v)
                if ref in percent:
                    c.set('s','2')
        for f in src.namelist():
            b=src.read(f)
            if f==path:
                b=ET.tostring(root,encoding='utf-8')
            elif f=='xl/styles.xml' and percent:
                styles=ET.fromstring(b)
                xf=styles.find(NS+'cellXfs')
                xf.set('count','3')
                xf[:] = list(xf)[:2]
                ET.SubElement(xf, NS+'xf',numFmtId='10',fontId='0',fillId='0',borderId='0',xfId='0')
                b=ET.tostring(styles,encoding='utf-8')
            dst.writestr(f,b)
    return out.getvalue()


def read(buf,mode='auto'):
    return import_workbook('money.xlsx',buf,mode,domain='money_market')


class MoneyTemplateContract(TestCase):
    def test_canonical_header_and_roundtrip(self):
        from huaxia.money_fields import MONEY_HEADERS, MONEY_KEYS
        self.assertEqual(MONEY_HEADERS,EXPECTED)
        for mode, cols in [('raw',5),('gold',23)]:
            with ZipFile(BytesIO(template_bytes(mode,domain='money_market'))) as book:
                rows=ET.fromstring(book.read('xl/worksheets/sheet1.xml')).find(NS+'sheetData')
                self.assertEqual(len(rows),1)
                self.assertEqual(tuple(c.findtext(NS+'is/'+NS+'t') for c in rows[0]),EXPECTED[:cols])
        fields=['我方','1','8:00','第一行\n第二行','询价','借','正回购','7D',1.65,3000,0,0,
                1.61,1000,'甲','乙','T+0','利率债','002101.IB','示例','通过',95]
        mode, items=read(money_workbook([fields]))
        self.assertEqual(mode,'gold')
        self.assertEqual(items[0]['direction'],'sent')
        self.assertEqual(items[0]['text'],fields[3])
        self.assertEqual([items[0]['gold'][0][k] for k in MONEY_KEYS[5:]],list(map(str,fields[4:])))

    def test_merged_detail_groups_and_ordinal_reset(self):
        rows=[['对方',2,'2026-10-09 09:33:45','验券','验券']+[None]*13+['2120072.IB'],
              [None]*18+['000222.SZ'],['我方',None,'','回复'],['对方',1,None,'另一轮']]
        _, items=read(money_workbook(rows))
        self.assertEqual([i['seq'] for i in items],[2,3,1])
        self.assertEqual([i['direction'] for i in items],['received','sent','received'])
        self.assertEqual([i['session'] for i in items],['s1','s1','s2'])
        self.assertEqual(items[1]['time'],items[0]['time'])
        self.assertEqual(items[2]['time'],'')
        self.assertEqual([r['bond_code'] for r in items[0]['gold']],['2120072.IB','000222.SZ'])

    def test_percentage_cells_are_converted_only_once(self):
        input_row=['对方',1,'','测试','验券',None,None,None,0.0165,None,0.009,None,0.03]+[None]*8+[0.9575]
        _,items=read(money_workbook([input_row],percent={'J2','N2','W2'}))
        g=items[0]['gold'][0]
        self.assertEqual([g[k] for k in ('our_rate','counter_rate','deal_rate','discount')],
                         ['1.65','0.009','3','95.75'])

    def test_role_header_and_unattached_details_invalid(self):
        for buf in [money_workbook([['其他',1,'','abc']],'raw'),
                    money_workbook([[None]*4+['对券']]),
                    money_workbook([['我方',1,'','a']],headers=[*EXPECTED[:5],'错误表头']),
                    money_workbook([['我方',1,'','a']],headers=[*EXPECTED[:5],*reversed(EXPECTED[5:])])]:
            with self.assertRaises(ValueError):
                read(buf)

    def test_raw_and_annotated_formats_not_silently_swapped(self):
        raw=money_workbook([['我方',None,'','hi']],'raw')
        with self.assertRaises(ValueError):
            read(raw,'gold')
        with self.assertRaises(ValueError):
            import_workbook('m.xlsx',money_workbook([['我方',1,'','hi']]))
        with self.assertRaises(ValueError):
            read(money_workbook([['对方',1,'','hi']],headers=(
                '发送方','序号','消息时间','消息内容','意图','证券代码','证券简称','本方方向','本方价格',
                '本方数量','市场bid','市场bid量','市场ofr','市场ofr量','成交价','清算日期','对手方')))


    def test_time_only_round_trips_through_export_style(self):
        _, items=read(money_workbook([['我方',1,'8:00','测试']],'raw'))
        tm=items[0]['time']
        self.assertEqual(tm,'08:00:00+08:00')
        _, again=read(money_workbook([['我方',1,tm,'测试']],'raw'))
        self.assertEqual(again[0]['time'],tm)
