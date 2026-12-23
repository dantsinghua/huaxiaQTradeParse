"""所有输入均为自建文本。必须在口语分句之前隔离完整结构。"""
import unittest
from unittest.mock import patch

from huaxia import utterance


B1 = '2621011.IB 26农行永续03A'
B2 = '2621022.IB 26招商永续02B'
PRICE = '2.11% ofr 2621011 26农行永续03A 2000 2.32% ofr 2621022 26招商永续02B 3000'
BOOK = '3.54Y '+B1+' 2.31/2.30 2300/2500'
SECOND = '2.17Y '+B2+' 2.24/2.23 2100/1900'
TICKET = '1) '+B1+' 2.41 2000万 明天+0 华夏理财 出给 向阳银行'
OTHER = '2) '+B2+' 2.13 7000万 明天+0 华夏理财 出给 向阳银行'
RECEIPT = ('7月2日+0，26农行01 (257722.SH)，面值2000万，净价101.287元，约定号【211】\r\n'
           '卖出方：示例银行，询价留痕张三\r\n买入方：测试理财，询价留痕李四')


class DocumentSpans(unittest.TestCase):
    def apply(self, raw, before=None):
        from huaxia.spot_bond_context import process_spot_message
        m = dict(message_id='d2' if before else 'd1',raw_text=raw,conversation_type='single',
                 sender_id='owner' if before else 'other',source_account_id='owner',
                 message_direction='sent' if before else 'received',conversation_id='room',
                 message_time='2026-12-23T10:00:02+08:00' if before else '2026-12-23T10:00:01+08:00')
        return process_spot_message(m,before)

    def test_non_executable_receipt_cannot_become_a_later_offer(self):
        for prefix in ('未成交，','如果对方同意，','这张单是否成交？\n','仅供参考，未成交\n','如果确认，以下成交\n'):
            s=self.apply(prefix+TICKET)['state']
            self.assertEqual(s['sources']['d1']['raw_text'],prefix+TICKET)
            self.assertFalse(s['quotes'] or s['inquiries'] or s['deals'])
            self.assertFalse(self.apply('先成交1000',s)['state']['deals'])

    def test_separate_agreement_line_and_original_ranges(self):
        a=B1+' 2.41 2000万 明天+0\n卖出方：华夏理财\n买入方：向阳银行\n约定号 7301'
        b=B2+' 2.13 7000万 明天+0\n华夏理财 出给 向阳银行\n约定号 7302'
        for sep in ('\n','\r\n','；'):
            raw=a+sep+b
            result=self.apply(raw)
            orders=result['deal_results']
            self.assertEqual([d['fields'].get('agreement_no') for d in orders],['7301','7302'])
            self.assertNotEqual(orders[0]['deal_id'],orders[1]['deal_id'])
            parts=result['message_analysis']['context_delta']['segments']
            self.assertEqual([raw[p['start']:p['end']] for p in parts],[a,b])
            self.assertEqual([p['target_ids'] for p in parts],[[d['deal_id']] for d in orders])

    def test_product_evidence_points_into_the_complete_message(self):
        from huaxia.spot_bond_context import process_spot_message
        raw='ofr 26招商永续02B 2.13 7000万\n'+RECEIPT.replace('测试理财','华夏合盈46号')
        expected=raw.index('华夏合盈46号')
        seen=[]
        def resolve(evidence, field):
            seen.append(evidence['start'])
            return {}
        out=process_spot_message(dict(message_id='d1',raw_text=raw,conversation_type='single',
            sender_id='peer',source_account_id='owner',message_direction='received',conversation_id='room',
            message_time='2026-12-23T10:00:00+08:00'),product_resolver=resolve)
        self.assertEqual(seen,[expected])
        for key in (out['deal_results'],out['state']['deals']):
            evidence=key[0]['product_evidence']['our_account_raw']
            self.assertEqual(raw[evidence['start']:evidence['end']],evidence['raw_token'])
            self.assertEqual(evidence['source_message_id'],'d1')

    def test_document_text_never_enters_the_speech_splitter(self):
        for raw, expected in (
                (BOOK,'quote'), (PRICE,'quote'), (BOOK+'\n'+SECOND,'quote'),
                ('券码代码\t债券简称\tbid\t买量\tofr\t卖量\n2621011\t26农行永续03A\t2.31\t2300\t2.30\t2500','quote'),
                ('老板，今天的交易哈\n'+TICKET+'\n'+OTHER,'ticket'),
                (RECEIPT,'ticket'),('债券代码:2621011 债券名称:26农行永续03A 金额:2000 价格:2.41 交易方向:bid DONE','ticket')):
            with self.subTest(form=expected), patch.object(utterance,'_cv_pieces',side_effect=AssertionError('split')), \
                    patch.object(utterance,'_cv_action',side_effect=AssertionError('spoken')):
                part, = utterance.segment_utterance(raw,'spot')
                self.assertEqual((part['action'],part['boundary_source'],part['text']),(expected,'document',raw))

    def test_inline_allocation_is_part_of_receipt_not_a_price_list(self):
        for sep in ('', ' ', '，', '、'):
            allocations=' '.join(f'理财合盈{n}号{sep}400.0万' for n in range(11,16))
            raw=TICKET+'\n我方产品分配：\n'+allocations
            unit,=utterance.segment_utterance(raw,'spot')
            self.assertEqual(unit['action'],'ticket')
            result=self.apply(raw)
            self.assertEqual(len(result['deal_results'][0]['fields']['account_allocations']),5)
            self.assertFalse(result['quote_results'])

    def test_document_runs_between_two_commands(self):
        for sep in ('\n','\r\n','；','。'):
            with self.subTest(sep=repr(sep)):
                raw=sep.join(['先成交3000',BOOK,SECOND,TICKET,OTHER,'农行改3000，招行不改'])
                with patch.object(utterance,'_cv_pieces',wraps=utterance._cv_pieces) as spy:
                    parts=utterance.segment_utterance(raw,'spot')
                self.assertEqual([v['action'] for v in parts],['take','quote','ticket','amend','hold'])
                self.assertEqual([v.get('boundary_source') for v in parts[1:3]],['document']*2)
                for v in parts:
                    self.assertEqual(raw[v['start']:v['end']],v['text'])
                for call in spy.call_args_list:
                    self.assertNotIn('26210',call.args[0])

    def test_documents_may_be_adjacent_to_plain_speech(self):
        raw = RECEIPT+'，然后改为3500万'
        clauses=utterance.segment_utterance(raw,'spot')
        self.assertEqual([v['action'] for v in clauses],['ticket','amend'])
        self.assertEqual(clauses[0]['text'],RECEIPT)
        for raw in ('ofr 25衡建02 2.02 2000','25衡建02','约定号211改3000','改户为清源215号'):
            self.assertFalse(utterance.spot_document_spans(raw))
        for raw in ('以下仅供参考\n'+TICKET,'如果对方同意，'+TICKET,'未成交\n'+RECEIPT):
            clauses=utterance.segment_utterance(raw,'spot')
            self.assertEqual([v['text'] for v in clauses],[raw])
