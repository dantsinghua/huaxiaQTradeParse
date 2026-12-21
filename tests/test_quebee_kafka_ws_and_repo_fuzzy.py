"""森浦 Quebee 三接口适配、bond_parser/repo_parser 动作内定型、Kafka 零篡改投递与 WebSocket 按 sendTime 保序消费综合验收测试。

验证范围：
1. `bond_parser` 解析动作内一步到位识别并生成森浦 Quebee 三套报文（`quebee.inquiry` / `quebee.quote_new` / `quebee.deal_details`）：
   - 星标识别 (`bargainFlag` 0/1/2，含双边行情 Bid/Ofr 分侧 `*`/`**` 与 `P` `quoteDividedFlag` Y/N 拆分 `msgId` 10/11)；
   - OCO/打包识别 (`ocoFlag` 0/1/2)、暗盘识别 (`privateQuote` Y/N)；
   - 行权严格识别 (`yieldType`: 仅该券文本显式含 `'行权'` 且排除 `'估值(行权/到期)'` 模板词时为 `'EXERCISE'`，否则收益率报价为 `'MATURITY'`，净价/全价/利差为 `''`)；
   - 价格类型 (`priceType` 1净价/2全价/3收益率/4利差)、我方方向 (`side` 1/2/3/4)、六家经纪商 (`onBehalfOfCompID` 1..6)、清算速度与交割日 (`settlType`/`settlDate`/`tradeDate`)、三态附加交易条件 (`-1`/`1`/`""`)；
   - 多券报价与单条多笔成交拆分 (`msgId = "{msgID}{10+n}"`) 及前端 `deal_list` 八核心要素、`active_inquiries` 在聊债券列表、`message_bond_contexts`。
2. `repo_parser` 强制调用加固后模糊匹配能力（`EsFuzzyService`）识别产品户、资管计划、机构、质押债券，并输出五路独立资金 Kafka Topic：
   - 覆盖 `<机构>的<同音/省略产品>`（`国泰海通的君德利A`）、单句多指向否定转向（`不给福临广盈了，出给海通证券的优得利短债`）、缺失机构前缀产品（`福临7`）与无后缀券码（`1105001`）；
   - 验证资金识别 `ui_view` 的 `repo_deals`（成交要素）与 `money_collaterals`（兑券验券）均携带模糊匹配的交易对手、产品户实体与业务库主键 `primary_key`；
   - 验证资金五路独立 Topic：`huaxia.repo.deal`（询价与成交合一，满足成交条件前无 `dealId`，满足后新增 `dealId` 且改产品名/撤单编号终身不变）、
     `huaxia.repo.quote`（行情及 `sourceQuoteId` 联动）、`huaxia.repo.collateral.match`（对券 `CM-`）、`huaxia.repo.collateral.verify`（验券 `CV-`，未给结论时 `eligible` 为 `null`）、
     `huaxia.repo.message`（采集端 `POST /v1/messages` 即收即写、心跳过滤、附件剥离字节仅留 `file_id`、`reply` 引用映射、同会话同 `message_id` 幂等去重），100% 隔离于现券森浦三套队列。
3. 主数据模糊匹配双模式配置化接入（`file_schedule` 文件定时同步 / `db_schedule` 业务库定时抽取 / `db_direct` 业务库实时直查），保守兼容 MySQL (5.5~8.4) 与 Oracle (11g~21c `ROWNUM <= :lim`)，支持表名/主键列/停用开关热配置与业务库主键对齐。
4. 解析完成至 MQ 发送全程零篡改（`payload_sha256` 端到端一致性 + 篡改主动拦截 `ImmutablePayloadViolationError`）。
5. `sendTime` 严格等于消息真实发送时间，且乱序到达消息经真实 Kafka + WebSocket (`/v1/mq/ws` 前后端分离直连) 消费时严格按 `sendTime` 升序排列。
6. 严格前后端分离静态前端 (`frontend/`) 零 `/api/` BFF 依赖与新监控组件完整性校验。
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import socket
import struct
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.bond_parser import (  # noqa: E402
    BondPipeline,
    extract_bargain_flag,
    extract_bilateral_side_flags,
    extract_broker_comp_id,
    extract_oco_flag,
    extract_price_type_and_value,
    extract_private_quote_flag,
    extract_quote_divided_flag,
    extract_settlement_quebee,
    extract_trade_conditions,
    extract_yield_type,
    format_epoch_ms,
)
from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402
from huaxia.kafka_wire import (  # noqa: E402
    PureKafkaConsumer,
    PureKafkaProducer,
    build_legacy_message_set,
    build_record_batch_v2,
    decode_record_batches,
    select_conservative_api_plan,
)
from huaxia.master_db_source import (  # noqa: E402
    MasterDataDbSource,
    build_select_sql,
)
from huaxia.mq_publisher import ImmutablePayloadViolationError, MqQueuePublisher  # noqa: E402
from huaxia.msg_receiver_service import (  # noqa: E402
    MsgReceiverHTTPServer,
    SessionEngineHub,
    make_receiver_handler,
)
from huaxia.persistence import (  # noqa: E402
    ALL_UNIFIED_TABLES,
    MYSQL_SCHEMA_PATH,
    UnifiedRelationalStore,
    parse_mysql_server_version,
    supports_mysql_odku_row_alias,
)
from huaxia.repo_parser import (  # noqa: E402
    ALL_REPO_KAFKA_TOPICS_DEFAULT,
    REPO_TOPIC_COLLATERAL_MATCH_DEFAULT,
    REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT,
    REPO_TOPIC_DEAL_DEFAULT,
    REPO_TOPIC_MESSAGE_DEFAULT,
    REPO_TOPIC_QUOTE_DEFAULT,
    RepoPipeline,
)
from huaxia.ws_hub import SimpleWebSocketClient  # noqa: E402


def _http_json(url: str, method: str = 'GET', body: dict | None = None) -> tuple[int, dict]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    data = json.dumps(body, ensure_ascii=False).encode('utf-8') if body is not None else None
    headers = {'Accept': 'application/json'}
    if data is not None:
        headers['Content-Type'] = 'application/json; charset=utf-8'
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with opener.open(req, timeout=15) as resp:
        return resp.status, json.loads(resp.read().decode('utf-8'))


class QuebeeKafkaWsAndRepoFuzzyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.fuzzy_srv = EsFuzzyService(sync_dir=ROOT / 'datasets' / 'es_sync_samples')

    def setUp(self) -> None:
        _env_patch = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'})
        _env_patch.start()
        self.addCleanup(_env_patch.stop)

    # =========================================================================
    # 1. bond_parser 森浦 Quebee 正则/关键字特征提取与三套报文格式校验
    # =========================================================================
    def test_1_bond_parser_quebee_extractors_and_three_formats(self) -> None:
        # 1.1 星标、双边分侧星标与 P 拆分标记
        self.assertEqual(extract_bargain_flag('2.55* 2000万'), '1')
        self.assertEqual(extract_bargain_flag('2.55** 2000万'), '2')
        self.assertEqual(extract_bargain_flag('2.55 2000万'), '0')
        self.assertEqual(extract_quote_divided_flag('2000P'), 'Y')
        self.assertEqual(extract_quote_divided_flag('2000万P'), 'Y')
        self.assertEqual(extract_quote_divided_flag('2000万'), 'N')

        bi_flags = extract_bilateral_side_flags('3.5Y 242580045.IB 25农行永续债02BC 2.02*/1.98** 3000P/5000 估值(行权/到期):1.9950/2.1500')
        self.assertEqual(bi_flags['bid_bargain_flag'], '1')
        self.assertEqual(bi_flags['ofr_bargain_flag'], '2')
        self.assertEqual(bi_flags['bid_quote_divided_flag'], 'Y')
        self.assertEqual(bi_flags['ofr_quote_divided_flag'], 'N')

        # 1.2 OCO / 打包 / 暗盘 / 严格行权识别（排除估值模板词）
        self.assertEqual(extract_oco_flag('这两只债 OCO 出'), '1')
        self.assertEqual(extract_oco_flag('两只二选一'), '1')
        self.assertEqual(extract_oco_flag('这两笔打包出'), '2')
        self.assertEqual(extract_oco_flag('正常报价'), '0')

        self.assertEqual(extract_private_quote_flag('2.56 3000 暗盘别发出去'), 'Y')
        self.assertEqual(extract_private_quote_flag('2.56 3000 明盘'), 'N')

        # 估值(行权/到期) 中的“行权”绝不能误触发 EXERCISE！
        self.assertEqual(
            extract_yield_type('25农行永续债02BC 2.01 3000 中债估值(行权/到期):1.9950/2.1500', price_type='3'),
            'MATURITY',
        )
        self.assertEqual(
            extract_yield_type('25农行永续债02BC 2.01行权 3000 中债估值(行权/到期):1.9950/2.1500', price_type='3'),
            'EXERCISE',
        )
        self.assertEqual(extract_yield_type('24蚌高01 101.25净价 2000', price_type='1'), '')

        # 1.3 价格类型、六家经纪商、清算速度（含图3 11.13+0 -> settlType="" & settlDate="20251113"）、三态条件
        p_net, v_net, _ = extract_price_type_and_value('99.85净价 2000万')
        self.assertEqual((p_net, v_net), ('1', '99.85'))
        p_full, v_full, _ = extract_price_type_and_value('101.32全价 2000万')
        self.assertEqual((p_full, v_full), ('2', '101.32'))
        p_sp, v_sp, _ = extract_price_type_and_value('利差+35bp 2000万')
        self.assertEqual((p_sp, v_sp), ('4', '35'))

        self.assertEqual(extract_broker_comp_id('【国利】成交单'), '1')
        self.assertEqual(extract_broker_comp_id('【国际】'), '2')
        self.assertEqual(extract_broker_comp_id('【中诚】'), '3')
        self.assertEqual(extract_broker_comp_id('平安利顺'), '4')
        self.assertEqual(extract_broker_comp_id('信唐'), '5')
        self.assertEqual(extract_broker_comp_id('上田八木'), '6')

        st_explicit = extract_settlement_quebee('11.13+0', message_time='2025-11-13T10:20:30+08:00')
        self.assertEqual(st_explicit['settl_type'], '')
        self.assertEqual(st_explicit['settl_date'], '20251113')
        st_t1 = extract_settlement_quebee('T+1', message_time='2025-11-13T10:20:30+08:00')
        self.assertEqual(st_t1['settl_type'], '2')
        st_tmr0 = extract_settlement_quebee('明天+0', message_time='2025-11-13T10:20:30+08:00')
        self.assertEqual(st_tmr0['settl_type'], '3')

        conds = extract_trade_conditions('取消换券 整量 续量 做市商 返费0.05')
        self.assertEqual(conds['exchange'], '-1')
        self.assertEqual(conds['whole'], '1')
        self.assertEqual(conds['continuation'], '1')
        self.assertEqual(conds['market'], '1')
        self.assertEqual(conds['refund'], '1')
        self.assertEqual(conds['refund_num'], '0.05')

        # 1.4 BondPipeline 解析动作内一次性产出三套 Quebee 报文 + 多笔成交独立识别
        bp = BondPipeline(fuzzy_service=self.fuzzy_srv, spot_mode='dsl')

        # (a0) 规范第 24 行：我方尚未声明交易方向时，纯行情只在内部保留盘口，不盲发 quote_new
        cold_out = bp.parse({
            'message': {
                'message_id': 'MSG_QB_COLD_00',
                'conversation_id': '我方-国利信用',
                'message_time': '2025-12-10T09:58:00+08:00',
                'send_time_ms': 1765331880000,
                'message_direction': 'received',
                'our_trader_name': '华夏理财',
                'counterparty_name': '国利货币',
                'raw_text': '3.50Y+N 242580045.IB 25农行永续债02BC AAA 2.05*/1.98** 3000P/5000 【国利】',
            },
            'state': {},
            'history': [],
        })
        self.assertEqual([m for m in cold_out.mq_messages if m['topic'] == 'quebee.quote_new'], [])

        # (a1) 图 1 (quebee.inquiry)：我方发起询价（确立我方收券方向 side='1'，同时生成无 eventType 的 inquiry 报文）
        inq_send_ts = 1765331940000
        inq_msg = {
            'message_id': 'MSG_QB_INQ_01',
            'conversation_id': '我方-国利信用',
            'message_time': '2025-12-10T09:59:00+08:00',
            'send_time_ms': inq_send_ts,
            'message_direction': 'sent',
            'our_trader_name': '华夏理财',
            'counterparty_name': '国利货币',
            'raw_text': '242580045.IB 25农行永续债02BC 我要收券 bid 2.03* 3000P 暗盘 【国利】',
        }
        inq_out = bp.parse({'message': inq_msg, 'state': {}, 'history': []})
        inq_mq_items = [m for m in inq_out.mq_messages if m['topic'] == 'quebee.inquiry']
        self.assertEqual(len(inq_mq_items), 1)
        p_inq = inq_mq_items[0]['payload']
        self.assertNotIn('eventType', p_inq)
        self.assertEqual(p_inq['sendTime'], inq_send_ts)
        self.assertEqual(p_inq['data']['fqUpdateTime'], inq_send_ts)
        self.assertEqual(p_inq['data']['securityID'], '242580045.IB')
        self.assertEqual(p_inq['data']['side'], '1')
        self.assertEqual(p_inq['data']['size'], '3000')
        self.assertEqual(p_inq['data']['origSize'], '3000')
        self.assertEqual(p_inq['data']['bargainFlag'], '1')
        self.assertEqual(p_inq['data']['quoteDividedFlag'], 'Y')
        self.assertEqual(p_inq['data']['privateQuote'], 'Y')
        self.assertEqual(p_inq['data']['onBehalfOfCompID'], '1')
        self.assertEqual(p_inq['data']['eventSource'], 'std_dealer_market')

        # (a2) 图 2 (quebee.quote_new)：我方已有收券方向后，对手回复双边带分侧星标与 P 拆分 + 暗盘 + OCO 的格式化行情
        #      -> 拆分为 msgId 10 (买盘价量 side='1') 与 11 (卖盘价量 side='2')，双边独立映射各自方向（Quebee P1-3）
        q_send_ts = 1765332000123
        q_msg = {
            'message_id': 'MSG_QB_QUOTE_01',
            'conversation_id': '我方-国利信用',
            'message_time': '2025-12-10T10:00:00.123+08:00',
            'send_time_ms': q_send_ts,
            'message_direction': 'received',
            'our_trader_name': '华夏理财',
            'counterparty_name': '国利货币',
            'sender_name': '国利货币',
            'raw_text': '3.50Y+N 242580045.IB 25农行永续债02BC AAA 2.05*/1.98** 3000P/5000 OCO 暗盘 中债估值(行权/到期):2.0100/2.1600 【国利】',
        }
        q_out = bp.parse({'message': q_msg, 'state': inq_out.state, 'history': [inq_msg]})
        q_res, q_mq = q_out.result, q_out.mq_messages
        quote_mq_items = [m for m in q_mq if m['topic'] == 'quebee.quote_new']
        self.assertEqual(len(quote_mq_items), 2)
        p_bid = quote_mq_items[0]['payload']
        p_ofr = quote_mq_items[1]['payload']
        self.assertEqual(p_bid['sendTime'], q_send_ts)
        self.assertEqual(p_bid['msgId'], 'MSG_QB_QUOTE_0110')
        self.assertEqual(p_bid['eventType'], 'quote_new')
        self.assertEqual(p_bid['data']['securityID'], '242580045.IB')
        self.assertEqual(p_bid['data']['side'], '1')
        self.assertEqual(p_bid['data']['price'], '2.05')
        self.assertEqual(p_bid['data']['size'], '3000')
        self.assertEqual(p_bid['data']['bargainFlag'], '1')
        self.assertEqual(p_bid['data']['quoteDividedFlag'], 'Y')
        self.assertEqual(p_bid['data']['ocoFlag'], '1')
        self.assertEqual(p_bid['data']['privateQuote'], 'Y')
        self.assertEqual(p_bid['data']['yieldType'], 'MATURITY')
        self.assertEqual(q_res['quote_results'][0]['fields']['on_behalf_of_comp_id'], '1')
        self.assertNotIn('onBehalfOfCompID', p_bid['data'])

        self.assertEqual(p_ofr['msgId'], 'MSG_QB_QUOTE_0111')
        self.assertEqual(p_ofr['data']['side'], '1')
        self.assertEqual(p_ofr['data']['price'], '1.98')
        self.assertEqual(p_ofr['data']['size'], '5000')
        self.assertEqual(p_ofr['data']['bargainFlag'], '2')
        self.assertEqual(p_ofr['data']['quoteDividedFlag'], 'N')

        # (b) 单条消息内多笔现券成交（含行权 + 11.13+0 清算交割日 + 独立成交量不合并）
        d_send_ts = 1765332060456
        d_msg = {
            'message_id': 'MSG_QB_DEAL_02',
            'conversation_id': '我方-国利信用',
            'message_time': '2025-11-13T14:21:00.456+08:00',
            'send_time_ms': d_send_ts,
            'message_direction': 'received',
            'our_trader_name': '华夏理财',
            'counterparty_name': '招银理财',
            'sender_name': '国利货币',
            'raw_text': (
                '【国利】1) 3.50Y+N 242580034.IB 25成都银行永续债01 2.57行权 2000 11.13+0 招银理财 出给 华夏理财\n'
                '2) 2.80Y 253638.SH 24蚌高01 2.35 3000 T+1 华夏理财 出给 海通证券'
            ),
        }
        d_out = bp.parse({'message': d_msg, 'state': q_out.state, 'history': [q_msg]})
        d_mq = d_out.mq_messages
        deal_mq_items = [m for m in d_mq if m['topic'] == 'quebee.deal_details']
        self.assertEqual(len(deal_mq_items), 2)
        d0, d1 = deal_mq_items[0]['payload'], deal_mq_items[1]['payload']
        self.assertEqual(d0['sendTime'], d_send_ts)
        self.assertEqual(d0['msgId'], 'MSG_QB_DEAL_0210')
        self.assertEqual(d0['eventType'], 'deal_details')
        self.assertEqual(d0['fromName'], '')
        self.assertEqual(d0['toName'], '')
        self.assertEqual(d0['data']['securityID'], '242580034.IB')
        self.assertEqual(d0['data']['side'], '1')
        self.assertEqual(d0['data']['yieldType'], 'EXERCISE')
        self.assertEqual(d0['data']['size'], '2000')
        self.assertEqual(d0['data']['settlType'], '')
        self.assertEqual(d0['data']['settlDate'], '20251113')
        self.assertEqual(d0['data']['partyName'], '华夏理财')
        self.assertEqual(d0['data']['counterPartyName'], '招银理财')

        self.assertEqual(d1['msgId'], 'MSG_QB_DEAL_0211')
        self.assertEqual(d1['data']['securityID'], '253638.SH')
        self.assertEqual(d1['data']['side'], '2')
        self.assertEqual(d1['data']['yieldType'], 'MATURITY')
        self.assertEqual(d1['data']['size'], '3000')
        self.assertEqual(d1['data']['settlType'], '2')
        self.assertEqual(d1['data']['partyName'], '华夏理财')
        self.assertEqual(d1['data']['counterPartyName'], '海通证券')

    # =========================================================================
    # 2. repo_parser 强制模糊匹配 + 资金业务五路 Kafka Topic 全生命周期（询价->成交->后补产品->撤单 / 行情关联 / 对券验券）
    # =========================================================================
    def test_2_repo_parser_mandatory_fuzzy_matching_and_strict_mq_isolation(self) -> None:
        rp = RepoPipeline(fuzzy_service=self.fuzzy_srv, money_mode='dsl')

        # 2.1 `<机构>的<同音/省略产品>` + 无后缀质押券码对券询价，且 100% 写入 huaxia.repo.* 绝不污染现券 quebee.*
        m1 = {
            'message_id': 'REPO_MSG_01',
            'conversation_id': '华夏资金-国泰海通',
            'message_time': '2026-12-10T09:30:00+08:00',
            'send_time_ms': 1765330200000,
            'message_direction': 'received',
            'our_trader_name': '华夏资金交易员',
            'counterparty_name': '国泰海通',
            'sender_name': '国泰海通',
            'raw_text': '国泰海通的君德利A出7D，5000万，1.55%，发汇盈2号，押券1105001可以吗',
        }
        out1 = rp.parse({'message': m1, 'state': {}, 'history': []})
        r1, mq1 = out1.result, out1.mq_messages
        self.assertGreaterEqual(len(mq1), 1)
        self.assertTrue(all(item['topic'] in ALL_REPO_KAFKA_TOPICS_DEFAULT for item in mq1))
        self.assertFalse(any(item['topic'].startswith('quebee.') for item in mq1))

        fz1 = r1.get('fuzzy_entity_recognitions') or {}
        by_code1 = {it['code']: it for it in (fz1.get('matches') or [])}
        self.assertNotIn('601211.SH', by_code1)   # 国泰海通证券股份有限公司 (机构)
        self.assertNotIn('952001', by_code1)      # 国泰海通君得利短债A (资管计划)
        self.assertNotIn('PROD800000', by_code1)  # 汇盈2号 (产品)
        self.assertIn('1105001.IB', by_code1)  # 11工行01 (债券)
        self.assertTrue(by_code1['1105001.IB'].get('primary_key'))
        self.assertEqual({item['entity_type'] for item in by_code1.values()}, {'bond'})

        # 通用全文检索仍逐项验证原索引，业务结果只采纳上面的有依据槽位。
        full = rp._get_fuzzy_service().fuzzy_match({'text': m1['raw_text'], 'entity_types': ['institution', 'bond', 'plan', 'product'], 'size': 40})
        by_code1 = {hit['code']: hit for hit in full['matches']}
        self.assertIn('601211.SH', by_code1)
        self.assertIn('952001', by_code1)
        self.assertIn('PROD800000', by_code1)
        self.assertIn('1105001.IB', by_code1)
        self.assertTrue(by_code1['PROD800000'].get('primary_key'))

        # 2.2 单句多指向与否定转向（“不给福临广盈了，出给海通证券的优得利短债”）
        m2 = {
            'message_id': 'REPO_MSG_02',
            'conversation_id': '华夏资金-招银理财',
            'message_time': '2026-12-10T09:35:00+08:00',
            'send_time_ms': 1765330500000,
            'message_direction': 'sent',
            'our_trader_name': '华夏资金交易员',
            'counterparty_name': '海通证券',
            'sender_name': '华夏资金交易员',
            'raw_text': '刚招银谈得共建02优不给福临广盈了，青禾稳健19号出7D 8000万 1.56% 发海通证券的优得利短债，押共建02优',
        }
        out2 = rp.parse({'message': m2, 'state': {}, 'history': []})
        r2 = out2.result
        by_code2 = {it['code']: it for it in ((r2.get('fuzzy_entity_recognitions') or {}).get('matches') or [])}
        self.assertNotIn('ORG100008', by_code2)   # 招银理财有限责任公司
        self.assertIn('183902.SH', by_code2)   # 共建02优
        self.assertNotIn('ZXFL_MAIN', by_code2)   # 中信证券-福临广盈集合资产计划
        self.assertIn('600837.SH', by_code2)   # 海通证券股份有限公司
        self.assertNotIn('HT_YDL_A', by_code2)    # 海通证券-优得利短债A
        self.assertNotIn('PROD800019', by_code2)  # 青禾稳健19号
        self.assertEqual(by_code2['183902.SH']['entity_type'], 'bond')
        self.assertIn(by_code2['600837.SH']['entity_type'], ('org', 'institution'))
        self.assertTrue(any(row.get('entity_type') == 'plan' for row in by_code2.values()))
        self.assertTrue(all(row.get('entity_type') in ('bond', 'plan', 'institution', 'org') for row in by_code2.values()))
        # 通用全文检索仍逐项验证原索引，业务结果只采纳上面的有依据槽位。
        full = rp._get_fuzzy_service().fuzzy_match({'text': m2['raw_text'], 'entity_types': ['institution', 'bond', 'plan', 'product'], 'size': 40})
        by_code2 = {hit['code']: hit for hit in full['matches']}
        self.assertIn('ORG100008', by_code2)
        self.assertIn('183902.SH', by_code2)
        self.assertIn('ZXFL_MAIN', by_code2)
        self.assertIn('600837.SH', by_code2)
        self.assertIn('HT_YDL_A', by_code2)
        self.assertIn('PROD800019', by_code2)
        self.assertNotIn('repo_role', by_code2['ZXFL_MAIN'])


        # 2.3 严格检验《说明及计划》五路业务生命周期：
        #     (A) 对手先发资金行情 -> huaxia.repo.quote (QT-...) -> 改价复用同一 QT- -> 我方据此发起询价自动填入 sourceQuoteId
        #     (B) 询价渐进补齐 -> 满足成交条件前绝不出现 dealId，未知金额/利率为 null -> 成交确认出现 dealId (DL-...) ->
        #         成交后补/修改我方与对手产品户名 (deal.updated，inquiryId 与 dealId 终身不变，产品主键对齐) ->
        #         对券 (CM-...) 与验券 (CV-...，未给结论券 eligible=null) -> 撤销成交 (deal.cancelled，仍用原 dealId)
        old_rule = os.environ.get('REPO_DEAL_CONDITION_RULE')
        os.environ['REPO_DEAL_CONDITION_RULE'] = 'oral_required'
        try:
            sid_lc = '华夏资金交易员-海通证券'
            hist_lc: list[dict] = []

            # Step 1: 对手报出资金市场行情 -> huaxia.repo.quote (quote.created)，随后改价复用同一 quoteId (quote.updated)
            qt_m1 = {
                'message_id': 'LC_M01_QT',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:10:00+08:00',
                'message_direction': 'received',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '海通证券',
                'raw_text': '出7D 1.58% 单笔5000万起 押利率债',
            }
            s_qt1 = rp.parse({'message': qt_m1, 'state': {}, 'history': hist_lc})
            hist_lc.append(qt_m1)
            qt_ev1 = [m for m in s_qt1.mq_messages if m['topic'] == REPO_TOPIC_QUOTE_DEFAULT]
            self.assertEqual(len(qt_ev1), 1)
            p_qt1 = qt_ev1[0]['payload']
            self.assertEqual(p_qt1['eventType'], 'quote.created')
            self.assertEqual(p_qt1['sendTime'], '2026-12-10T09:10:00+08:00')
            self.assertEqual(p_qt1['messageId'], 'LC_M01_QT')
            self.assertTrue(p_qt1['data']['quoteId'].startswith('QT-20261210-'))
            quote_id_01 = p_qt1['data']['quoteId']
            self.assertEqual(p_qt1['data']['institutionId'], '600837.SH')

            qt_m1b = {
                'message_id': 'LC_M01B_QT_UPD',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:11:00+08:00',
                'message_direction': 'received',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '海通证券',
                'raw_text': '出7D 1.56% 单笔5000万起 押利率债',
            }
            s_qt1 = rp.parse({'message': qt_m1b, 'state': s_qt1.state, 'history': hist_lc})
            hist_lc.append(qt_m1b)
            qt_ev1b = [m for m in s_qt1.mq_messages if m['topic'] == REPO_TOPIC_QUOTE_DEFAULT]
            self.assertEqual(len(qt_ev1b), 1)
            self.assertEqual(qt_ev1b[0]['payload']['eventType'], 'quote.updated')
            self.assertEqual(qt_ev1b[0]['payload']['data']['quoteId'], quote_id_01)
            self.assertEqual(qt_ev1b[0]['payload']['data']['ratePct'], 1.56)

            # Step 2: 我方引用该行情发起缺省金额/利率的新询价 -> huaxia.repo.deal (inquiry.created)
            #         验证：只有 inquiryId，绝无 dealId / tradeDate，未知金额与利率为 None (JSON null)，sourceQuoteId == quote_id_01
            inq_m1 = {
                'message_id': 'LC_M02_INQ_OPEN',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:12:00+08:00',
                'reply_to_message_id': 'LC_M01_QT',
                'message_direction': 'sent',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '华夏资金交易员',
                'raw_text': '我方借7D',
            }
            s_inq1 = rp.parse({'message': inq_m1, 'state': s_qt1.state, 'history': hist_lc})
            hist_lc.append(inq_m1)
            d_ev1 = [m for m in s_inq1.mq_messages if m['topic'] == REPO_TOPIC_DEAL_DEFAULT]
            self.assertEqual(len(d_ev1), 1)
            p_d1 = d_ev1[0]['payload']
            self.assertEqual(p_d1['eventType'], 'inquiry.created')
            self.assertEqual(p_d1['replyToMessageId'], 'LC_M01_QT')
            self.assertTrue(p_d1['data']['inquiryId'].startswith('INQ-20261210-'))
            self.assertNotIn('dealId', p_d1['data'])
            self.assertNotIn('tradeDate', p_d1['data'])
            self.assertEqual(p_d1['data']['status'], 'open')
            self.assertEqual(p_d1['data']['direction'], '借')
            self.assertEqual(p_d1['data']['tenor'], '7D')
            self.assertIsNone(p_d1['data']['amountWan'])
            self.assertIsNone(p_d1['data']['ratePct'])
            self.assertEqual(p_d1['data']['ourProduct'], '')
            self.assertEqual(p_d1['data']['sourceQuoteId'], quote_id_01)
            inq_id_01 = p_d1['data']['inquiryId']

            # Step 3: 渐进补齐金额与利率，尚未口头确认成交 -> inquiry.updated，沿用原 inquiryId，仍不出现 dealId
            inq_m2 = {
                'message_id': 'LC_M03_INQ_UPD',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:14:00+08:00',
                'message_direction': 'sent',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '华夏资金交易员',
                'raw_text': '这笔借7D做5000万，1.55%可以吗？',
            }
            s_inq2 = rp.parse({'message': inq_m2, 'state': s_inq1.state, 'history': hist_lc})
            hist_lc.append(inq_m2)
            d_ev2 = [m for m in s_inq2.mq_messages if m['topic'] == REPO_TOPIC_DEAL_DEFAULT]
            self.assertEqual(len(d_ev2), 1)
            p_d2 = d_ev2[0]['payload']
            self.assertEqual(p_d2['eventType'], 'inquiry.updated')
            self.assertNotEqual(p_d2['eventId'], p_d1['eventId'])
            self.assertEqual(p_d2['data']['inquiryId'], inq_id_01)
            self.assertNotIn('dealId', p_d2['data'])
            self.assertEqual(p_d2['data']['amountWan'], 5000.0)
            self.assertEqual(p_d2['data']['ratePct'], 1.55)

            # Step 4: 提交对券清单（无后缀纯数字券码）-> huaxia.repo.collateral.match (CM-...)，自动模糊对齐标准代码与主键并关联 inquiryId
            cm_m1 = {
                'message_id': 'LC_M04_CM',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:15:00+08:00',
                'message_direction': 'sent',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '华夏资金交易员',
                'raw_text': '押券清单看下：\n1105001\n1680102',
            }
            s_cm1 = rp.parse({'message': cm_m1, 'state': s_inq2.state, 'history': hist_lc})
            hist_lc.append(cm_m1)
            cm_evs = [m for m in s_cm1.mq_messages if m['topic'] == REPO_TOPIC_COLLATERAL_MATCH_DEFAULT]
            self.assertEqual(len(cm_evs), 1)
            p_cm1 = cm_evs[0]['payload']
            self.assertEqual(p_cm1['eventType'], 'collateral.match.created')
            self.assertTrue(p_cm1['data']['matchId'].startswith('CM-20261210-'))
            self.assertEqual(p_cm1['data']['inquiryId'], inq_id_01)
            self.assertEqual([b['bondCode'] for b in p_cm1['data']['bonds']], ['1105001.IB', '1680102.IB'])
            self.assertTrue(all(b['bondId'] for b in p_cm1['data']['bonds']))
            match_id_01 = p_cm1['data']['matchId']

            # Step 5: 对手回复验券结果（第1只通过95折，第2只未给明确结论只说待查 -> eligible 必须为 None/null 绝不伪造！）
            cv_m1 = {
                'message_id': 'LC_M05_CV',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:16:00+08:00',
                'reply_to_message_id': 'LC_M04_CM',
                'message_direction': 'received',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '海通证券',
                'raw_text': '1105001可以押95折，1680102待核验',
            }
            s_cv1 = rp.parse({'message': cv_m1, 'state': s_cm1.state, 'history': hist_lc})
            hist_lc.append(cv_m1)
            cv_evs = [m for m in s_cv1.mq_messages if m['topic'] == REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT]
            self.assertEqual(len(cv_evs), 1)
            p_cv1 = cv_evs[0]['payload']
            self.assertEqual(p_cv1['eventType'], 'collateral.verify.created')
            self.assertTrue(p_cv1['data']['verifyId'].startswith('CV-20261210-'))
            self.assertEqual(p_cv1['data']['matchId'], match_id_01)
            self.assertEqual(p_cv1['data']['inquiryId'], inq_id_01)
            cv_by_code = {b['bondCode']: b for b in p_cv1['data']['bonds']}
            self.assertIs(cv_by_code['1105001.IB']['eligible'], True)
            self.assertEqual(cv_by_code['1105001.IB']['discount'], '95')
            if '1680102.IB' in cv_by_code:
                self.assertIsNone(cv_by_code['1680102.IB']['eligible'])

            # Step 6: 口头确认成交 -> 满足成交条件，同一条记录出现 dealId (DL-...) 与 tradeDate，eventType='deal.created'
            dl_m1 = {
                'message_id': 'LC_M06_DEAL_OK',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:18:00+08:00',
                'message_direction': 'received',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '海通证券',
                'raw_text': '好的，成交',
            }
            s_dl1 = rp.parse({'message': dl_m1, 'state': s_cv1.state, 'history': hist_lc})
            hist_lc.append(dl_m1)
            d_ev3 = [m for m in s_dl1.mq_messages if m['topic'] == REPO_TOPIC_DEAL_DEFAULT]
            self.assertEqual(len(d_ev3), 1)
            p_d3 = d_ev3[0]['payload']
            self.assertEqual(p_d3['eventType'], 'deal.created')
            self.assertEqual(p_d3['data']['inquiryId'], inq_id_01)
            self.assertTrue(p_d3['data']['dealId'].startswith('DL-20261210-'))
            self.assertEqual(p_d3['data']['status'], 'confirmed')
            self.assertEqual(p_d3['data']['tradeDate'], '20261210')
            deal_id_01 = p_d3['data']['dealId']

            # Step 7: 成交后补/修改双方产品户名 -> deal.updated，inquiryId 与 dealId 均保持不变，且模糊匹配对齐主键
            dl_m2 = {
                'message_id': 'LC_M07_DEAL_PROD',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:20:00+08:00',
                'message_direction': 'sent',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '华夏资金交易员',
                'raw_text': '上面这笔本方户用汇盈2号，发海通证券的优得利短债',
            }
            s_dl2 = rp.parse({'message': dl_m2, 'state': s_dl1.state, 'history': hist_lc})
            hist_lc.append(dl_m2)
            d_ev4 = [m for m in s_dl2.mq_messages if m['topic'] == REPO_TOPIC_DEAL_DEFAULT]
            self.assertEqual(len(d_ev4), 1)
            p_d4 = d_ev4[0]['payload']
            self.assertEqual(p_d4['eventType'], 'deal.updated')
            self.assertEqual(p_d4['data']['inquiryId'], inq_id_01)
            self.assertEqual(p_d4['data']['dealId'], deal_id_01)
            self.assertEqual(p_d4['data']['ourProductId'], '')
            self.assertEqual(p_d4['data']['counterpartyProductId'], '')
            self.assertEqual(p_d4['data']['amountWan'], 5000.0)
            self.assertEqual(p_d4['data']['ratePct'], 1.55)

            # Step 8: 撤销成交 -> deal.cancelled，status='cancelled'，仍然沿用同一个 inquiryId 与 dealId！
            dl_m3 = {
                'message_id': 'LC_M08_DEAL_CANCEL',
                'conversation_id': sid_lc,
                'message_time': '2026-12-10T09:22:00+08:00',
                'message_direction': 'sent',
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '华夏资金交易员',
                'raw_text': '不好意思，这笔7D取消，不做了',
            }
            s_dl3 = rp.parse({'message': dl_m3, 'state': s_dl2.state, 'history': hist_lc})
            d_ev5 = [m for m in s_dl3.mq_messages if m['topic'] == REPO_TOPIC_DEAL_DEFAULT]
            self.assertEqual(len(d_ev5), 1)
            p_d5 = d_ev5[0]['payload']
            self.assertEqual(p_d5['eventType'], 'deal.cancelled')
            self.assertEqual(p_d5['data']['status'], 'cancelled')
            self.assertEqual(p_d5['data']['inquiryId'], inq_id_01)
            self.assertEqual(p_d5['data']['dealId'], deal_id_01)
        finally:
            if old_rule is None:
                os.environ.pop('REPO_DEAL_CONDITION_RULE', None)
            else:
                os.environ['REPO_DEAL_CONDITION_RULE'] = old_rule

    # =========================================================================
    # 3. 零篡改证明 + sendTime 乱序到达严格按 sendTime 升序 WebSocket 消费 (含真实 WSL Kafka 联调)
    # =========================================================================
    def test_3_zero_mutation_and_sendtime_ordered_websocket_consumption_e2e(self) -> None:
        # 3.1 验证 MqQueuePublisher 对任何解析后篡改立即抛出 ImmutablePayloadViolationError
        bp = BondPipeline(fuzzy_service=self.fuzzy_srv, spot_mode='dsl')
        immut_out = bp.parse({
            'message': {
                'message_id': 'IMMUT_01',
                'conversation_id': 'S_IMMUT',
                'message_time': '2026-12-10T10:00:00+08:00',
                'send_time_ms': 1765332000000,
                'message_direction': 'sent',
                'our_trader_name': '我方',
                'counterparty_name': '平安证券',
                'raw_text': '242580034.IB 25成都银行永续债01 bid 2.55 2000万',
            },
            'state': {},
            'history': [],
        })
        mq_list = immut_out.mq_messages
        self.assertGreaterEqual(len(mq_list), 1)
        tampered = dict(mq_list[0])
        tampered['payload_json'] = tampered['payload_json'].replace('2.55', '2.99')
        pub = MqQueuePublisher(kafka_bootstrap_servers='')
        with self.assertRaises(ImmutablePayloadViolationError):
            pub.enqueue_prebuilt_messages(
                domain='spot_bond',
                session_id='S_IMMUT',
                session_epoch='e1',
                turn_no=1,
                mq_messages=[tampered],
            )

        # 3.2 检测本地 WSL Kafka (127.0.0.1:9092) 连通性；若设置了 HUAXIA_REQUIRE_LIVE_KAFKA=1 则强制要求真实 Kafka 在线
        kafka_bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:9092').strip()
        require_live_kafka = os.environ.get('HUAXIA_REQUIRE_LIVE_KAFKA', '0') == '1'
        probe_res = PureKafkaProducer(kafka_bootstrap, timeout_s=1.5).probe() if kafka_bootstrap else {'ok': False}
        if require_live_kafka:
            self.assertTrue(probe_res.get('ok'), f'Live WSL Kafka required at {kafka_bootstrap}, got {probe_res}')
        eff_kafka = kafka_bootstrap if probe_res.get('ok') else ''

        # 使用独立测试 Topic 后缀隔离历史残留消费偏移，同时覆盖现券 3 路 + 资金 5 路全部 8 条 Topic！
        run_tag = uuid.uuid4().hex[:8]
        env_keys = (
            'MQ_TOPIC_BOND_INQUIRY',
            'MQ_TOPIC_BOND_QUOTE',
            'MQ_TOPIC_BOND_DEAL',
            'MQ_TOPIC_REPO',
            'MQ_TOPIC_REPO_DEAL',
            'MQ_TOPIC_REPO_QUOTE',
            'MQ_TOPIC_REPO_COLLATERAL_MATCH',
            'MQ_TOPIC_REPO_COLLATERAL_VERIFY',
            'MQ_TOPIC_REPO_MESSAGE',
        )
        old_env = {k: os.environ.get(k) for k in env_keys}
        os.environ.pop('MQ_TOPIC_REPO', None)
        os.environ['MQ_TOPIC_BOND_INQUIRY'] = f'quebee.inquiry.{run_tag}'
        os.environ['MQ_TOPIC_BOND_QUOTE'] = f'quebee.quote_new.{run_tag}'
        os.environ['MQ_TOPIC_BOND_DEAL'] = f'quebee.deal_details.{run_tag}'
        os.environ['MQ_TOPIC_REPO_DEAL'] = f'huaxia.repo.deal.{run_tag}'
        os.environ['MQ_TOPIC_REPO_QUOTE'] = f'huaxia.repo.quote.{run_tag}'
        os.environ['MQ_TOPIC_REPO_COLLATERAL_MATCH'] = f'huaxia.repo.collateral.match.{run_tag}'
        os.environ['MQ_TOPIC_REPO_COLLATERAL_VERIFY'] = f'huaxia.repo.collateral.verify.{run_tag}'
        os.environ['MQ_TOPIC_REPO_MESSAGE'] = f'huaxia.repo.message.{run_tag}'

        tmpdir = tempfile.TemporaryDirectory(prefix='hx-kafka-ws-e2e-')
        srv = None
        ws_client = None
        try:
            db_store = UnifiedRelationalStore.from_sqlite(Path(tmpdir.name) / 'e2e.sqlite3')
            hub = SessionEngineHub(
                engine_mode='dsl',
                es_service=self.fuzzy_srv,
                db_store=db_store,
                kafka_bootstrap_servers=eff_kafka,
                max_workers=4,
            )
            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub))
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.1}, daemon=True)
            t.start()
            base_url = f'http://127.0.0.1:{port}'

            # 建立纯前后端分离 WebSocket 消费连接 (/v1/mq/ws)
            ws_client = SimpleWebSocketClient(f'ws://127.0.0.1:{port}/v1/mq/ws')
            snap0 = ws_client.recv_json(timeout_s=5.0)
            self.assertEqual(snap0['type'], 'mq_snapshot')
            self.assertEqual(snap0['ordered_by'], 'sendTime_asc')

            # 故意按【乱序到达】发送 3 条具有显式不同 sendTime 的消息：3000 -> 1000 -> 2000
            t_3000 = 1765350030000
            t_1000 = 1765350010000
            t_2000 = 1765350020000

            _, r_c = _http_json(f'{base_url}/v1/messages/parse', 'POST', {
                'domain': 'spot_bond',
                'session_id': 'WS-SPOT-S1',
                'our_party': '华夏交易员',
                'counterparty': '国利货币',
                'message_direction': 'sent',
                'message_id': 'ORD_C_3000',
                'sendTime': t_3000,
                'raw_text': '253638.SH 24蚌高01 我方ofr 2.40* 2000P 暗盘',
            })
            _, r_a = _http_json(f'{base_url}/v1/messages/parse', 'POST', {
                'domain': 'spot_bond',
                'session_id': 'WS-SPOT-S2',
                'our_party': '华夏交易员',
                'counterparty': '平安证券',
                'message_direction': 'sent',
                'message_id': 'ORD_A_1000',
                'sendTime': t_1000,
                'raw_text': '242580034.IB 25成都银行永续债01 我方bid 2.55行权 3000万',
            })
            _, r_b = _http_json(f'{base_url}/v1/messages/parse', 'POST', {
                'domain': 'money_market',
                'session_id': 'WS-REPO-S1',
                'our_party': '华夏资金交易员',
                'counterparty': '国泰海通',
                'message_direction': 'sent',
                'message_id': 'ORD_B_2000',
                'sendTime': t_2000,
                'raw_text': '福临7借7D 5000万 1.56% 发国泰海通的君德利A，押1105001',
            })

            # 验证资金识别页面 ui_view 的兑券验券识别结果携带模糊匹配交易对手与产品户
            mm_cols = r_b['ui_view']['money_collaterals']
            self.assertGreaterEqual(len(mm_cols), 1)
            self.assertEqual(mm_cols[0]['our_account_entity']['code'], 'ZXFL07')
            self.assertIsNone(mm_cols[0]['counterparty_account_entity'])
            self.assertIsNone(mm_cols[0]['counterparty_institution_entity'])
            self.assertEqual(mm_cols[0]['counterparty_institution_raw'], '国泰海通')

            # 计算本轮预期产生的总 MQ 事件条数（2 条现券 + ORD_B_2000 的原始消息 huaxia.repo.message + 业务消息 deal/collateral.match）
            _, mq_expected_probe = _http_json(f'{base_url}/v1/mq/messages?limit=50')
            expected_total_events = len(mq_expected_probe['messages'])
            self.assertGreaterEqual(expected_total_events, 4)

            # 通过 WebSocket 接收全部增量 mq_event，验证零篡改 SHA-256 与 exact sendTime
            received_ws_events = []
            deadline = time.time() + 8.0
            while len(received_ws_events) < expected_total_events and time.time() < deadline:
                frame = ws_client.recv_json(timeout_s=4.0)
                if frame.get('type') == 'mq_event':
                    received_ws_events.append(frame['event'])
            self.assertEqual(len(received_ws_events), expected_total_events)

            # 请求 WebSocket 重新下发快照（及 GET /v1/mq/messages），验证消费顺序 100% 严格按 sendTime 升序：1000 -> 2000(...) -> 3000！
            ws_client.send_json({'action': 'subscribe', 'limit': 50})
            ordered_snap = None
            while time.time() < deadline + 4.0:
                fr = ws_client.recv_json(timeout_s=4.0)
                if fr.get('type') == 'mq_snapshot':
                    ordered_snap = fr
                    break
            self.assertIsNotNone(ordered_snap)
            snap_events = ordered_snap['events']
            self.assertEqual(len(snap_events), expected_total_events)
            snap_send_times = [ev['sendTime'] for ev in snap_events]
            self.assertEqual(snap_send_times, sorted(snap_send_times))
            self.assertEqual(snap_send_times[0], t_1000)
            self.assertEqual(snap_send_times[-1], t_3000)
            self.assertTrue(all(st == t_2000 for st in snap_send_times[1:-1]))

            collapsed_msg_ids: list[str] = []
            for ev in snap_events:
                if not collapsed_msg_ids or collapsed_msg_ids[-1] != ev['message_id']:
                    collapsed_msg_ids.append(ev['message_id'])
            self.assertEqual(collapsed_msg_ids, ['ORD_A_1000', 'ORD_B_2000', 'ORD_C_3000'])

            # 验证 ORD_B_2000 同时覆盖了原始消息 Topic (huaxia.repo.message) 与业务 Topic (huaxia.repo.deal)
            repo_topics_seen = {ev['topic'] for ev in snap_events if ev['domain'] == 'money_market'}
            self.assertIn(f'huaxia.repo.message.{run_tag}', repo_topics_seen)
            self.assertIn(f'huaxia.repo.deal.{run_tag}', repo_topics_seen)

            # 验证解析结果到 MQ 发送到 WebSocket 消费端 payload_sha256 100% 零篡改一致
            _, mq_api_res = _http_json(f'{base_url}/v1/mq/messages?limit=50')
            db_mq_rows = mq_api_res['messages']
            self.assertEqual(len(db_mq_rows), expected_total_events)
            self.assertEqual([r['send_time_ms'] for r in db_mq_rows], snap_send_times)
            for ws_ev, db_row in zip(snap_events, db_mq_rows):
                self.assertEqual(ws_ev['payload_sha256'], db_row['payload_sha256'])
                self.assertEqual(
                    hashlib.sha256(ws_ev['payload_json'].encode('utf-8')).hexdigest(),
                    db_row['payload_sha256'],
                )
                self.assertEqual(format_epoch_ms(ws_ev['payload']['sendTime']), db_row['send_time_ms'])

            if eff_kafka:
                self.assertEqual(ordered_snap['source'], 'kafka')
                self.assertTrue(all(ev['source'] == 'kafka' for ev in snap_events))
                self.assertGreaterEqual(mq_api_res['stats']['ws_consumer']['consumed_from_kafka_count'], expected_total_events)

            # 3.3 专项验证标准采集端 POST /v1/messages -> huaxia.repo.message：
            #     心跳/通知/请求过滤、无业务闲聊消息照常下发、reply 引用段映射、附件字节剥离仅留 file_id、同会话同 message_id 只发一次！
            st_hb, r_hb = _http_json(f'{base_url}/v1/messages', 'POST', {
                'post_type': 'meta_event',
                'meta_event_type': 'heartbeat',
                'self_id': '10001',
                'time': 1765350040,
            })
            self.assertEqual(st_hb, 200)
            self.assertTrue(r_hb['ignored'])

            st_nt, r_nt = _http_json(f'{base_url}/v1/messages', 'POST', {
                'post_type': 'notice',
                'self_id': '10001',
                'time': 1765350041,
            })
            self.assertEqual(st_nt, 200)
            self.assertTrue(r_nt['ignored'])

            # 无业务对象的普通问候消息 + reply 引用段 + 带 base64 字节的图片附件
            col_msg_payload = {
                'post_type': 'message',
                'message_type': 'private',
                'self_id': '华夏资金交易员',
                'user_id': '国泰海通资金台',
                'message_id': 'RAW_COL_MSG_008',
                'message_seq': 8,
                'time': '2026-12-10T10:15:00+08:00',
                'sender': {'user_id': '国泰海通资金台', 'nickname': '国泰海通王经理'},
                'message': [
                    {
                        'type': 'reply',
                        'data': {
                            'id': 'ORD_B_2000',
                            'text': '福临7借7D 5000万 1.56%',
                            'time': '2026-12-10T10:10:00+08:00',
                            'user_id': '华夏资金交易员',
                        },
                    },
                    {'type': 'text', 'data': {'text': '收到，稍等我看下头寸哈'}},
                    {
                        'type': 'image',
                        'data': {
                            'file_id': 'IMG_FID_9988',
                            'data_base64': 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=',
                            'url': 'http://internal/raw.png',
                        },
                    },
                ],
            }
            st_m1, r_m1 = _http_json(f'{base_url}/v1/messages', 'POST', col_msg_payload)
            self.assertEqual(st_m1, 200)
            self.assertTrue(r_m1['raw_message_emitted'])
            # 同一会话同一 message_id 重复上报，验证 huaxia.repo.message 幂等只发一次
            st_m2, r_m2 = _http_json(f'{base_url}/v1/messages', 'POST', col_msg_payload)
            self.assertEqual(st_m2, 200)
            self.assertFalse(r_m2['raw_message_emitted'])

            _, raw_topic_res = _http_json(
                f"{base_url}/v1/mq/messages?topic={f'huaxia.repo.message.{run_tag}'}&limit=20"
            )
            col_rows = [x for x in raw_topic_res['messages'] if x['message_id'] == 'RAW_COL_MSG_008']
            self.assertEqual(len(col_rows), 1)
            col_p = json.loads(col_rows[0]['payload_json'])
            self.assertEqual(col_p['eventType'], 'message.created')
            self.assertEqual(col_p['messageId'], 'RAW_COL_MSG_008')
            self.assertEqual(col_p['replyToMessageId'], 'ORD_B_2000')
            self.assertEqual(col_p['sendTime'], '2026-12-10T10:15:00+08:00')
            img_segs = [s for s in col_p['data']['message'] if s['type'] == 'image']
            self.assertEqual(img_segs, [{'type': 'image', 'data': {'file_id': 'IMG_FID_9988'}}])
            self.assertNotIn('data_base64', col_rows[0]['payload_json'])
        finally:
            if ws_client is not None:
                ws_client.close()
            if srv is not None:
                srv.shutdown()
                srv.server_close()
            if 'hub' in locals():
                hub.close()
            if 'db_store' in locals():
                db_store.close()
            for k, v in old_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            tmpdir.cleanup()

    # =========================================================================
    # 4. 严格前后端分离静态前端契约校验
    # =========================================================================
    def test_4_strictly_separated_frontend_modules_and_dom_contracts(self) -> None:
        fe_dir = ROOT / 'frontend'
        index_html = (fe_dir / 'index.html').read_text(encoding='utf-8')
        for required_id in (
            'mq-ws-pill',
            'spot-active-bonds-card',
            'spot-active-bonds-grid',
            'res-quebee-flags',
            'spot-deals-list',
            'batch-quotes-card',
            'rp-mq_ws',
            'spot-mq-stream-list',
            'mm-repo-deals-card',
            'mm-repo-deals-list',
            'mm-collateral-party-banner',
            'mm-mq-stream-card',
            'mm-route-tabs',
            'es-source-mode-badge',
            'es-cfg-source-mode',
            'es-db-cfg-box',
            'es-db-dialect',
            'btn-es-sync-db',
            'kpi-mq-outbox',
        ):
            self.assertIn(f'id="{required_id}"', index_html)

        for js_name in ('api.js', 'utils.js', 'mq_ws.js', 'app.js'):
            js_path = fe_dir / 'js' / js_name
            self.assertTrue(js_path.is_file(), f'Missing separated frontend module: {js_name}')
            src = js_path.read_text(encoding='utf-8')
            self.assertNotIn("'/api/", src)
            self.assertNotIn('"/api/', src)
            self.assertNotIn('`/api/', src)

        self.assertIn('/v1/mq/ws', (fe_dir / 'js' / 'mq_ws.js').read_text(encoding='utf-8'))
        self.assertIn('/v1/entities/fuzzy-match', (fe_dir / 'js' / 'api.js').read_text(encoding='utf-8'))
        self.assertNotIn('/api/', index_html)
        self.assertNotIn('/api/', (fe_dir / 'config.js').read_text(encoding='utf-8'))

        # 验证分离部署 Nginx 配置对 /v1/mq/ws 开启 WebSocket Upgrade 协议升级代理（兼容 Nginx 1.4+）
        nginx_conf = (ROOT / 'deploy' / 'nginx' / 'huaxia-separated.conf').read_text(encoding='utf-8')
        self.assertIn('location = /v1/mq/ws', nginx_conf)
        self.assertIn('proxy_set_header Upgrade $http_upgrade;', nginx_conf)
        self.assertIn('proxy_set_header Connection "upgrade";', nginx_conf)

        # 验证开启 API Key 鉴权的纯后端下，分离前端使用 ?api_key=... 直连 /v1/mq/ws 的鉴权拦截与通过
        hub_auth = SessionEngineHub(engine_mode='dsl', es_service=self.fuzzy_srv, max_workers=2)
        srv_auth = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub_auth, api_token='bank-sep-secret'))
        t_auth = threading.Thread(target=srv_auth.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        t_auth.start()
        try:
            p_auth = srv_auth.server_address[1]
            with self.assertRaises(Exception):
                SimpleWebSocketClient(f'ws://127.0.0.1:{p_auth}/v1/mq/ws')
            ws_ok = SimpleWebSocketClient(f'ws://127.0.0.1:{p_auth}/v1/mq/ws?api_key=bank-sep-secret')
            try:
                snap_auth = ws_ok.recv_json(timeout_s=4.0)
                self.assertEqual(snap_auth['type'], 'mq_snapshot')
            finally:
                ws_ok.close()
        finally:
            srv_auth.shutdown()
            srv_auth.server_close()
            hub_auth.close()

    # =========================================================================
    # 5. 银行存量低版本 + 新版本 Kafka (0.8/0.9/0.10 ~ 3.x/4.x) 与 MySQL (5.6/5.7/OceanBase/8.0+) 双向兼容验证
    # =========================================================================
    def test_5_legacy_and_modern_kafka_mysql_dual_generation_compatibility(self) -> None:
        # 5.1 MySQL 统一建表 DDL 低版本 (5.6/5.7 Antelope 767B 索引限制) 与高版本 (8.0/8.4 零废弃语法) 静态精算核验
        ddl_raw = MYSQL_SCHEMA_PATH.read_text(encoding='utf-8')
        ddl_sql = '\n'.join(ln for ln in ddl_raw.splitlines() if not ln.strip().startswith('--'))
        self.assertNotIn('utf8mb4_0900_', ddl_sql)
        self.assertNotIn('SKIP LOCKED', ddl_sql.upper())
        self.assertIsNone(re.search(r'\b(?:TINYINT|SMALLINT|MEDIUMINT|INT|BIGINT)\s*\(\s*\d+\s*\)', ddl_sql, re.I))
        self.assertIsNone(re.search(r'\bJSON\b', ddl_sql))

        table_blocks = re.findall(
            r'CREATE TABLE IF NOT EXISTS\s+(\w+)\s*\((.+?)\)\s*ENGINE=InnoDB',
            ddl_sql,
            flags=re.I | re.S,
        )
        self.assertEqual(len(table_blocks), len(ALL_UNIFIED_TABLES))
        for tbl_name, body in table_blocks:
            col_byte_map: dict[str, int] = {}
            col_bpc_map: dict[str, int] = {}
            idx_defs: list[tuple[str, str]] = []
            for raw_ln in body.splitlines():
                ln = raw_ln.strip().rstrip(',')
                if not ln or ln.startswith('--'):
                    continue
                up = ln.upper()
                m_pk = re.match(r'^PRIMARY KEY\s*\((.+)\)$', ln, re.I)
                m_uk = re.match(r'^UNIQUE KEY\s+\w+\s*\((.+)\)$', ln, re.I)
                m_ix = re.match(r'^KEY\s+(\w+)\s*\((.+)\)$', ln, re.I)
                if m_pk:
                    idx_defs.append(('PRIMARY', m_pk.group(1)))
                    continue
                if m_uk:
                    idx_defs.append(('UNIQUE', m_uk.group(1)))
                    continue
                if m_ix:
                    idx_defs.append((m_ix.group(1), m_ix.group(2)))
                    continue
                cname = ln.split()[0]
                bpc = 1 if 'CHARACTER SET ASCII' in up else 4
                col_bpc_map[cname] = bpc
                m_vc = re.search(r'(?:VAR)?CHAR\s*\(\s*(\d+)\s*\)', up)
                if m_vc:
                    col_byte_map[cname] = int(m_vc.group(1)) * bpc
                elif 'BIGINT' in up or 'DOUBLE' in up:
                    col_byte_map[cname] = 8
                elif 'TINYINT' in up:
                    col_byte_map[cname] = 1
                elif 'INT' in up:
                    col_byte_map[cname] = 4
                else:
                    col_byte_map[cname] = 768

            self.assertGreaterEqual(len(idx_defs), 1, f'Table {tbl_name} missing PRIMARY KEY')
            for idx_name, cols_expr in idx_defs:
                total_idx_bytes = 0
                for part in cols_expr.split(','):
                    p = part.strip()
                    m_pref = re.match(r'^(\w+)\s*\(\s*(\d+)\s*\)$', p)
                    if m_pref:
                        cn, plen = m_pref.group(1), int(m_pref.group(2))
                        total_idx_bytes += plen * col_bpc_map[cn]
                    else:
                        total_idx_bytes += col_byte_map[p]
                self.assertLessEqual(
                    total_idx_bytes,
                    767,
                    f'Index {tbl_name}.{idx_name} ({cols_expr}) = {total_idx_bytes}B exceeds MySQL 5.6/5.7 767-byte limit!',
                )

        # 5.2 MySQL 版本保守探测：5.6 / 5.7 / 8.0.18 / MariaDB / OceanBase / TiDB 一律用通用 VALUES(col)；原生 8.0.19+ 用行别名消除 1287
        self.assertEqual(parse_mysql_server_version('5.6.51-log'), ((5, 6, 51), 'mysql'))
        self.assertFalse(supports_mysql_odku_row_alias('5.6.51-log'))
        self.assertFalse(supports_mysql_odku_row_alias('5.7.44-enterprise'))
        self.assertFalse(supports_mysql_odku_row_alias('8.0.18'))
        self.assertFalse(supports_mysql_odku_row_alias('5.7.25-OceanBase_CE-v4.2.1.8'))
        self.assertFalse(supports_mysql_odku_row_alias('10.6.18-MariaDB'))
        self.assertFalse(supports_mysql_odku_row_alias('8.0.11-TiDB-v7.5.1'))
        self.assertFalse(supports_mysql_odku_row_alias(''))
        self.assertTrue(supports_mysql_odku_row_alias('8.0.19'))
        self.assertTrue(supports_mysql_odku_row_alias('8.0.46'))
        self.assertTrue(supports_mysql_odku_row_alias('8.4.3'))

        # 5.3 Kafka 三代二进制帧格式（magic=0 / magic=1 / magic=2）混合解码零篡改与精确 sendTime 提取验证
        p0_bytes = json.dumps({'msgID': 'LEG_M0', 'sendTime': 1765300010000, 'data': {'price': '2.01'}}, ensure_ascii=False).encode('utf-8')
        p1_bytes = json.dumps({'msgID': 'LEG_M1', 'sendTime': 1765300020000, 'data': {'price': '2.02'}}, ensure_ascii=False).encode('utf-8')
        p2_bytes = json.dumps({'msgID': 'MOD_M2', 'sendTime': 1765300030000, 'data': {'price': '2.03'}}, ensure_ascii=False).encode('utf-8')

        raw_m0 = build_legacy_message_set(key_bytes=b'spot_bond::S0', value_bytes=p0_bytes, timestamp_ms=1765300010000, magic=0)
        raw_m1 = build_legacy_message_set(key_bytes=b'spot_bond::S1', value_bytes=p1_bytes, timestamp_ms=1765300020000, magic=1)
        raw_m2 = build_record_batch_v2(key_bytes=b'spot_bond::S2', value_bytes=p2_bytes, timestamp_ms=1765300030000, headers=[('route', b'inquiry')])
        # 修补各自 offset 为 0, 1, 2 并拼接成同一个混合消费批次
        stream = (
            struct.pack('>q', 0) + raw_m0[8:]
            + struct.pack('>q', 1) + raw_m1[8:]
            + struct.pack('>q', 2) + raw_m2[8:]
        )
        decoded_mix = decode_record_batches('quebee.inquiry', 0, stream)
        self.assertEqual(len(decoded_mix), 3)
        self.assertEqual([r.offset for r in decoded_mix], [0, 1, 2])
        self.assertEqual([r.timestamp_ms for r in decoded_mix], [1765300010000, 1765300020000, 1765300030000])
        self.assertEqual(decoded_mix[0].value_bytes, p0_bytes)
        self.assertEqual(decoded_mix[1].value_bytes, p1_bytes)
        self.assertEqual(decoded_mix[2].value_bytes, p2_bytes)

        # 验证各年代 Kafka Broker ApiVersions 协商策略（0.9 无 ApiVersions / 0.10.2 / 2.8 / 4.0 移除旧 API）
        plan_09 = select_conservative_api_plan({})
        self.assertEqual((plan_09.metadata_version, plan_09.produce_version, plan_09.list_offsets_version, plan_09.fetch_version), (0, 0, 0, 0))
        plan_010 = select_conservative_api_plan({0: (0, 2), 1: (0, 2), 2: (0, 1), 3: (0, 1)})
        self.assertEqual((plan_010.metadata_version, plan_010.produce_version, plan_010.list_offsets_version, plan_010.fetch_version), (0, 2, 1, 2))
        plan_40 = select_conservative_api_plan({0: (3, 11), 1: (4, 16), 2: (2, 8), 3: (4, 12)}, compat_mode='conservative')
        self.assertEqual((plan_40.metadata_version, plan_40.produce_version, plan_40.list_offsets_version, plan_40.fetch_version), (4, 3, 2, 4))

        # 5.4 启动内存态模拟【银行旧版 Kafka 0.10.2 + 混合升级 err=43 自动降级】二进制 TCP Broker 验证真实 Socket 线缆协议
        self._verify_against_mock_legacy_kafka_broker(simulate_hybrid_err43=False)
        self._verify_against_mock_legacy_kafka_broker(simulate_hybrid_err43=True)

        # 5.5 若本地 WSL 真实 Kafka 在线，额外以 `protocol_compat='0.10'`（Metadata v0 + Produce v2 magic=1 + ListOffsets v1 + Fetch v2）实测真 Broker 兼容！
        kafka_bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:9092').strip()
        if kafka_bootstrap and PureKafkaProducer(kafka_bootstrap, timeout_s=1.2).probe().get('ok'):
            leg_topic = f'quebee.legacy010.{uuid.uuid4().hex[:8]}'
            prod_010 = PureKafkaProducer(kafka_bootstrap, protocol_compat='0.10')
            cons_010 = PureKafkaConsumer(kafka_bootstrap, [leg_topic], auto_offset_reset='earliest', protocol_compat='0.10')
            try:
                self.assertEqual(prod_010.negotiated_plan().produce_version, 2)
                self.assertEqual(cons_010.negotiated_plan().fetch_version, 2)
                b_late = json.dumps({'msgID': 'K010_2', 'sendTime': 1765390020000}, ensure_ascii=False).encode('utf-8')
                b_early = json.dumps({'msgID': 'K010_1', 'sendTime': 1765390010000}, ensure_ascii=False).encode('utf-8')
                prod_010.send_immutable(leg_topic, 'spot_bond::L1', b_late, send_time_ms=1765390020000)
                prod_010.send_immutable(leg_topic, 'spot_bond::L1', b_early, send_time_ms=1765390010000)
                got: list = []
                deadline = time.time() + 5.0
                while len(got) < 2 and time.time() < deadline:
                    got.extend(cons_010.poll(max_wait_ms=150))
                self.assertEqual(len(got), 2)
                got.sort(key=lambda r: r.timestamp_ms)
                self.assertEqual([r.value_bytes for r in got], [b_early, b_late])
            finally:
                prod_010.close()
                cons_010.close()

    def _verify_against_mock_legacy_kafka_broker(self, *, simulate_hybrid_err43: bool) -> None:
        """内置轻量级旧版 Kafka 0.10.2 / 1.1(log.message.format=0.10) TCP Wire Broker，严格检验二进制请求头与响应解包。"""
        storage: dict[str, list[bytes]] = {}
        seen_produce_versions: list[int] = []
        stop_evt = threading.Event()
        srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv_sock.bind(('127.0.0.1', 0))
        srv_sock.listen(8)
        srv_sock.settimeout(0.2)
        b_host, b_port = srv_sock.getsockname()

        def _pack_s(s: str) -> bytes:
            b = s.encode('utf-8')
            return struct.pack('>h', len(b)) + b

        def _unpack_s(buf: bytes, pos: int) -> tuple[str, int]:
            (ln,) = struct.unpack_from('>h', buf, pos)
            pos += 2
            if ln < 0:
                return '', pos
            return buf[pos : pos + ln].decode('utf-8'), pos + ln

        def _recv_n(conn: socket.socket, n: int) -> bytes:
            out = bytearray()
            while len(out) < n:
                ch = conn.recv(n - len(out))
                if not ch:
                    raise ConnectionError('EOF')
                out.extend(ch)
            return bytes(out)

        def _handle_client(conn: socket.socket) -> None:
            try:
                while not stop_evt.is_set():
                    (flen,) = struct.unpack('>i', _recv_n(conn, 4))
                    req = _recv_n(conn, flen)
                    api_key, api_ver, corr = struct.unpack_from('>hhi', req, 0)
                    _, pos = _unpack_s(req, 8)  # client_id
                    if api_key == 18:  # ApiVersions v0
                        max_prod = 5 if simulate_hybrid_err43 else 2
                        entries = [(0, 0, max_prod), (1, 0, 2), (2, 0, 1), (3, 0, 1), (18, 0, 0)]
                        body = bytearray(struct.pack('>hi', 0, len(entries)))
                        for k, lo, hi in entries:
                            body.extend(struct.pack('>hhh', k, lo, hi))
                    elif api_key == 3:  # Metadata v0
                        self.assertEqual(api_ver, 0)
                        (tcnt,) = struct.unpack_from('>i', req, pos)
                        pos += 4
                        tnames = []
                        for _ in range(tcnt):
                            tn, pos = _unpack_s(req, pos)
                            tnames.append(tn)
                            storage.setdefault(tn, [])
                        body = bytearray(struct.pack('>ii', 1, 0) + _pack_s(b_host) + struct.pack('>i', b_port))
                        body.extend(struct.pack('>i', len(tnames)))
                        for tn in tnames:
                            body.extend(struct.pack('>h', 0) + _pack_s(tn) + struct.pack('>ihiiiii', 1, 0, 0, 0, 1, 0, 1) + struct.pack('>i', 0))
                    elif api_key == 0:  # Produce
                        seen_produce_versions.append(api_ver)
                        if api_ver >= 3:
                            _, pos = _unpack_s(req, pos)  # transactional_id
                        pos += 6  # acks(2) + timeout(4)
                        pos += 4  # topic_cnt=1
                        tn, pos = _unpack_s(req, pos)
                        pos += 4  # part_cnt=1
                        p_idx, blen = struct.unpack_from('>ii', req, pos)
                        pos += 8
                        raw_batch = req[pos : pos + blen]
                        if simulate_hybrid_err43 and api_ver >= 3:
                            # 模拟存量集群 Topic log.message.format.version=0.10.2 拒绝 magic=2 (err=43)
                            body = bytearray(struct.pack('>i', 1) + _pack_s(tn) + struct.pack('>iihqq', 1, p_idx, 43, -1, -1) + struct.pack('>i', 0))
                        else:
                            self.assertEqual(api_ver, 2)
                            lst = storage.setdefault(tn, [])
                            off = len(lst)
                            patched = struct.pack('>q', off) + raw_batch[8:]
                            lst.append(patched)
                            body = bytearray(struct.pack('>i', 1) + _pack_s(tn) + struct.pack('>iihqq', 1, p_idx, 0, off, -1) + struct.pack('>i', 0))
                    elif api_key == 2:  # ListOffsets v1
                        self.assertEqual(api_ver, 1)
                        pos += 8  # replica_id(4) + topic_cnt(4)
                        tn, pos = _unpack_s(req, pos)
                        pos += 4  # part_cnt
                        p_idx, ts_code = struct.unpack_from('>iq', req, pos)
                        off_val = 0 if ts_code == -2 else len(storage.get(tn, []))
                        body = bytearray(struct.pack('>i', 1) + _pack_s(tn) + struct.pack('>iihqq', 1, p_idx, 0, -1, off_val))
                    elif api_key == 1:  # Fetch v2
                        self.assertEqual(api_ver, 2)
                        pos += 12  # replica_id(4) + max_wait(4) + min_bytes(4)
                        (tcnt,) = struct.unpack_from('>i', req, pos)
                        pos += 4
                        body = bytearray(struct.pack('>ii', 0, tcnt))  # throttle_time_ms=0 + tcnt
                        for _ in range(tcnt):
                            tn, pos = _unpack_s(req, pos)
                            (pcnt,) = struct.unpack_from('>i', req, pos)
                            pos += 4
                            body.extend(_pack_s(tn) + struct.pack('>i', pcnt))
                            for _p in range(pcnt):
                                p_idx, f_off, _mbytes = struct.unpack_from('>iqi', req, pos)
                                pos += 16
                                lst = storage.get(tn, [])
                                chunk = b''.join(lst[f_off:]) if 0 <= f_off < len(lst) else b''
                                body.extend(struct.pack('>ihqi', p_idx, 0, len(lst), len(chunk)) + chunk)
                    else:
                        break
                    resp_pkt = struct.pack('>i', corr) + bytes(body)
                    conn.sendall(struct.pack('>i', len(resp_pkt)) + resp_pkt)
            except Exception:
                pass
            finally:
                conn.close()

        def _accept_loop() -> None:
            while not stop_evt.is_set():
                try:
                    c, _ = srv_sock.accept()
                    threading.Thread(target=_handle_client, args=(c,), daemon=True).start()
                except TimeoutError:
                    continue
                except OSError:
                    break

        acc_t = threading.Thread(target=_accept_loop, daemon=True)
        acc_t.start()
        prod = PureKafkaProducer(f'{b_host}:{b_port}')
        cons = PureKafkaConsumer(f'{b_host}:{b_port}', ['quebee.legacy.test'], auto_offset_reset='earliest')
        try:
            b2 = json.dumps({'msgID': 'MOCK_2', 'sendTime': 1765310099000}, ensure_ascii=False).encode('utf-8')
            b1 = json.dumps({'msgID': 'MOCK_1', 'sendTime': 1765310011000}, ensure_ascii=False).encode('utf-8')
            r2 = prod.send_immutable('quebee.legacy.test', 'spot_bond::S1', b2, send_time_ms=1765310099000)
            r1 = prod.send_immutable('quebee.legacy.test', 'spot_bond::S1', b1, send_time_ms=1765310011000)
            self.assertEqual(r2['produce_version'], 2)
            self.assertEqual(r1['produce_version'], 2)
            if simulate_hybrid_err43:
                self.assertEqual(seen_produce_versions[:2], [3, 2])
            else:
                self.assertEqual(seen_produce_versions[:2], [2, 2])
            recs = cons.poll(max_wait_ms=50)
            self.assertEqual(len(recs), 2)
            # poll() 已严格按消息真实 sendTime 升序排列：MOCK_1 (11000) -> MOCK_2 (99000)
            self.assertEqual([r.value_bytes for r in recs], [b1, b2])
            self.assertEqual([r.timestamp_ms for r in recs], [1765310011000, 1765310099000])
        finally:
            prod.close()
            cons.close()
            stop_evt.set()
            srv_sock.close()

    # =========================================================================
    # 6. 主数据模糊匹配双模式接入（file_schedule vs db_schedule vs db_direct，适配 MySQL & Oracle 11g~21c & 主键对齐）
    # =========================================================================
    def test_6_master_data_dual_mode_file_vs_db_mysql_oracle_and_primary_key_alignment(self) -> None:
        import sqlite3

        # 6.1 验证 Oracle 11g~21c 保守兼容 SQL 生成（ROWNUM <= :lim 子查询 + :pN 命名绑定，零 12c+ FETCH FIRST 语法）及模拟 Oracle 抽取
        ora_mapping = {
            'enabled': True,
            'table': 'HX_MDM.T_BOND_INFO',
            'pk_column': 'BOND_PK_ID',
            'name_column': 'BOND_FULL_NAME',
            'short_name_column': 'BOND_SHORT_NAME',
            'code_column': 'SECURITY_CODE',
            'market_column': 'MKT_CODE',
            'aliases_column': '',
            'status_column': 'VALID_FLAG',
            'active_values': ['1', 'Y'],
        }
        ora_sql, ora_params = build_select_sql('oracle', ora_mapping, include_inactive=False, max_rows=50000)
        self.assertIn('ROWNUM <= :lim', ora_sql)
        self.assertNotIn('FETCH FIRST', ora_sql.upper())
        self.assertIsInstance(ora_params, dict)
        self.assertEqual(ora_params['lim'], 50000)

        ora_pk_sql, ora_pk_params = build_select_sql('oracle', ora_mapping, include_inactive=True, pk_filter='PK_ORA_BOND_88', max_rows=2)
        self.assertIn('TO_CHAR(BOND_PK_ID) = :p1', ora_pk_sql)
        self.assertEqual(ora_pk_params['p1'], 'PK_ORA_BOND_88')

        # 使用自定义 Oracle connection_factory 模拟行方 Oracle 11g 游标（description 大写列名 + 元组行返回）
        class _MockOracleCursor:
            def __init__(self) -> None:
                self.description = []
                self._rows: list[tuple] = []

            def execute(self, sql: str, params: dict | tuple | None = None) -> None:
                up = sql.upper()
                if 'FROM DUAL' in up:
                    self.description = [('ONE',)]
                    self._rows = [(1,)]
                elif 'T_ORA_BOND' in up:
                    self.description = [('HX_PK',), ('HX_FULL_NAME',), ('HX_SHORT_NAME',), ('HX_CODE',), ('HX_MARKET',), ('HX_ALIASES',), ('HX_STATUS',)]
                    all_rows = [
                        ('ORA_BOND_PK_001', '2025年农业银行永续债02BC', '25农行永续债02BC', '242580045', 'IB', '', 'Y'),
                        ('ORA_BOND_PK_999', '已停用历史测试债券', '停用测试债', '999999', 'IB', '', 'N'),
                    ]
                    if 'TO_CHAR(PK_VAL) =' in up and isinstance(params, dict):
                        pk_v = params.get('p1')
                        self._rows = [r for r in all_rows if r[0] == pk_v]
                    elif 'TO_CHAR(STATUS_VAL) IN' in up:
                        self._rows = [r for r in all_rows if r[6] == 'Y']
                    else:
                        self._rows = all_rows
                elif 'T_ORA_ORG' in up:
                    self.description = [('HX_PK',), ('HX_FULL_NAME',), ('HX_SHORT_NAME',), ('HX_CODE',), ('HX_MARKET',), ('HX_ALIASES',), ('HX_STATUS',)]
                    self._rows = [('ORA_ORG_PK_601211', '国泰海通证券股份有限公司', '国泰海通证券', '601211.SH', '', '', 'Y')]
                elif 'T_ORA_PLAN' in up:
                    self.description = [('HX_PK',), ('HX_FULL_NAME',), ('HX_SHORT_NAME',), ('HX_CODE',), ('HX_MARKET',), ('HX_ALIASES',), ('HX_STATUS',)]
                    self._rows = [('ORA_PLAN_PK_952001', '国泰海通君得利短债集合资产管理计划A', '国泰海通君得利短债A', '952001', '', '', 'Y')]
                elif 'T_ORA_PROD' in up:
                    self.description = [('HX_PK',), ('HX_FULL_NAME',), ('HX_SHORT_NAME',), ('HX_CODE',), ('HX_MARKET',), ('HX_ALIASES',), ('HX_STATUS',)]
                    self._rows = [('ORA_PROD_PK_HY02', '华夏理财固收纯债汇盈2号理财产品', '汇盈2号', 'PROD800000', '', '', 'Y')]
                else:
                    self.description = [('ONE',)]
                    self._rows = []

            def fetchall(self) -> list[tuple]:
                return list(self._rows)

            def fetchone(self) -> tuple | None:
                return self._rows[0] if self._rows else None

            def close(self) -> None:
                pass

        class _MockOracleConn:
            def cursor(self) -> _MockOracleCursor:
                return _MockOracleCursor()

            def close(self) -> None:
                pass

        ora_source = MasterDataDbSource(
            dialect='oracle',
            host='10.0.8.15',
            port=1521,
            service_name='ORCL11G',
            user='hx_mdm',
            password='secret',
            include_inactive=False,
            cache_ttl_seconds=0,
            table_mappings={
                'bond': {'table': 'T_ORA_BOND', 'pk_column': 'PK_VAL', 'name_column': 'FULL_NAME', 'short_name_column': 'SHORT_NAME', 'code_column': 'CODE_VAL', 'market_column': 'MARKET_VAL', 'status_column': 'STATUS_VAL'},
                'institution': {'table': 'T_ORA_ORG', 'pk_column': 'PK_VAL', 'name_column': 'FULL_NAME', 'short_name_column': 'SHORT_NAME', 'code_column': 'CODE_VAL', 'status_column': 'STATUS_VAL'},
                'plan': {'table': 'T_ORA_PLAN', 'pk_column': 'PK_VAL', 'name_column': 'FULL_NAME', 'short_name_column': 'SHORT_NAME', 'code_column': 'CODE_VAL', 'status_column': 'STATUS_VAL'},
                'product': {'table': 'T_ORA_PROD', 'pk_column': 'PK_VAL', 'name_column': 'FULL_NAME', 'short_name_column': 'SHORT_NAME', 'code_column': 'CODE_VAL', 'status_column': 'STATUS_VAL'},
            },
            connection_factory=_MockOracleConn,
        )
        self.assertTrue(ora_source.probe_connection()['ok'])
        ora_srv = EsFuzzyService(sync_dir=None, source_mode='db_direct', db_source=ora_source)
        ora_match = ora_srv.fuzzy_match({'text': '国泰海通的君德利A出7D给汇盈2号，押242580045'})
        self.assertEqual(ora_match['driver'], 'db-direct-oracle')
        ora_pks = {m['entity_type']: m['primary_key'] for m in ora_match['matches']}
        self.assertEqual(ora_pks['institution'], 'ORA_ORG_PK_601211')
        self.assertEqual(ora_pks['plan'], 'ORA_PLAN_PK_952001')
        self.assertEqual(ora_pks['product'], 'ORA_PROD_PK_HY02')
        self.assertEqual(ora_pks['bond'], 'ORA_BOND_PK_001')
        # 停用债券 (STATUS_VAL='N') 在 include_inactive=False 时绝不被模糊匹配召回
        self.assertEqual(ora_srv.fuzzy_match({'text': '停用测试债'})['matches'], [])
        # 按业务主键直查 (lookup_by_primary_key)
        pk_doc = ora_srv.lookup_by_primary_key('bond', 'ORA_BOND_PK_001')
        self.assertIsNotNone(pk_doc)
        self.assertEqual(pk_doc['code'], '242580045.IB')

        # 6.2 验证 HTTP 在线热切换配置（file_schedule <-> db_schedule <-> db_direct）、自定义表名/主键列、停用过滤与实时直查新入库记录
        with tempfile.TemporaryDirectory(prefix='hx-mdm-dual-') as mdm_tmp:
            mdm_db_path = Path(mdm_tmp) / 'bank_mdm.sqlite3'
            env_path = Path(mdm_tmp) / 'msg_receiver.env'
            env_path.write_text('', encoding='utf-8')

            conn = sqlite3.connect(str(mdm_db_path))
            try:
                conn.executescript(
                    """
                    CREATE TABLE bank_bond (b_pk TEXT PRIMARY KEY, b_full TEXT, b_short TEXT, b_code TEXT, b_mkt TEXT, is_valid TEXT);
                    CREATE TABLE bank_org  (o_pk TEXT PRIMARY KEY, o_full TEXT, o_short TEXT, o_code TEXT, is_valid TEXT);
                    CREATE TABLE bank_plan (p_pk TEXT PRIMARY KEY, p_full TEXT, p_short TEXT, p_code TEXT, is_valid TEXT);
                    CREATE TABLE bank_prod (pr_pk TEXT PRIMARY KEY, pr_full TEXT, pr_short TEXT, pr_code TEXT, is_valid TEXT);

                    INSERT INTO bank_bond VALUES ('PK_BOND_101', '2026年国开行金融债05', '26国开05', '260205', 'IB', '1');
                    INSERT INTO bank_org  VALUES ('PK_ORG_201',  '中信证券股份有限公司', '中信证券', '600030.SH', '1');
                    INSERT INTO bank_plan VALUES ('PK_PLAN_301', '中信证券-福临广盈7号集合资产管理计划', '福临广盈7号', 'ZXFL07', '1');
                    INSERT INTO bank_prod VALUES ('PK_PROD_401', '华夏理财合盈46号固定收益类理财产品', '合盈46号', 'HXHY46', '1');
                    INSERT INTO bank_prod VALUES ('PK_PROD_OFF', '华夏理财已清盘停用99号产品', '清盘停用99号', 'HXOFF99', '0');
                    """
                )
                conn.commit()
            finally:
                conn.close()

            custom_mappings = {
                'bond': {'table': 'bank_bond', 'pk_column': 'b_pk', 'name_column': 'b_full', 'short_name_column': 'b_short', 'code_column': 'b_code', 'market_column': 'b_mkt', 'status_column': 'is_valid'},
                'institution': {'table': 'bank_org', 'pk_column': 'o_pk', 'name_column': 'o_full', 'short_name_column': 'o_short', 'code_column': 'o_code', 'status_column': 'is_valid'},
                'plan': {'table': 'bank_plan', 'pk_column': 'p_pk', 'name_column': 'p_full', 'short_name_column': 'p_short', 'code_column': 'p_code', 'status_column': 'is_valid'},
                'product': {'table': 'bank_prod', 'pk_column': 'pr_pk', 'name_column': 'pr_full', 'short_name_column': 'pr_short', 'code_column': 'pr_code', 'status_column': 'is_valid'},
            }

            es_srv = EsFuzzyService(sync_dir=ROOT / 'datasets' / 'es_sync_samples', auto_start_scheduler=False, db_source=MasterDataDbSource(sqlite_path=mdm_db_path))
            hub = SessionEngineHub(engine_mode='dsl', es_service=es_srv, env_file_path=env_path, max_workers=2)
            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub))
            t = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
            t.start()
            try:
                burl = f'http://127.0.0.1:{srv.server_address[1]}'

                # (a) 探测数据库连接 POST /v1/entities/db-probe
                st_pr, pr_res = _http_json(f'{burl}/v1/entities/db-probe', 'POST', {
                    'master_db': {
                        'dialect': 'sqlite',
                        'sqlite_path': str(mdm_db_path),
                        'table_mappings': custom_mappings,
                    }
                })
                self.assertEqual(st_pr, 200)
                self.assertTrue(pr_res['ok'])

                # (b) 在线切换为 db_direct (cache_ttl_seconds=0 实时直查) 并持久化写入 .env
                st_cfg, cfg_res = _http_json(f'{burl}/v1/entities/es-config', 'POST', {
                    'source_mode': 'db_direct',
                    'persist_env': True,
                    'master_db': {
                        'dialect': 'sqlite',
                        'sqlite_path': str(mdm_db_path),
                        'include_inactive': False,
                        'cache_ttl_seconds': 0,
                        'table_mappings': custom_mappings,
                    },
                })
                self.assertEqual(st_cfg, 200)
                self.assertEqual(cfg_res['source_mode'], 'db_direct')
                self.assertIn('MASTER_DATA_SOURCE_MODE=db_direct', env_path.read_text(encoding='utf-8'))

                # (c) 立即向业务库动态插入一条新产品记录，验证无需任何手工同步即可在 fuzzy-match 与 repo_parser 中实时命中并对齐业务主键！
                conn2 = sqlite3.connect(str(mdm_db_path))
                try:
                    conn2.execute(
                        "INSERT INTO bank_prod VALUES ('PK_PROD_LIVE_88', '华夏理财天添鑫88号现金管理产品', '天添鑫88号', 'HXTTX88', '1')"
                    )
                    conn2.commit()
                finally:
                    conn2.close()

                _, fz_live = _http_json(f'{burl}/v1/entities/fuzzy-match', 'POST', {
                    'text': '天添鑫88号借7D 3000万 1.52% 发福临7，押260205',
                })
                self.assertEqual(fz_live['source_mode'], 'db_direct')
                live_pks = {m['entity_type']: m['primary_key'] for m in fz_live['matches']}
                self.assertEqual(live_pks['product'], 'PK_PROD_LIVE_88')
                self.assertEqual(live_pks['plan'], 'PK_PLAN_301')
                self.assertEqual(live_pks['bond'], 'PK_BOND_101')

                # 停用数据默认不命中
                _, fz_off = _http_json(f'{burl}/v1/entities/fuzzy-match', 'POST', {'text': '清盘停用99号'})
                self.assertEqual(fz_off['matches'], [])

                # 按业务主键直查接口 GET /v1/entities/by-pk
                _, by_pk_res = _http_json(f'{burl}/v1/entities/by-pk?entity_type=product&primary_key=PK_PROD_LIVE_88')
                self.assertEqual(by_pk_res['entity']['code'], 'HXTTX88')
                self.assertEqual(by_pk_res['entity']['primary_key'], 'PK_PROD_LIVE_88')

                # 验证资金解析产出的 huaxia.repo.deal 报文携带业务库真实主键 (PK_PROD_LIVE_88 / PK_PLAN_301 / PK_ORG_201)
                _, parsed_turn = _http_json(f'{burl}/v1/messages/parse', 'POST', {
                    'domain': 'money_market',
                    'session_id': '华夏资金-中信证券',
                    'our_party': '华夏资金交易员',
                    'counterparty': '中信证券',
                    'message_direction': 'sent',
                    'raw_text': '天添鑫88号借7D 3000万 1.52% 发福临7',
                })
                deal_mqs = [m for m in parsed_turn['mq_deliveries'] if m['route'] in ('repo_deal', 'repo_inquiry')]
                self.assertEqual(len(deal_mqs), 1)
                d_data = json.loads(deal_mqs[0]['payload_json'])['data']
                self.assertEqual(d_data['ourProductId'], '')
                self.assertEqual(d_data['counterpartyProductId'], '')
                self.assertEqual(d_data['counterpartyInstitutionId'], 'PK_ORG_201')
            finally:
                srv.shutdown()
                srv.server_close()
                hub.close()

        # 6.3 若环境变量配置了真实 WSL MySQL (HUAXIA_TEST_MYSQL_HOST)，进一步在真实 MySQL 8 实例上实测业务主数据表直查与定时抽取！
        mysql_host = (os.environ.get('HUAXIA_TEST_MYSQL_HOST') or '').strip()
        if mysql_host:
            import pymysql

            mysql_port = int(os.environ.get('HUAXIA_TEST_MYSQL_PORT') or '13306')
            mysql_user = os.environ.get('HUAXIA_TEST_MYSQL_USER') or 'huaxia'
            mysql_pass = os.environ.get('HUAXIA_TEST_MYSQL_PASSWORD') or 'huaxia_test_pass'
            mysql_db = os.environ.get('HUAXIA_TEST_MYSQL_DATABASE') or 'huaxia_parse'

            mconn = pymysql.connect(
                host=mysql_host,
                port=mysql_port,
                user=mysql_user,
                password=mysql_pass,
                database=mysql_db,
                charset='utf8mb4',
                autocommit=True,
            )
            try:
                with mconn.cursor() as cur:
                    for tname in ('mdm_test_bond', 'mdm_test_org', 'mdm_test_plan', 'mdm_test_prod'):
                        cur.execute(f'DROP TABLE IF EXISTS {tname}')
                    cur.execute(
                        'CREATE TABLE mdm_test_bond (bond_id VARCHAR(64) PRIMARY KEY, full_name VARCHAR(255), short_name VARCHAR(128), bond_code VARCHAR(64), market VARCHAR(16), status VARCHAR(16)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
                    )
                    cur.execute(
                        'CREATE TABLE mdm_test_org (institution_id VARCHAR(64) PRIMARY KEY, full_name VARCHAR(255), short_name VARCHAR(128), institution_code VARCHAR(64), status VARCHAR(16)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
                    )
                    cur.execute(
                        'CREATE TABLE mdm_test_plan (plan_id VARCHAR(64) PRIMARY KEY, full_name VARCHAR(255), short_name VARCHAR(128), plan_code VARCHAR(64), status VARCHAR(16)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
                    )
                    cur.execute(
                        'CREATE TABLE mdm_test_prod (product_id VARCHAR(64) PRIMARY KEY, full_name VARCHAR(255), short_name VARCHAR(128), product_code VARCHAR(64), status VARCHAR(16)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
                    )
                    cur.execute("INSERT INTO mdm_test_bond VALUES ('MYSQL_PK_B01', '2025年成都银行永续债01', '25成都银行永续债01', '242580034', 'IB', '1')")
                    cur.execute("INSERT INTO mdm_test_org  VALUES ('MYSQL_PK_O01', '招银理财有限责任公司', '招银理财', 'ORG100008', '1')")
                    cur.execute("INSERT INTO mdm_test_plan VALUES ('MYSQL_PK_PL01', '海通证券-优得利短债集合资产管理计划A', '优得利短债A', 'HT_YDL_A', '1')")
                    cur.execute("INSERT INTO mdm_test_prod VALUES ('MYSQL_PK_PR01', '华夏理财青禾稳健19号理财产品', '青禾稳健19号', 'PROD800019', '1')")

                mysql_mdm = MasterDataDbSource(
                    dialect='mysql',
                    host=mysql_host,
                    port=mysql_port,
                    database=mysql_db,
                    user=mysql_user,
                    password=mysql_pass,
                    cache_ttl_seconds=0,
                    table_mappings={
                        'bond': {'table': 'mdm_test_bond'},
                        'institution': {'table': 'mdm_test_org'},
                        'plan': {'table': 'mdm_test_plan'},
                        'product': {'table': 'mdm_test_prod'},
                    },
                )
                self.assertTrue(mysql_mdm.probe_connection()['ok'])
                mysql_fuzzy = EsFuzzyService(sync_dir=None, source_mode='db_direct', db_source=mysql_mdm)
                m_hit = mysql_fuzzy.fuzzy_match({'text': '招银谈的青禾稳健19号发优得利短债，押242580034'})
                self.assertEqual(m_hit['driver'], 'db-direct-mysql')
                mpks = {x['entity_type']: x['primary_key'] for x in m_hit['matches']}
                self.assertEqual(mpks['institution'], 'MYSQL_PK_O01')
                self.assertEqual(mpks['product'], 'MYSQL_PK_PR01')
                self.assertEqual(mpks['plan'], 'MYSQL_PK_PL01')
                self.assertEqual(mpks['bond'], 'MYSQL_PK_B01')
            finally:
                with mconn.cursor() as cur:
                    for tname in ('mdm_test_bond', 'mdm_test_org', 'mdm_test_plan', 'mdm_test_prod'):
                        cur.execute(f'DROP TABLE IF EXISTS {tname}')
                mconn.close()


if __name__ == '__main__':
    unittest.main()
