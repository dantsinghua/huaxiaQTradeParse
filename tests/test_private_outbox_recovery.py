"""发件箱故障注入。所有报文均留在本进程，未连接 Kafka。"""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from huaxia.kafka_wire import _ProduceNotSent
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.persistence import UnifiedRelationalStore


class Producer:
    def __init__(self):
        self.calls = []
        self.reply = {'partition': 0, 'offset': 11}

    def send_immutable(self, topic, key, data, **unused):
        self.calls.append((topic, key, data))
        if isinstance(self.reply, BaseException):
            raise self.reply
        return self.reply


def batch(token):
    data = json.dumps(dict(immutable=token,sendTime=1789123456700))
    item = dict(mq_message_id=token, topic='local.test.events', route='repo_deal',
                parser_service='repo_parser', message_id='m1', partition_key='a',
                payload_json=data, payload_sha256=hashlib.sha256(data.encode()).hexdigest())
    return dict(domain='money_market',session_id='a',session_epoch='e',turn_no=1,mq_messages=[item])


class OutboxRecovery(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/'local.sqlite3'
        self.db=UnifiedRelationalStore.from_sqlite(self.path)
        self.addCleanup(self.db.close)
        self.transport=Producer()
        self.tx=MqQueuePublisher(db_store=self.db,kafka_producer=self.transport)

    def test_unconfirmed_commit_after_kafka_never_auto_or_manually_replays(self):
        for mode in ('direct','staged','retry'):
            with self.subTest(mode=mode):
                args=batch(mode)
                if mode!='direct':
                    staged=MqQueuePublisher(db_store=self.db)
                    staged.enqueue_prebuilt_messages(**args)
                sends=len(self.transport.calls)
                with patch.object(self.db,'finish_mq_outbox_delivery',side_effect=OSError('disk')):
                    with self.assertRaises(OSError):
                        if mode=='direct':
                            self.tx.enqueue_prebuilt_messages(**args)
                        elif mode=='staged':
                            self.tx.drain()
                        else:
                            self.tx.retry_by_id(mode)
                self.assertEqual(len(self.transport.calls),sends+1)
                with self.db._driver.transaction(write=True) as cur:
                    cur.execute('UPDATE hx_mq_outbox SET lease_until_ms=1 WHERE mq_message_id=?',(mode,))
                other=UnifiedRelationalStore.from_sqlite(self.path,auto_init=False)
                try:
                    new=MqQueuePublisher(db_store=other,kafka_producer=self.transport)
                    self.assertEqual(other.get_mq_outbox_record(mode)['status'],'outcome_unknown')
                    self.assertEqual(new.drain()['drained'],0)
                    self.assertEqual(new.retry_by_id(mode)['status'],'outcome_unknown')
                    self.assertEqual(new.enqueue_prebuilt_messages(**args)[0]['status'],'outcome_unknown')
                finally:
                    other.close()
                self.assertEqual(len(self.transport.calls),sends+1)

    def test_ack_shape_and_timeout_unknown_but_not_sent_can_retry(self):
        for index, reply in enumerate(({}, None, TimeoutError('no result'))):
            self.transport.reply=reply
            rec=self.tx.enqueue_prebuilt_messages(**batch('ack'+str(index)))[0]
            self.assertEqual(rec['status'],'outcome_unknown')
        self.transport.reply=_ProduceNotSent('not sent')
        self.assertEqual(self.tx.enqueue_prebuilt_messages(**batch('retry'))[0]['status'],'retry_pending')
        self.transport.reply={'partition': 2, 'offset': 3}
        self.assertEqual(self.tx.retry_by_id('retry')['status'],'published')
        self.assertEqual(len(self.transport.calls),5)

    def test_cannot_start_write_after_losing_claim(self):
        self.assertTrue(hasattr(self.db,'mark_kafka_write_started'))
        before=MqQueuePublisher(db_store=self.db).enqueue_prebuilt_messages(**batch('stale'))[0]
        claimed=self.db.claim_mq_outbox_record('stale')
        with self.db._driver.transaction(write=True) as cur:
            cur.execute('UPDATE hx_mq_outbox SET lease_until_ms=1 WHERE mq_message_id=?',('stale',))
        stale=self.tx._publish_record(claimed,claimed=True,force=False)
        self.assertFalse(stale[1])
        self.assertFalse(self.transport.calls)
        self.assertEqual(self.tx.retry_by_id('stale')['status'],'published')
        self.assertFalse(self.db.mark_kafka_write_started('stale',claimed['claim_token']))
        again=self.db.get_mq_outbox_record('stale')
        self.assertEqual(again['payload_sha256'],before['payload_sha256'])
        self.assertEqual(again['status'],'published')


if __name__=='__main__':
    unittest.main()
