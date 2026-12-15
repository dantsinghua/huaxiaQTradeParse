"""长券单的同一批只读检索不应逐轮重复。"""
from unittest import TestCase

from huaxia.tester_batch import _MoneyLookup


class LookupWindowTests(TestCase):
    def test_history_replays_more_than_one_hundred_bonds_without_new_calls(self):
        class Receiver:
            def __init__(self):
                self.calls = 0

            def call(self, method, path, payload):
                self.calls += 1
                return 200, {'matches': [{'code': payload['text'] + '.IB'}]}

        receiver = Receiver()
        service = _MoneyLookup(receiver)
        queries = [{'text': str(9910000 + n), 'entity_types': ['bond'], 'size': 100} for n in range(240)]
        original = [service.fuzzy_match(q)['matches'] for q in queries]
        for n in range(129):
            service.fuzzy_match({'text': str(n), 'entity_types': ['bond', 'plan'], 'size': 40})
        calls = receiver.calls
        self.assertEqual([service.fuzzy_match(q)['matches'] for q in queries], original)
        self.assertEqual(calls, receiver.calls)
        _MoneyLookup(receiver).fuzzy_match(queries[0])
        self.assertEqual(receiver.calls, calls + 1)

    def test_transient_failure_retries_and_candidates_stay_bounded(self):
        class Receiver:
            def __init__(self):
                self.calls = 0

            def call(self, method, path, payload):
                self.calls += 1
                if self.calls == 1:
                    raise TimeoutError
                return 200, {'matches': [{'code': str(i)} for i in range(100)]}

        receiver = Receiver()
        service = _MoneyLookup(receiver)
        q = {'text': '9900000', 'entity_types': ['bond'], 'size': 100}
        self.assertFalse(service.fuzzy_match(q)['matches'])
        self.assertEqual(len(service.fuzzy_match(q)['matches']), 100)
        for n in range(100):
            service.fuzzy_match({**q, 'text': str(9920000 + n)})
        calls = receiver.calls
        service.fuzzy_match(q)
        self.assertEqual(receiver.calls, calls + 1)
