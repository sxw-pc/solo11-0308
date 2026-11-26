import json

from webhookcontract import open_ledger
from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario


def command(key, op, **data):
    return json.dumps({'id':key,'op':op,'data':data}).encode()


class EndpointContracts(Scenario):
    def test_same_receipt_bytes_change_persistent_obligation_under_endpoint_contract(self):
        raw = command('shared-ack','ack',batch='batch',receipt='partial',at=9,
                      outcomes=[dict(delivery=delivery_key('prints','a'),outcome='accepted')])
        def execute(path, ack_mode):
            with open_ledger(path) as ledger:
                ledger.apply(command('reg','register',endpoint='frame',generation=1,effective=1,ack=ack_mode,
                                     batch_limit=2,ack_ms=4,retry_limit=2,retry_ms=2))
                ledger.apply(command('sub','subscribe',subscription='prints',version=1,endpoint='frame',generation=1,
                                     effective=1,topic='p',kinds=['print']))
                for event in ('a','b'):
                    ledger.apply(command(f'event-{event}','publish',event=event,topic='p',kind='print',
                                         occurred=4,captured=4,payload=event))
                    ledger.apply(command(f'add-{event}','enqueue',subscription='prints',event=event,at=5))
                ledger.apply(command('batch','batch',batch='batch',subscription='prints',version=1,at=8,limit=2))
                ack = ledger.apply(raw)
                expire = ledger.apply(command('timeout','expire',batch='batch',at=12))
                self.assertTrue(ledger.audit()['verified'])
                return ack,expire,ledger.snapshot()
        atomic, both_retry, full_batch = execute(self.path,'atomic')
        partial, one_retries, split_batch = execute(self.root/'partial.sqlite','per_item')
        self.assertEqual((atomic['status'],partial['status']),('atomic_ack_required','ack_applied'))
        self.assertEqual({r['event'] for r in both_retry['items']},{'a','b'})
        self.assertEqual({r['event'] for r in one_retries['items']},{'b'})
        self.assertEqual(full_batch['acknowledgements'],[])
        self.assertEqual(len(split_batch['acknowledgements']),1)
        self.assertEqual({r['event']:r['state'] for r in split_batch['items']}, {'a':'delivered','b':'retry'})

    def test_standalone_normal_delivery_and_recovery_examples(self):
        self.fixture('contract-normal','contract')
        self.assertEqual(self.fixture('delivery-normal','delivery')[-1]['remaining'],0)
        result = self.fixture('recovery-normal','recovery')[-1]
        self.assertIn(delivery_key('labels','old'),result['created'])
        self.assertEqual({delivery_key('labels','a'),delivery_key('labels','b')},set(result['existing']))

    def test_endpoint_accepts_labels_without_url_semantics(self):
        with self.assertRaisesRegex(Invalid,'synthetic label'):
            self.send('register',endpoint='https://example.invalid',generation=1,effective=1,
                      ack='atomic',batch_limit=2,ack_ms=4,retry_limit=2,retry_ms=2)
        self.assertEqual(self.rows('endpoints'),[])
