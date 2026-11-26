from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
from threading import Barrier

from webhookcontract import open_ledger
from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario


class Webhook(Scenario):
    def register(self, generation, at, mode='per_item', endpoint='archive', limit=3, retries=2):
        return self.send('register',endpoint=endpoint,generation=generation,effective=at,ack=mode,
                         batch_limit=limit,ack_ms=5,retry_limit=retries,retry_ms=2)

    def subscribe(self, version, generation, at, endpoint='archive', subscription='labels', kinds=('printed',)):
        return self.send('subscribe',subscription=subscription,version=version,endpoint=endpoint,
                         generation=generation,effective=at,topic='print',kinds=list(kinds))

    def publish(self, event, at, captured=None, kind='printed'):
        return self.send('publish',event=event,topic='print',kind=kind,occurred=at,
                         captured=at if captured is None else captured,payload=f'payload-{event}')

    def enqueue(self, event, at, subscription='labels'):
        return self.send('enqueue',event=event,subscription=subscription,at=at)

    def batch(self, batch, at, version=1, limit=10):
        return self.send('batch',batch=batch,subscription='labels',version=version,at=at,limit=limit)

    def ack(self, batch, at, *dispositions):
        return self.send('ack',batch=batch,receipt=f'receipt-{self.n}',at=at,
                         outcomes=[{'delivery':delivery_key('labels',event),'outcome':status}
                                   for event,status in dispositions])

    def revoke(self, generation, at):
        return self.send('revoke',generation=generation,at=at,endpoint='archive')

    def stage(self, job, at, end=8):
        return self.send('backfill_open',job=job,subscription='labels',at=at,from_at=0,
                         until_at=end,operator='analyst')

    def run_backfill(self, job, at):
        return self.send('backfill_run',job=job,at=at)

    def request(self, case, event, at):
        return self.send('redrive_open',case_id=case,subscription='labels',event=event,at=at,
                         expires=at+5,operator='analyst',reason='investigation')

    def approve(self, case, at, who='reviewer'):
        return self.send('redrive_approve',case_id=case,at=at,approver=who)

    def basis(self, mode='per_item', limit=3, retries=2):
        self.register(1,5,mode,limit=limit,retries=retries)
        self.subscribe(1,1,5)

    def seed(self, *names):
        for name in names:
            self.publish(name,6)
            self.enqueue(name,8)

    def test_registration_and_subscription_fixture(self):
        receipts = self.fixture('contract-normal','contract')
        self.assertEqual(receipts[-1]['status'],'subscription_pinned')
        self.assertEqual(self.rows('subscriptions')[0]['generation'],1)
        self.assertEqual(self.rows('endpoints')[0]['ack'],'atomic')

    def test_contract_version_must_exist_and_survive_revocation(self):
        receipts = self.fixture('contract-failure','contract')
        self.assertEqual([r['status'] for r in receipts],['endpoint_registered','subscription_basis_unavailable',
                         'endpoint_revoked','subscription_basis_unavailable'])
        self.assertEqual(self.rows('subscriptions'),[])

    def test_version_gap_and_endpoint_reassignment_are_disallowed(self):
        self.basis()
        self.register(1,5,endpoint='other')
        self.assertEqual(self.subscribe(2,1,10,endpoint='other')['status'],'subscription_version_conflict')
        self.assertEqual(self.register(3,10)['status'],'endpoint_version_conflict')
        self.assertEqual(self.register(2,10)['status'],'endpoint_registered')
        self.assertEqual(self.subscribe(3,2,10)['status'],'subscription_version_conflict')

    def test_live_basis_uses_capture_cutoff_and_current_filter(self):
        self.basis()
        self.publish('old',4)
        self.publish('delayed',6,11)
        self.publish('wrong-kind',6,kind='voided')
        self.assertEqual(self.enqueue('old',8)['status'],'outside_live_contract')
        self.assertEqual(self.enqueue('delayed',10)['status'],'live_basis_unavailable')
        self.assertEqual(self.enqueue('wrong-kind',10)['status'],'outside_live_contract')
        self.assertEqual(self.enqueue('delayed',11)['status'],'delivery_ready')
        self.assertEqual(self.enqueue('delayed',11)['status'],'delivery_exists')

    def test_contract_change_cannot_retroactively_relabel_existing_items(self):
        self.basis()
        self.seed('a')
        self.assertEqual(self.register(2,8)['status'],'retroactive_generation')
        self.assertEqual(self.subscribe(2,1,8)['status'],'retroactive_subscription')
        self.register(2,9,'atomic')
        self.publish('b',9)
        self.assertEqual(self.enqueue('b',9)['status'],'live_basis_unavailable')
        self.assertEqual(self.batch('old-basis',9)['generation'],1)

    def test_batch_packs_by_availability_and_contract_limit(self):
        self.basis(limit=2)
        for name,time in [('c',7),('a',7),('b',6)]:
            self.publish(name,time)
            self.enqueue(name,8)
        offered = self.batch('first',9)
        self.assertEqual([m['event'] for m in offered['members']],['b','a'])
        self.assertEqual([m['event'] for m in self.batch('second',9)['members']],['c'])
        self.assertEqual(self.batch('empty',9)['status'],'batch_empty')

    def test_atomic_batch_rejects_complete_mixed_disposition(self):
        self.basis('atomic')
        self.seed('a','b')
        self.batch('attempt',9)
        mixed = self.ack('attempt',10,('a','accepted'),('b','retry'))
        self.assertEqual(mixed['status'],'atomic_ack_required')
        self.assertEqual({i['state'] for i in self.rows('items')},{'in_flight'})
        self.assertEqual(self.ack('attempt',11,('a','accepted'),('b','accepted'))['remaining'],0)

    def test_path_atomic_and_per_item_contracts_diverge_on_same_ack_shape(self):
        self.basis('atomic')
        self.seed('a','b')
        self.batch('old',9)
        self.assertEqual(self.ack('old',10,('a','accepted'))['status'],'atomic_ack_required')
        self.register(2,11,'per_item')
        self.subscribe(2,2,11)
        for name in ('c','d'):
            self.publish(name,11)
            self.enqueue(name,11)
        self.batch('new',12,version=2)
        self.reopen()
        self.assertEqual(self.ack('new',13,('c','accepted'))['remaining'],1)
        self.assertEqual({item['event']:item['state'] for item in self.rows('items')},
                         {'a':'in_flight','b':'in_flight','c':'delivered','d':'in_flight'})
        self.compare_fresh_replay()

    def test_receipt_rejects_foreign_members_and_ack_deadline_is_exclusive(self):
        self.basis()
        self.seed('a','b')
        self.batch('one',9,limit=1)
        self.assertEqual(self.ack('one',10,('b','accepted'))['status'],'ack_membership_conflict')
        self.assertEqual(self.ack('one',14,('a','accepted'))['status'],'ack_fenced')
        self.assertEqual(self.send('expire',batch='one',at=14)['items'][0]['available'],16)
        self.assertEqual(self.rows('acknowledgements'),[])

    def test_partial_ack_and_timeout_retry_only_unresolved_item(self):
        self.basis()
        self.seed('a','b')
        self.batch('one',9)
        self.ack('one',10,('a','accepted'))
        self.assertEqual(self.ack('one',11,('a','accepted'))['status'],'ack_membership_conflict')
        self.send('expire',batch='one',at=14)
        self.assertEqual(self.batch('early',15)['status'],'batch_empty')
        again = self.batch('retry',16)['members']
        self.assertEqual([(r['event'],r['attempt']) for r in again],[('b',2)])
        self.assertEqual(self.send('expire',batch='retry',at=21)['items'][0]['state'],'dead')

    def test_path_revocation_fences_ack_and_redrive_requires_fresh_approval(self):
        self.basis()
        self.seed('a')
        old = self.batch('old',9)
        self.revoke(1,10)
        self.assertEqual(self.ack('old',10,('a','accepted'))['status'],'ack_fenced')
        self.assertEqual(self.batch('old-again',10)['status'],'batch_basis_revoked')
        self.register(2,11,'atomic')
        self.subscribe(2,2,11)
        self.assertEqual(self.request('case','a',11)['status'],'redrive_requested')
        self.assertEqual(self.approve('case',12,'analyst')['status'],'independent_operator_required')
        self.reopen()
        self.assertEqual(self.approve('case',12)['run'],2)
        new = self.batch('new',13,version=2)
        self.assertEqual(new['members'][0]['delivery'],old['members'][0]['delivery'])
        self.assertEqual(new['members'][0]['attempt'],1)
        self.assertEqual(self.ack('old',13,('a','accepted'))['status'],'ack_fenced')
        self.assertEqual(self.ack('new',14,('a','accepted'))['items'][0]['state'],'delivered')
        self.compare_fresh_replay()

    def test_path_backfill_snapshot_invalidates_then_restarts_under_new_contract(self):
        self.basis()
        self.publish('old',1)
        self.publish('excluded',2,kind='voided')
        self.assertEqual(self.stage('first',8)['candidates'],1)
        self.publish('arrives-late',3,captured=8)
        self.revoke(1,9)
        self.register(2,10)
        self.subscribe(2,2,10)
        self.assertEqual(self.run_backfill('first',10)['status'],'backfill_invalidated')
        self.assertEqual(self.rows('items'),[])
        self.assertEqual(self.stage('fresh',11)['candidates'],2)
        self.reopen()
        self.assertEqual(len(self.run_backfill('fresh',12)['created']),2)
        received = self.batch('new',13,version=2)['members']
        self.assertEqual([m['event'] for m in received],['old','arrives-late'])
        self.assertEqual(self.ack('new',14,('old','accepted'))['remaining'],1)
        self.compare_fresh_replay()

    def test_backfill_is_half_open_deduplicated_and_preserves_delivered(self):
        self.basis()
        self.publish('lower',0)
        self.publish('upper',8)
        self.seed('delivered')
        self.batch('live',9)
        self.ack('live',10,('delivered','accepted'))
        self.stage('case',11)
        decision = self.run_backfill('case',11)
        self.assertEqual(decision['created'],[delivery_key('labels','lower')])
        self.assertEqual(decision['existing'],[delivery_key('labels','delivered')])
        self.assertEqual(self.request('duplicate','delivered',12)['status'],'redrive_ineligible')

    def test_redrive_generation_change_and_competing_cases(self):
        self.basis(retries=1)
        self.seed('a')
        self.batch('old',9)
        self.send('expire',batch='old',at=14)
        self.request('outdated','a',14)
        self.register(2,15)
        self.subscribe(2,2,15)
        self.assertEqual(self.approve('outdated',15)['status'],'redrive_basis_drift')
        self.request('first','a',15)
        self.request('second','a',15)
        self.assertEqual(self.approve('first',16)['status'],'redrive_approved')
        self.assertEqual(self.approve('second',16)['status'],'redrive_basis_drift')

    def test_partial_batch_write_is_rolled_back_and_recoverable(self):
        self.basis()
        self.seed('a')
        self.interrupt('batch_items')
        with self.assertRaises(sqlite3.IntegrityError):
            self.batch('atomic-insert',9)
        self.assertEqual(self.rows('batches'),[])
        self.assertEqual(self.rows('items')[0]['state'],'ready')
        self.reopen()
        self.assertEqual(self.batch('atomic-insert',9)['status'],'batch_prepared')
        self.compare_fresh_replay()

    def test_two_workers_cannot_claim_same_delivery(self):
        self.basis()
        self.seed('a')
        barrier = Barrier(2)
        def claim(name):
            with open_ledger(self.path) as ledger:
                barrier.wait(timeout=10)
                raw = json.dumps({'id':name,'op':'batch','data':dict(batch=name,subscription='labels',
                    version=1,at=9,limit=1)}).encode()
                return ledger.apply(raw)['status']
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(pool.map(claim,['worker-a','worker-b']),['batch_prepared','batch_empty'])
        self.assertEqual(len(self.rows('batch_items')),1)
        self.compare_fresh_replay()

    def test_demo_replay_and_exact_bytes(self):
        original = self.fixture('demo')
        self.assertEqual(original[-1]['items'][0]['state'],'delivered')
        self.assertEqual(self.compare_fresh_replay(),original)
        with self.assertRaises(Invalid):
            self.ledger.apply(b'{"id":"demo-01", "op":"register", "data":{}}')

    def test_standalone_delivery_failure_fixture(self):
        self.fixture('contract-normal','contract')
        receipts = self.fixture('delivery-failure','delivery')
        self.assertEqual(receipts[-2]['status'],'atomic_ack_required')
        self.assertEqual({i['state'] for i in receipts[-1]['items']},{'retry'})

    def test_standalone_recovery_failure_fixture(self):
        self.fixture('contract-normal','contract')
        self.assertEqual([r['status'] for r in self.fixture('recovery-failure','recovery')],
                         ['redrive_ineligible','backfill_fenced'])
