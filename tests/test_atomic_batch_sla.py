"""Deadline-aware (SLA) batch planning against synthetic SQLite receivers.

Scenario constants: one endpoint, integer processing bounds, zero synthetic send
cost.  The workbench never performs network I/O; every receipt is local.
"""
import json

from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario


class AtomicBatchSLA(Scenario):
    def basis(self, mode='atomic', limit=6, ack_ms=10):
        self.send('register',endpoint='archive',generation=1,effective=0,ack=mode,
                  batch_limit=limit,ack_ms=ack_ms,retry_limit=2,retry_ms=2)
        self.send('subscribe',subscription='labels',version=1,endpoint='archive',generation=1,
                  effective=0,topic='print',kinds=['printed'])

    def delivery(self, event, at=0, deadline=None, processing=None, allow_late=False):
        self.send('publish',event=event,topic='print',kind='printed',occurred=at,captured=at,
                  payload=event)
        data = dict(subscription='labels',event=event,at=at)
        if deadline is not None:
            data.update(deadline=deadline,processing=processing,allow_late=allow_late)
        return self.send('enqueue',**data)

    def plan(self, batch, at, version=1, limit=6, **extra):
        return self.send('batch',batch=batch,subscription='labels',version=version,at=at,
                         limit=limit,**extra)

    def acknowledge(self, batch, receipt, at, *dispositions):
        return self.send('ack',batch=batch,receipt=receipt,at=at,
                         outcomes=[{'delivery':delivery_key('labels',event),'outcome':status}
                                   for event,status in dispositions])

    def events(self, batch):
        return [member['event'] for member in batch['members']]

    def test_atomic_coupling_and_two_submissions_keep_both_on_time(self):
        self.basis('atomic')
        self.delivery('a', deadline=5, processing=1)
        self.delivery('b', deadline=10, processing=8)
        first = self.plan('first',0)
        # Filling by earliest deadline would submit {a,b}; atomic completion then
        # equals the slowest member (8ms) and a misses its 5ms deadline.
        self.assertEqual(self.events(first),['a'])
        self.assertEqual([d['event'] for d in first['deferred']],['b'])
        self.assertEqual(first['complete_by'],1)
        self.assertTrue(first['guaranteed'])
        self.assertEqual(first['late_excused'],[])
        self.assertEqual(self.acknowledge('first','receipt-a',1,('a','accepted'))['late'],False)

        second = self.plan('second',1)
        self.assertEqual(self.events(second),['b'])
        self.assertEqual((second['complete_by'],second['deadline']),(9,10))
        self.assertTrue(second['guaranteed'])
        applied = self.acknowledge('second','receipt-b',9,('b','accepted'))
        self.assertEqual(applied['late'],False)
        states = {row['event']:row for row in self.rows('items')}
        self.assertEqual((states['a']['state'],states['a']['delivered_at']),('delivered',1))
        self.assertEqual((states['b']['state'],states['b']['delivered_at']),('delivered',9))
        self.assertEqual([row['breached_at'] for row in self.rows('items')],[None,None])
        self.compare_fresh_replay()

    def test_single_submission_protects_urgent_member_and_scopes_commitment(self):
        self.basis('atomic')
        self.delivery('a', deadline=5, processing=1)
        self.delivery('b', deadline=10, processing=8)
        only = self.plan('only',0,submissions=1)
        self.assertEqual(self.events(only),['a'])
        self.assertTrue(only['guaranteed'])
        self.assertEqual(only['late_excused'],[])
        deferred = {entry['event']:entry['reason'] for entry in only['deferred']}
        self.assertEqual(deferred,{'b':'deadline_coupling'})
        self.assertEqual(self.acknowledge('only','after-a',1,('a','accepted'))['late'],False)
        # b was never submitted in this window; it is not silently promised.
        self.assertEqual(self.rows('items')[[i['event'] for i in self.rows('items')].index('b')]['state'],
                         'ready')

    def test_single_budget_with_authorised_lateness_packs_both_with_explicit_breach(self):
        self.basis('atomic')
        self.delivery('a', deadline=5, processing=1, allow_late=True)
        self.delivery('b', deadline=10, processing=8)
        packed = self.plan('packed',0,submissions=1)
        # The caller explicitly chose to spend the one submission on {a,b}: b stays
        # on time and a is recorded as a knowingly accepted late commitment.
        self.assertEqual(self.events(packed),['a','b'])
        self.assertEqual((packed['complete_by'],packed['deadline']),(8,5))
        self.assertFalse(packed['guaranteed'])
        self.assertEqual([delivery_key('labels','a')],packed['late_excused'])
        self.assertEqual([member['event'] for member in packed['members']
                          if member['guaranteed']],['b'])
        self.assertEqual(packed['deferred'],[])

        applied = self.acknowledge('packed','late-both',9,('a','accepted'),('b','accepted'))
        self.assertTrue(applied['late'])
        rows = {row['event']:row for row in self.rows('items')}
        self.assertEqual((rows['a']['state'],rows['a']['delivered_at'],rows['a']['breached_at']),
                         ('delivered',9,9))
        self.assertEqual((rows['b']['state'],rows['b']['delivered_at'],rows['b']['breached_at']),
                         ('delivered',9,None))
        self.assertEqual(self.plan('nothing-left',9)['status'],'batch_empty')

    def test_per_item_receiver_bounds_members_independently(self):
        self.basis('per_item')
        self.delivery('a', deadline=5, processing=1)
        self.delivery('b', deadline=10, processing=8)
        packed = self.plan('packed',0)
        # No whole-batch coupling under per-item confirmation: both fit because
        # each member closes on its own processing bound.
        self.assertEqual(self.events(packed),['a','b'])
        self.assertIsNone(packed['complete_by'])
        self.assertEqual([(member['event'],member['complete_by'],member['guaranteed'])
                          for member in packed['members']],[('a',1,True),('b',8,True)])
        self.assertEqual(self.acknowledge('packed','partial',1,('a','accepted'))['remaining'],1)
        self.assertEqual(self.acknowledge('packed','finish',9,('b','accepted'))['late'],False)

    def test_late_ack_within_receipt_window_preserves_both_deliveries(self):
        self.basis('per_item')
        # The stated bounds let both members be submitted together from t=0.  The
        # actual receipt is late (t=8), which must not turn successes back into
        # undelivered obligations.
        self.delivery('a', deadline=5, processing=1)
        self.delivery('b', deadline=10, processing=8)
        packed = self.plan('packed',0)
        self.assertEqual(self.events(packed),['a','b'])
        applied = self.acknowledge('packed','late-pair',8,('a','accepted'),('b','accepted'))
        self.assertTrue(applied['late'])
        rows = {row['event']:row for row in self.rows('items')}
        self.assertEqual((rows['a']['state'],rows['a']['delivered_at'],rows['a']['breached_at']),
                         ('delivered',8,8))
        self.assertEqual((rows['b']['state'],rows['b']['delivered_at'],rows['b']['breached_at']),
                         ('delivered',8,None))
        # Neither delivered fact is re-created as a fresh business effect.
        self.assertEqual(self.plan('nothing-left',8)['status'],'batch_empty')
        self.assertEqual(self.rows('acknowledgements')[-1]['late'],1)

    def test_late_ack_of_sent_batch_keeps_delivery_fact_and_marks_breach(self):
        self.basis('atomic')
        self.delivery('a', deadline=5, processing=1)
        self.delivery('b', deadline=10, processing=8)
        first = self.plan('first',0)
        self.assertEqual(self.events(first),['a'])
        late = self.acknowledge('first','late-a',6,('a','accepted'))
        self.assertTrue(late['late'])
        self.assertEqual(late['items'][0]['state'],'delivered')
        self.assertTrue(late['items'][0]['breach'])
        rows = {row['event']:row for row in self.rows('items')}
        self.assertEqual((rows['a']['state'],rows['a']['delivered_at'],rows['a']['breached_at']),
                         ('delivered',6,6))
        self.assertEqual(rows['b']['state'],'ready')
        # Rescheduling uses remaining obligations.  a is not eligible again, and b
        # can no longer be promised before its 10ms deadline from t=6.
        again = self.plan('again',6)
        self.assertEqual(again['status'],'batch_empty')
        self.assertEqual([(entry['event'],entry['reason']) for entry in again['deferred']],
                         [('b','deadline_unreachable')])
        self.assertEqual(self.rows('items')[[i['event'] for i in self.rows('items')].index('a')]['state'],
                         'delivered')
        self.assertEqual(self.rows('acknowledgements')[0]['late'],1)
        # A settled batch cannot be expired into another attempt for the same effect.
        self.assertEqual(self.send('expire',batch='first',at=10)['status'],'expiry_fenced')
        self.assertEqual([row['state'] for row in self.rows('items')].count('retry'),0)

    def test_sent_membership_is_frozen_and_retries_advance_same_delivery(self):
        self.basis('atomic')
        self.delivery('a', deadline=5, processing=1)
        self.delivery('b', deadline=10, processing=8)
        first = self.plan('first',0)
        second = self.plan('second',0)
        self.assertEqual(self.events(first),['a'])
        self.assertEqual(self.events(second),['b'])
        self.assertEqual([row['delivery'] for row in self.rows('batch_items') if row['batch']=='first'],
                         [delivery_key('labels','a')])
        self.assertEqual([row['delivery'] for row in self.rows('batch_items') if row['batch']=='second'],
                         [delivery_key('labels','b')])

        retry = self.acknowledge('first','retry-a',1,('a','retry'))
        self.assertEqual(retry['items'][0]['state'],'retry')
        self.assertEqual(retry['items'][0]['available'],3)
        again = self.plan('retry',3)
        self.assertEqual([(member['event'],member['attempt'],member['delivery']) for member in again['members']],
                         [('a',2,delivery_key('labels','a'))])
        # The already sent second batch neither lost b nor gained a.
        self.assertEqual([row['delivery'] for row in self.rows('batch_items') if row['batch']=='second'],
                         [delivery_key('labels','b')])
        self.assertEqual(self.rows('batches')[[b['batch'] for b in self.rows('batches')].index('second')]['state'],
                         'open')
        self.assertEqual(self.acknowledge('retry','finish-a',4,('a','accepted'))['late'],False)

    def test_six_candidates_two_submissions_and_unreachable_member_not_guaranteed(self):
        self.basis('atomic')
        for name, deadline, processing in (
            ('e1',5,1),('e2',6,2),('e3',7,3),('e4',8,4),('e5',9,5),('e6',20,6),
        ):
            self.delivery(name, deadline=deadline, processing=processing)
        first = self.plan('first',0)
        # Coupled bound is the slowest submitted member, not each member alone:
        # {e1..e4} completes at 4ms; e5 would move completion to 5ms and break e1.
        self.assertEqual(self.events(first),['e1','e2','e3','e4'])
        self.assertEqual((first['complete_by'],first['deadline']),(4,5))
        self.assertTrue(first['guaranteed'])
        self.assertEqual([(entry['event'],entry['reason']) for entry in first['deferred']],
                         [('e5','deadline_coupling'),('e6','deadline_coupling')])

        second = self.plan('second',4)
        self.assertEqual(self.events(second),['e6'])
        self.assertEqual((second['complete_by'],second['deadline']),(10,20))
        self.assertTrue(second['guaranteed'])
        self.assertEqual([(entry['event'],entry['reason']) for entry in second['deferred']],
                         [('e5','deadline_unreachable')])
        self.assertEqual(self.acknowledge('first','close-one',4,
                         ('e1','accepted'),('e2','accepted'),('e3','accepted'),('e4','accepted'))['late'],False)
        self.assertEqual(self.acknowledge('second','close-two',10,('e6','accepted'))['late'],False)
        self.compare_fresh_replay()

    def test_batches_without_commitments_keep_legacy_packing(self):
        self.basis('atomic',limit=2)
        for name, at in (('c',7),('a',7),('b',6)):
            self.delivery(name, at=at)
            self.send('enqueue',subscription='labels',event=name,at=8)
        first = self.plan('legacy-first',9,limit=9)
        # `c` becomes available first (occurred 7 but enqueued at 7), so legacy
        # availability ordering selects c and b, exactly as before this change.
        self.assertEqual(self.events(first),['c','b'])
        self.assertEqual((first['complete_by'],first['deadline'],first['guaranteed']),
                         (None,None,True))
        self.assertEqual([member for member in first['members'] if 'deadline' in member],[])
        self.assertEqual(first['deferred'],[])
        self.assertEqual(self.events(self.plan('legacy-second',9,limit=9)),['a'])

    def test_unbounded_member_cannot_share_an_atomic_completion_bound(self):
        self.basis('atomic')
        self.delivery('a', deadline=5, processing=1)
        self.delivery('plain')
        batch = self.plan('mixed',0)
        # The atomic receiver closes the whole batch at its slowest member, and a
        # member without an acknowledged processing bound cannot be bounded at all,
        # so it is reported as deferred rather than folded into the guarantee.
        self.assertEqual(self.events(batch),['a'])
        self.assertEqual((batch['complete_by'],batch['deadline'],batch['guaranteed']),(1,5,True))
        self.assertEqual([(entry['event'],entry['reason']) for entry in batch['deferred']],
                         [('plain','unbounded_coupling')])
        self.assertEqual(self.acknowledge('mixed','a-done',1,('a','accepted'))['late'],False)
        later = self.plan('plain-only',1)
        self.assertEqual(self.events(later),['plain'])
        self.assertEqual((later['complete_by'],later['deadline']),(None,None))

    def test_commitments_are_validated_together(self):
        self.basis('atomic')
        self.send('publish',event='a',topic='print',kind='printed',occurred=0,captured=0,payload='a')
        with self.assertRaises(Invalid):
            self.send('enqueue',subscription='labels',event='a',at=0,deadline=5,processing=None)
        with self.assertRaises(Invalid):
            self.send('enqueue',subscription='labels',event='a',at=0,deadline=5,processing=1,
                      allow_late=True,deadline_extra=True)
        with self.assertRaises(Invalid):
            self.send('enqueue',subscription='labels',event='a',at=0,deadline=0,processing=1)
        with self.assertRaises(Invalid):
            self.send('enqueue',subscription='labels',event='a',at=0,allow_late=True)
