"""Causal backfill merge: a received suffix meets its late predecessor.

e2 was delivered before anyone knew its predecessor e1. Backfill then finds e1
while e3 waits behind the uncertified prefix. The archive subscription chooses
how to bear the late history — an independent receiver-acknowledged history
branch, or a stop-write proof plus a complete snapshot that opens a new stream
generation — without rewriting the original delivery of e2.
"""
from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario


class CausalBackfillMerge(Scenario):
    def register(self, generation, at, mode='per_item', endpoint='archive', limit=3, retries=2):
        return self.send('register',endpoint=endpoint,generation=generation,effective=at,ack=mode,
                         batch_limit=limit,ack_ms=5,retry_limit=retries,retry_ms=2)

    def subscribe(self, version, generation, at, endpoint='archive', subscription='labels'):
        return self.send('subscribe',subscription=subscription,version=version,endpoint=endpoint,
                         generation=generation,effective=at,topic='print',kinds=['printed'])

    def publish(self, event, at, captured=None):
        return self.send('publish',event=event,topic='print',kind='printed',occurred=at,
                         captured=at if captured is None else captured,payload=f'payload-{event}')

    def enqueue(self, event, at):
        return self.send('enqueue',event=event,subscription='labels',at=at)

    def batch(self, batch, at, version=1, limit=10):
        return self.send('batch',batch=batch,subscription='labels',version=version,at=at,limit=limit)

    def ack(self, batch, at, *dispositions):
        return self.send('ack',batch=batch,receipt=f'receipt-{self.n}',at=at,
                         outcomes=[{'delivery':delivery_key('labels',event),'outcome':status}
                                   for event,status in dispositions])

    def bind(self, event, obj, predecessor, at):
        return self.send('causal_bind',event=event,object=obj,predecessor=predecessor,at=at,
                         credential='registrar')

    def open_branch(self, branch, obj, at):
        return self.send('branch_open',branch=branch,subscription='labels',object=obj,at=at,
                         credential='archivist')

    def confirm_branch(self, branch, receipt, at):
        return self.send('branch_confirm',branch=branch,receipt=receipt,at=at,credential='receiver')

    def stop_writes(self, obj, at):
        return self.send('stop_write',subscription='labels',object=obj,at=at,credential='archivist')

    def install(self, snapshot, obj, through, at):
        return self.send('snapshot_install',snapshot=snapshot,subscription='labels',object=obj,
                         through=through,at=at,credential='archivist')

    def stage(self, job, at, end):
        return self.send('backfill_open',job=job,subscription='labels',at=at,from_at=0,
                         until_at=end,operator='analyst')

    def run_backfill(self, job, at):
        return self.send('backfill_run',job=job,at=at)

    def basis(self):
        self.register(1,5)
        self.subscribe(1,1,5)

    def item(self, event):
        return {i['event']:i for i in self.rows('items')}[event]

    def frontier(self, obj):
        rows = [r for r in self.rows('frontiers') if r['object']==obj]
        return max(rows,key=lambda r: r['stream']) if rows else None

    def suffix_received_predecessor_late(self):
        """e2 is delivered before its predecessor is known; e3 waits behind the gap."""
        self.basis()
        self.publish('e2',7)
        self.assertEqual(self.enqueue('e2',8)['status'],'delivery_ready')
        self.batch('live-1',9)
        self.ack('live-1',10,('e2','accepted'))
        self.publish('e3',8)
        self.publish('e1',6,captured=11)
        self.assertEqual(self.bind('e1','obj',None,11)['status'],'causal_bound')
        self.assertEqual(self.bind('e2','obj','e1',11)['status'],'causal_bound')
        self.assertEqual(self.bind('e3','obj','e2',11)['status'],'causal_bound')
        self.assertEqual(self.enqueue('e3',11)['status'],'delivery_ready')

    def test_path_branch_route_releases_waiting_suffix_once(self):
        self.suffix_received_predecessor_late()
        original = self.rows('acknowledgements')[0]
        # the gap cannot be crossed: e3 waits while the prefix is uncertified
        self.assertEqual(self.batch('blocked-1',12)['status'],'batch_empty')
        # redelivering e2 only deduplicates; it constructs no certified prefix
        self.assertEqual(self.enqueue('e2',12)['status'],'delivery_exists')
        # backfill deduplicates e2/e3 by delivery key and builds e1's ready obligation
        self.assertEqual(self.stage('history',12,12)['candidates'],3)
        decision = self.run_backfill('history',12)
        self.assertEqual(decision['created'],[delivery_key('labels','e1')])
        self.assertCountEqual(decision['existing'],
                              [delivery_key('labels','e2'),delivery_key('labels','e3')])
        self.assertEqual(self.rows('frontiers'),[])
        # the subscription keeps the old live stream and stages an independent history branch
        opened = self.open_branch('branch-1','obj',13)
        self.assertEqual(opened['status'],'branch_opened')
        self.assertEqual((opened['stream'],opened['target'],opened['gap']),(1,'e2',['e1']))
        # sequencer output alone does not rebuild history: e1 is held, e3 stays blocked
        self.assertEqual(self.batch('blocked-2',13)['status'],'batch_empty')
        # the receiver confirms the branch; only now is the prefix certified
        confirmed = self.confirm_branch('branch-1','rcv-branch-1',14)
        self.assertEqual(confirmed['status'],'branch_certified')
        self.assertEqual(confirmed['delivered'],['e1'])
        self.assertEqual(self.confirm_branch('branch-1','rcv-other',15)['status'],'branch_fenced')
        with self.assertRaises(Invalid):
            self.confirm_branch('branch-1','rcv-branch-1',15)
        # the two contracts are exclusive for the same stream generation
        self.assertEqual(self.stop_writes('obj',15)['status'],'stop_write_route_committed')
        # e1 was delivered by the branch; e2's original delivery is untouched
        self.assertEqual((self.item('e1')['state'],self.item('e1')['attempts']),('delivered',0))
        e2 = self.item('e2')
        self.assertEqual((e2['state'],e2['attempts'],e2['run'],e2['available']),('delivered',1,1,10))
        # the certified prefix releases e3 exactly once, still inside stream 1
        released = self.batch('live-2',15)
        self.assertEqual([(m['event'],m['stream'],m['prefix']) for m in released['members']],
                         [('e3',1,2)])
        settled = self.ack('live-2',16,('e3','accepted'))
        self.assertEqual(settled['frontiers'],[{'object':'obj','stream':1,'depth':3,'event':'e3'}])
        self.assertEqual(self.batch('live-3',17)['status'],'batch_empty')
        # the frontier carries the receiving receipt; the original credential is preserved
        final = self.frontier('obj')
        self.assertEqual((final['stream'],final['depth'],final['mechanism']),(1,3,'live'))
        receipt = [r for r in self.rows('acknowledgements') if r['batch']=='live-2'][0]['receipt']
        self.assertEqual(final['evidence'],receipt)
        self.assertIn(original,self.rows('acknowledgements'))
        self.assertEqual(self.rows('branch_receipts')[0]['receipt'],'rcv-branch-1')
        self.compare_fresh_replay()

    def test_path_snapshot_route_installs_new_stream_baseline(self):
        self.suffix_received_predecessor_late()
        self.publish('e4',9,captured=14)
        self.assertEqual(self.batch('blocked-1',12)['status'],'batch_empty')
        self.stage('history',12,12)
        self.run_backfill('history',12)
        # the snapshot route requires a stop-write proof first
        self.assertEqual(self.install('snap-0','obj','e2',13)['status'],'stop_write_required')
        self.assertEqual(self.stop_writes('obj',13)['status'],'writes_stopped')
        # the two contracts are exclusive and a stopped object accepts no new links
        self.assertEqual(self.open_branch('branch-1','obj',13)['status'],'branch_route_committed')
        self.assertEqual(self.bind('e4','obj','e3',13)['status'],'writes_stopped')
        # install a complete snapshot covering e1/e2; a new stream generation opens
        installed = self.install('snap-1','obj','e2',14)
        self.assertEqual(installed['status'],'snapshot_installed')
        self.assertEqual((installed['stream'],installed['depth']),(2,2))
        self.assertEqual(installed['absorbed'],[delivery_key('labels','e1')])
        # a different receiver state than the branch route: e1 is absorbed, not delivered
        self.assertEqual(self.item('e1')['state'],'absorbed')
        self.assertEqual((self.item('e2')['state'],self.item('e2')['available']),('delivered',10))
        self.assertEqual(self.rows('snapshots')[0]['stream'],2)
        # e3 is released exactly once, inside the new stream generation
        released = self.batch('live-2',15)
        self.assertEqual([(m['event'],m['stream'],m['prefix']) for m in released['members']],
                         [('e3',2,2)])
        settled = self.ack('live-2',16,('e3','accepted'))
        self.assertEqual(settled['frontiers'],[{'object':'obj','stream':2,'depth':3,'event':'e3'}])
        self.assertEqual(self.batch('live-3',17)['status'],'batch_empty')
        self.assertEqual((self.frontier('obj')['stream'],self.frontier('obj')['mechanism']),(2,'live'))
        # a snapshot that covers less than the certified prefix is stale
        self.assertEqual(self.stop_writes('obj',17)['status'],'writes_stopped')
        self.assertEqual(self.install('snap-2','obj','e2',18)['status'],'snapshot_stale')
        self.compare_fresh_replay()

    def test_covered_events_gain_no_new_obligation(self):
        self.suffix_received_predecessor_late()
        # no backfill before the choice: e1 has no obligation at all
        self.assertEqual(self.stop_writes('obj',12)['status'],'writes_stopped')
        installed = self.install('snap-1','obj','e2',13)
        self.assertEqual(installed['absorbed'],[])
        # a covered event gains no new obligation, neither live nor via backfill
        self.assertEqual(self.enqueue('e1',14)['status'],'delivery_covered')
        self.stage('late',14,14)
        decision = self.run_backfill('late',14)
        self.assertEqual(decision['covered'],[delivery_key('labels','e1')])
        self.assertCountEqual(decision['existing'],
                              [delivery_key('labels','e2'),delivery_key('labels','e3')])
        self.assertNotIn('e1',{i['event'] for i in self.rows('items')})
        # e3 is still released exactly once in the new stream generation
        released = self.batch('live-2',15)
        self.assertEqual([(m['event'],m['stream'],m['prefix']) for m in released['members']],
                         [('e3',2,2)])
        self.compare_fresh_replay()

    def test_old_stream_ack_cannot_advance_new_generation(self):
        self.basis()
        for name,at in [('e1',6),('e2',7),('e3',8),('e4',9)]:
            self.publish(name,at)
        self.bind('e1','obj',None,6)
        self.bind('e2','obj','e1',7)
        self.bind('e3','obj','e2',8)
        self.bind('e4','obj','e3',9)
        self.enqueue('e1',6)
        self.batch('s1-a',7)
        self.ack('s1-a',8,('e1','accepted'))
        self.enqueue('e2',8)
        self.batch('s1-b',9)
        self.ack('s1-b',10,('e2','accepted'))
        self.enqueue('e3',10)
        old = self.batch('s1-c',11)
        self.assertEqual((old['members'][0]['stream'],old['members'][0]['prefix']),(1,2))
        self.assertEqual(self.stop_writes('obj',12)['status'],'writes_stopped')
        # a snapshot cannot cover an in-flight delivery
        self.assertEqual(self.install('snap-x','obj','e3',12)['status'],'snapshot_conflict')
        self.install('snap-1','obj','e2',13)
        # the old batch's receipt settles its item but cannot advance the new generation
        settled = self.ack('s1-c',13,('e3','accepted'))
        self.assertEqual(settled['items'][0]['state'],'delivered')
        self.assertNotIn('frontiers',settled)
        self.assertEqual((self.frontier('obj')['stream'],self.frontier('obj')['depth']),(2,2))
        # e4 cannot cross on the strength of an old-generation receipt
        self.enqueue('e4',13)
        self.assertEqual(self.batch('s2-a',14)['status'],'batch_empty')
        # a branch inside the new stream joins the already-delivered e3
        opened = self.open_branch('branch-2','obj',14)
        self.assertEqual((opened['stream'],opened['target'],opened['gap']),(2,'e3',[]))
        self.confirm_branch('branch-2','rcv-branch-2',15)
        released = self.batch('s2-b',16)
        self.assertEqual([(m['event'],m['stream'],m['prefix']) for m in released['members']],
                         [('e4',2,3)])
        self.assertTrue(self.ledger.audit()['verified'])
        self.compare_fresh_replay()

    def test_timeout_and_rejection_never_cross_the_gap(self):
        self.suffix_received_predecessor_late()
        self.publish('e4',9)
        self.bind('e4','obj','e3',11)
        self.enqueue('e4',11)
        # missing predecessor: neither e3 nor e4 can be batched
        self.assertEqual(self.batch('blocked-1',12)['status'],'batch_empty')
        self.stage('history',12,12)
        self.run_backfill('history',12)
        self.open_branch('branch-1','obj',13)
        self.confirm_branch('branch-1','rcv-branch-1',14)
        # e3 is released but times out: a timeout is not a crossing
        self.batch('live-2',15)
        expired = self.send('expire',batch='live-2',at=20)
        self.assertEqual(expired['items'][0]['state'],'retry')
        self.assertEqual(self.frontier('obj')['depth'],2)
        self.assertEqual(self.batch('too-early',21)['status'],'batch_empty')
        # a permanent rejection is not a crossing either
        retry = self.batch('live-3',22)
        self.assertEqual([m['event'] for m in retry['members']],['e3'])
        settled = self.ack('live-3',23,('e3','permanent'))
        self.assertEqual(settled['items'][0]['state'],'dead')
        self.assertNotIn('frontiers',settled)
        self.assertEqual(self.frontier('obj')['depth'],2)
        self.assertEqual(self.batch('still-blocked',24)['status'],'batch_empty')
        self.compare_fresh_replay()

    def test_unordered_events_and_causal_limits_stay_compatible(self):
        self.suffix_received_predecessor_late()
        # unordered events are never gated by a blocked causal chain
        self.publish('note',9)
        self.enqueue('note',11)
        packed = self.batch('mixed',12)
        self.assertEqual([m['event'] for m in packed['members']],['note'])
        self.assertNotIn('stream',packed['members'][0])
        # a second object keeps its own independent stream
        self.publish('w1',7)
        self.bind('w1','obj2',None,12)
        self.enqueue('w1',12)
        self.assertEqual(self.open_branch('b-x','obj2',12)['status'],'branch_no_join')
        packed2 = self.batch('mixed-2',13)
        self.assertEqual([(m['event'],m['stream'],m['prefix']) for m in packed2['members']],
                         [('w1',1,0)])
        with self.assertRaises(Invalid):
            self.bind('w1','obj2',None,14)
        # scope limits: two objects, eight linked events per object
        for i in range(2,10):
            self.publish(f'w{i}',7)
        for i in range(2,9):
            self.assertEqual(self.bind(f'w{i}','obj2',f'w{i-1}',13)['status'],'causal_bound')
        self.assertEqual(self.bind('w9','obj2','w8',13)['status'],'causal_depth_limit')
        self.publish('z1',7)
        self.assertEqual(self.bind('z1','obj3',None,13)['status'],'causal_object_limit')
        self.compare_fresh_replay()
