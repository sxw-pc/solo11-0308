"""Group visibility protocol: two receivers, one decision, two read contracts.

The fixtures below are fully synthetic. Two independent receivers ("route" and "config")
stage their own legs, a coordinator records a single irreversible commit, and each receiver
returns a final publish proof. No external service or network call is involved.
"""
import json
import sqlite3

from webhookcontract import open_ledger
from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario


class GroupVisibility(Scenario):
    def register(self, endpoint, generation, at, mode='per_item', limit=8):
        return self.send('register', endpoint=endpoint, generation=generation, effective=at, ack=mode,
                         batch_limit=limit, ack_ms=10, retry_limit=2, retry_ms=2)

    def subscribe(self, subscription, version, endpoint, generation, at, kind):
        return self.send('subscribe', subscription=subscription, version=version, endpoint=endpoint,
                         generation=generation, effective=at, topic='infra', kinds=[kind])

    def publish(self, event, kind, at):
        return self.send('publish', event=event, topic='infra', kind=kind, occurred=at, captured=at,
                         payload=f'payload-{event}')

    def enqueue(self, subscription, event, at):
        return self.send('enqueue', subscription=subscription, event=event, at=at)

    def prepare(self, group='group', at=4, mode='coordinated_read', route=('route-a',), config=('config-a',)):
        return self.send('group_prepare', grp=group, at=at, mode=mode, legs=[
            {'subscription': 'routes', 'version': 1, 'events': list(route)},
            {'subscription': 'configs', 'version': 1, 'events': list(config)},
        ])

    def commit(self, digest, group='group', receipt='commit-receipt', at=6):
        return self.send('group_commit', grp=group, digest=digest, receipt=receipt, at=at)

    def publish_leg(self, leg, receipt, group='group', at=7):
        return self.send('group_publish', grp=group, leg=leg, receipt=receipt, at=at)

    def read(self, group='group', reader='reader', at=9, digest=None, leg=None):
        data = dict(grp=group, reader=reader, at=at)
        if digest is not None:
            data['digest'] = digest
        if leg is not None:
            data['leg'] = leg
        return self.send('group_read', **data)

    def basis(self):
        """Two receivers, two subscriptions, and one staged event per leg."""
        self.register('route', 1, 1)
        self.register('config', 1, 1)
        self.subscribe('routes', 1, 'route', 1, 1, 'routing')
        self.subscribe('configs', 1, 'config', 1, 1, 'config')
        self.publish('route-a', 'routing', 2)
        self.publish('config-a', 'config', 2)
        self.enqueue('routes', 'route-a', 3)
        self.enqueue('configs', 'config-a', 3)

    # -- prepare is not delivery -------------------------------------------------

    def test_prepare_holds_members_and_is_not_business_visibility(self):
        self.basis()
        prepared = self.prepare()
        self.assertEqual(prepared['status'], 'group_prepared')
        self.assertEqual(len(prepared['legs']), 2)
        self.assertEqual([m['endpoint'] for m in prepared['legs']], ['route', 'config'])
        # Held members cannot leak into an ordinary batch or be read as delivered.
        states = {i['state'] for i in self.rows('items')}
        self.assertEqual(states, {'grouped'})
        self.assertEqual(self.send('batch', batch='sneak', subscription='routes', version=1,
                                   at=5, limit=5)['status'], 'batch_empty')
        self.assertEqual({r['published'] for r in self.rows('group_legs')}, {None})
        self.assertEqual(self.read(at=5)['status'], 'read_undecided')

    def test_prepare_requires_both_receivers_and_whole_membership(self):
        self.basis()
        with self.assertRaises(Invalid):
            self.send('group_prepare', grp='single', at=4, mode='coordinated_read', legs=[
                {'subscription': 'routes', 'version': 1, 'events': ['route-a']}])
        missing = self.send('group_prepare', grp='missing', at=4, mode='coordinated_read', legs=[
            {'subscription': 'routes', 'version': 1, 'events': ['route-a']},
            {'subscription': 'configs', 'version': 1, 'events': ['config-absent']}])
        self.assertEqual(missing['status'], 'group_member_unavailable')
        self.assertEqual(self.rows('event_groups'), [])

    # -- single irreversible decision -------------------------------------------

    def test_prepare_receipt_alone_cannot_publish(self):
        self.basis()
        prepared = self.prepare()
        # No commit yet: no leg may publish, and the read side never opens.
        early = self.publish_leg(1, 'leg-1-early', at=6)
        self.assertEqual(early['status'], 'group_decision_missing')
        self.assertEqual(self.read(at=6)['status'], 'read_undecided')
        # Committing with the wrong digest is refused rather than fabricating a decision.
        wrong = self.commit('0' * 32, at=6)
        self.assertEqual(wrong['status'], 'group_prepare_unverified')
        committed = self.commit(prepared['digest'], at=6)
        self.assertEqual(committed['status'], 'group_committed')
        self.assertEqual(committed['commit_digest'], prepared['digest'])

    def test_commit_binds_every_leg_digest_and_generation(self):
        self.basis()
        prepared = self.prepare()
        self.assertEqual(len({leg['prepare_digest'] for leg in prepared['legs']}), 2)
        committed = self.commit(prepared['digest'], at=6)
        self.assertEqual({leg['generation'] for leg in committed['legs']}, {1})
        self.assertEqual([leg['prepare_digest'] for leg in committed['legs']],
                         [leg['prepare_digest'] for leg in prepared['legs']])
        # A second, different commit cannot reopen or contradict the standing decision.
        rival = self.commit('f' * 32, receipt='rival', at=7)
        self.assertEqual(rival['status'], 'group_commit_reaffirmed')
        self.assertEqual(rival['commit_digest'], prepared['digest'])

    def test_abort_before_commit_releases_prepared_content(self):
        self.basis()
        self.prepare()
        aborted = self.send('group_abort', grp='group', receipt='abort-1', at=5)
        self.assertEqual(aborted['status'], 'group_aborted')
        # Released content returns to ordinary delivery, not to a published state.
        self.assertEqual({i['state'] for i in self.rows('items')}, {'ready'})
        late = self.commit('whatever-digest', at=6)
        self.assertEqual(late['status'], 'group_aborted')
        self.assertEqual(self.read(at=7)['status'], 'read_undecided')

    # -- ordering: revocation vs. decision ---------------------------------------

    def test_revocation_before_decision_blocks_commit_even_with_old_prepare(self):
        self.basis()
        prepared = self.prepare(at=4)
        revoked = self.send('revoke', endpoint='config', generation=1, at=5)
        self.assertEqual(revoked['status'], 'endpoint_revoked')
        self.assertEqual(revoked['groups'], ['group'])
        # The old prepare cannot be cashed in; it is released to abort instead.
        blocked = self.commit(prepared['digest'], at=6)
        self.assertEqual(blocked['status'], 'group_aborted')
        group = self.rows('event_groups')[0]
        self.assertEqual(group['state'], 'aborted')
        self.assertIsNone(group['commit_digest'])
        self.assertIsNone(group['committed_at'])
        # Config content is retired as revoked, never published; the route leg is merely released.
        self.assertEqual({i['state'] for i in self.rows('items') if i['endpoint'] == 'config'}, {'revoked'})
        self.assertEqual({i['state'] for i in self.rows('items') if i['endpoint'] == 'route'}, {'ready'})

    def test_revocation_after_decision_cannot_flip_the_outcome(self):
        self.basis()
        prepared = self.prepare(at=4)
        self.commit(prepared['digest'], at=5)
        self.publish_leg(1, 'leg-1', at=6)
        revoked = self.send('revoke', endpoint='config', generation=1, at=7)
        self.assertEqual(revoked['status'], 'endpoint_revoked')
        self.assertEqual(revoked['groups'], [])
        # The committed group is not rewritten by revocation.
        group = self.rows('event_groups')[0]
        self.assertEqual(group['state'], 'committed')
        self.assertEqual(group['commit_digest'], prepared['digest'])
        # A late abort attempt can only reaffirm the decision.
        self.assertEqual(self.send('group_abort', grp='group', receipt='late-abort',
                                   at=8)['status'], 'group_commit_reaffirmed')
        # The recovered receiver completes the same decision; only visibility advances.
        recovered = self.publish_leg(2, 'leg-2-late', at=9)
        self.assertEqual(recovered['status'], 'group_leg_published')
        self.assertTrue(recovered['complete'])

    # -- commit survives a post-decision receiver outage -------------------------

    def test_commit_survives_outage_and_late_ack_completes_same_decision(self):
        self.basis()
        prepared = self.prepare(at=4)
        self.commit(prepared['digest'], at=5)
        self.publish_leg(1, 'route-final', at=6)
        # config is unreachable; no implicit timeout may abort the group.
        self.assertEqual(self.send('group_abort', grp='group', receipt='timeout-abort',
                                   at=7)['status'], 'group_commit_reaffirmed')
        self.assertEqual(self.rows('event_groups')[0]['state'], 'committed')
        # When config recovers its receipt is read as completion of the same decision.
        late = self.publish_leg(2, 'config-final', at=12)
        self.assertEqual(late['status'], 'group_leg_published')
        served = self.read(at=13)
        self.assertEqual(served['status'], 'read_served')
        self.assertEqual(served['decision'], prepared['digest'])
        self.assertEqual({m['state'] for m in served['members']}, {'delivered'})

    def test_prepare_ack_is_not_a_final_publication_receipt(self):
        self.basis()
        prepared = self.prepare(at=4)
        self.commit(prepared['digest'], at=5)
        self.assertEqual(self.publish_leg(1, 'route-final', at=6)['status'], 'group_leg_published')
        # Reusing that receipt for the other leg is an identity conflict, not silent progress.
        with self.assertRaises(Invalid):
            self.publish_leg(2, 'route-final', at=7)
        self.assertEqual({r['published'] for r in self.rows('group_legs')}, {6, None})
        self.assertEqual(self.publish_leg(2, 'config-final', at=8)['status'], 'group_leg_published')

    # -- two read contracts ------------------------------------------------------

    def test_coordinated_read_hides_group_until_both_final_proofs(self):
        self.basis()
        prepared = self.prepare(at=4)
        self.commit(prepared['digest'], at=5)
        self.publish_leg(1, 'route-final', at=6)
        barrier = self.read(at=7)
        self.assertEqual(barrier['status'], 'read_barrier')
        self.assertEqual(barrier['missing'], [2])
        self.publish_leg(2, 'config-final', at=8)
        served = self.read(at=9)
        self.assertEqual(served['status'], 'read_served')
        self.assertEqual(served['legs'], [1, 2])
        self.assertEqual(served['awaiting'], [])

    def test_split_read_serves_published_leg_only_with_decision_and_awaits_other(self):
        self.basis()
        prepared = self.prepare(mode='split_read', at=4)
        self.commit(prepared['digest'], at=5)
        self.publish_leg(1, 'route-final', at=6)
        # Without the joint decision a split reader gets nothing.
        self.assertEqual(self.read(at=7)['status'], 'read_decision_required')
        self.assertEqual(self.read(at=7, digest='0' * 32, leg=1)['status'], 'read_decision_mismatch')
        # With the decision, the published route leg is served and the config leg is awaited.
        served = self.read(at=8, digest=prepared['digest'], leg=1)
        self.assertEqual(served['status'], 'read_served')
        self.assertEqual(served['legs'], [1])
        self.assertEqual(served['awaiting'], [2])
        self.assertEqual({m['leg'] for m in served['members']}, {1})
        # A reader that asks for both legs is still held to a published pair.
        both = self.read(at=8, digest=prepared['digest'])
        self.assertEqual(both['status'], 'read_barrier')
        self.assertEqual(both['missing'], [2])
        # The unpublished leg itself is never served.
        self.assertEqual(self.read(at=8, digest=prepared['digest'], leg=2)['status'], 'read_barrier')

    def test_two_read_modes_diverge_on_identical_outage_input(self):
        """Same committed group, same missing config proof; the contracts answer differently."""
        def run(path, mode):
            with open_ledger(path) as ledger:
                counter = [0]
                def send(op, **data):
                    counter[0] += 1
                    return ledger.apply(json.dumps({'id': f'x-{counter[0]}', 'op': op,
                                                    'data': data}).encode())
                for endpoint in ('route', 'config'):
                    send('register', endpoint=endpoint, generation=1, effective=1, ack='per_item',
                         batch_limit=8, ack_ms=10, retry_limit=2, retry_ms=2)
                send('subscribe', subscription='routes', version=1, endpoint='route', generation=1,
                     effective=1, topic='infra', kinds=['routing'])
                send('subscribe', subscription='configs', version=1, endpoint='config', generation=1,
                     effective=1, topic='infra', kinds=['config'])
                for event, kind in (('route-a', 'routing'), ('config-a', 'config')):
                    send('publish', event=event, topic='infra', kind=kind, occurred=2, captured=2,
                         payload=event)
                send('enqueue', subscription='routes', event='route-a', at=3)
                send('enqueue', subscription='configs', event='config-a', at=3)
                prepared = send('group_prepare', grp='group', at=4, mode=mode, legs=[
                    {'subscription': 'routes', 'version': 1, 'events': ['route-a']},
                    {'subscription': 'configs', 'version': 1, 'events': ['config-a']}])
                send('group_commit', grp='group', digest=prepared['digest'], receipt='commit', at=5)
                send('group_publish', grp='group', leg=1, receipt='route-final', at=6)
                # config is still missing. A coordinated read stays closed; a split read may
                # serve only the route leg when the request proves the decision.
                coordinated = send('group_read', grp='group', reader='svc', at=7)
                split = send('group_read', grp='group', reader='svc', at=7,
                             digest=prepared['digest'], leg=1)
                return prepared['digest'], coordinated, split

        digest, coordinated, split = run(self.path, 'coordinated_read')
        self.assertEqual(coordinated['status'], 'read_barrier')
        # The split contract is not active for that group's mode, so it stays closed too.
        self.assertEqual(split['status'], 'read_barrier')
        _, split_coordinated, split_served = run(self.root / 'split.sqlite', 'split_read')
        # Without the joint decision a split reader is refused outright, never half-served.
        self.assertEqual(split_coordinated['status'], 'read_decision_required')
        self.assertEqual(split_served['status'], 'read_served')
        self.assertEqual(split_served['awaiting'], [2])
        self.assertEqual({m['leg'] for m in split_served['members']}, {1})
        # Neither mode ever serves the unpublished leg.
        for group_result in (coordinated, split, split_coordinated):
            self.assertNotIn('members', group_result)

    def test_post_decision_revocation_closes_barrier_but_split_keeps_route_reads(self):
        """The config receiver drops out after the decision: reads diverge by contract."""
        def run(path, mode):
            with open_ledger(path) as ledger:
                counter = [0]
                def send(op, **data):
                    counter[0] += 1
                    return ledger.apply(json.dumps({'id': f'y-{counter[0]}', 'op': op,
                                                    'data': data}).encode())
                for endpoint in ('route', 'config'):
                    send('register', endpoint=endpoint, generation=1, effective=1, ack='per_item',
                         batch_limit=8, ack_ms=10, retry_limit=2, retry_ms=2)
                send('subscribe', subscription='routes', version=1, endpoint='route', generation=1,
                     effective=1, topic='infra', kinds=['routing'])
                send('subscribe', subscription='configs', version=1, endpoint='config', generation=1,
                     effective=1, topic='infra', kinds=['config'])
                for event, kind in (('route-a', 'routing'), ('config-a', 'config')):
                    send('publish', event=event, topic='infra', kind=kind, occurred=2, captured=2,
                         payload=event)
                send('enqueue', subscription='routes', event='route-a', at=3)
                send('enqueue', subscription='configs', event='config-a', at=3)
                prepared = send('group_prepare', grp='group', at=4, mode=mode, legs=[
                    {'subscription': 'routes', 'version': 1, 'events': ['route-a']},
                    {'subscription': 'configs', 'version': 1, 'events': ['config-a']}])
                send('group_commit', grp='group', digest=prepared['digest'], receipt='commit', at=5)
                send('group_publish', grp='group', leg=1, receipt='route-final', at=6)
                # Config goes dark after the decision. Its revocation may only affect
                # fulfilment; the committed decision itself must not change.
                revoked = send('revoke', endpoint='config', generation=1, at=7)
                state = send('group_read', grp='group', reader='svc', at=8)
                split = send('group_read', grp='group', reader='svc', at=8,
                             digest=prepared['digest'], leg=1)
                return prepared['digest'], revoked, state, split

        digest, revoked, state, split = run(self.path, 'coordinated_read')
        self.assertEqual(revoked['status'], 'endpoint_revoked')
        self.assertEqual(revoked['groups'], [])
        self.assertEqual(state['status'], 'read_barrier')
        self.assertEqual(split['status'], 'read_barrier')

        digest, revoked, state, split = run(self.root / 'split.sqlite', 'split_read')
        self.assertEqual(state['status'], 'read_decision_required')
        self.assertEqual(split['status'], 'read_served')
        self.assertEqual(split['legs'], [1])
        self.assertEqual(split['awaiting'], [2])
        self.assertEqual(split['decision'], digest)
        self.assertEqual({m['state'] for m in split['members']}, {'delivered'})
        # A reader needing both legs is still refused while config is dark.
        with open_ledger(self.root / 'split.sqlite') as ledger:
            both = ledger.apply(json.dumps({'id': 'both', 'op': 'group_read',
                'data': dict(grp='group', reader='svc', at=8, digest=digest)}).encode())
            self.assertEqual(both['status'], 'read_barrier')
            self.assertEqual(both['missing'], [2])
            self.assertTrue(ledger.audit()['verified'])

    # -- legacy single-endpoint acknowledgement is unchanged ---------------------

    def test_single_endpoint_batch_ack_keeps_its_original_meaning(self):
        self.basis()
        self.send('batch', batch='legacy', subscription='routes', version=1, at=4, limit=5)
        receipt = self.send('ack', batch='legacy', receipt='legacy-receipt', at=5, outcomes=[
            {'delivery': delivery_key('routes', 'route-a'), 'outcome': 'accepted'}])
        self.assertEqual(receipt['status'], 'ack_applied')
        self.assertEqual(receipt['remaining'], 0)
        self.assertEqual(self.rows('event_groups'), [])
        self.assertEqual(self.rows('group_legs'), [])

    # -- durability and replay ---------------------------------------------------

    def test_group_lifecycle_replays_from_exact_bytes(self):
        self.basis()
        prepared = self.prepare(at=4)
        self.commit(prepared['digest'], at=5)
        self.publish_leg(1, 'route-final', at=6)
        self.send('group_abort', grp='group', receipt='no-op-abort', at=7)
        self.publish_leg(2, 'config-final', at=8)
        self.read(at=9, digest=prepared['digest'])
        self.reopen()
        self.assertEqual(self.ledger.audit()['verified'], True)
        self.compare_fresh_replay()

    def test_group_decision_is_atomic_under_injected_failure(self):
        self.basis()
        prepared = self.prepare(at=4)
        self.commit(prepared['digest'], at=5)
        self.interrupt('group_legs', 'UPDATE')
        with self.assertRaises(sqlite3.IntegrityError):
            self.publish_leg(1, 'route-final', at=6)
        # A failed publish leaves neither a final proof nor a changed item state behind.
        self.assertEqual({r['published'] for r in self.rows('group_legs')}, {None})
        self.assertEqual({i['state'] for i in self.rows('items')}, {'grouped'})
        self.ledger.db.execute('DROP TRIGGER fail_write')
        self.assertEqual(self.publish_leg(1, 'route-final', at=7)['status'], 'group_leg_published')
        self.compare_fresh_replay()

    def test_partial_prepare_write_is_rolled_back_and_recoverable(self):
        self.basis()
        self.interrupt('group_legs')
        with self.assertRaises(sqlite3.IntegrityError):
            self.prepare(at=4)
        # No half-written group survives; the members are untouched and still stageable.
        self.assertEqual(self.rows('event_groups'), [])
        self.assertEqual(self.rows('group_members'), [])
        self.assertEqual({i['state'] for i in self.rows('items')}, {'ready'})
        self.ledger.db.execute('DROP TRIGGER fail_write')
        self.assertEqual(self.prepare(at=5)['status'], 'group_prepared')
        self.compare_fresh_replay()
