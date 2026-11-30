"""Receiver capacity credit: physical attempt occupancy, durable queueing and late evidence."""
import json

from webhookcontract import open_ledger
from webhookcontract.delivery import delivery_key, durable_used, network_used
from webhookcontract.domain import Invalid
from support import Scenario


class AttemptCredit(Scenario):
    def register(self, generation, at, *, credit=None, durable=0, endpoint='archive',
                 mode='per_item', limit=4, retries=4):
        return self.send('register', endpoint=endpoint, generation=generation, effective=at,
                         ack=mode, batch_limit=limit, ack_ms=5, retry_limit=retries, retry_ms=2,
                         attempt_credit=credit, durable_quota=(durable if credit is not None else None))

    def subscribe(self, version, generation, at, endpoint='archive', subscription='labels'):
        return self.send('subscribe', subscription=subscription, version=version, endpoint=endpoint,
                         generation=generation, effective=at, topic='print', kinds=['printed'])

    def publish(self, event, at):
        return self.send('publish', event=event, topic='print', kind='printed', occurred=at,
                         captured=at, payload=f'payload-{event}')

    def enqueue(self, event, at, subscription='labels'):
        return self.send('enqueue', event=event, subscription=subscription, at=at)

    def batch(self, batch, at, version=1, limit=10):
        return self.send('batch', batch=batch, subscription='labels', version=version,
                         at=at, limit=limit)

    def ack(self, batch, at, *dispositions):
        return self.send('ack', batch=batch, receipt=f'receipt-{self.n}', at=at,
                         outcomes=[{'delivery': delivery_key('labels', event), 'outcome': status}
                                   for event, status in dispositions])

    def release(self, batch, event, attempt, at, endpoint='archive', generation=1):
        return self.send('release', receipt=f'release-{batch}-{event}-{self.n}', endpoint=endpoint,
                         generation=generation, batch=batch,
                         delivery=delivery_key('labels', event), attempt=attempt, at=at)

    def persist(self, batch, event, attempt, at, endpoint='archive', generation=1):
        return self.send('persist', receipt=f'persist-{batch}-{event}-{self.n}', endpoint=endpoint,
                         generation=generation, batch=batch,
                         delivery=delivery_key('labels', event), attempt=attempt, at=at)

    def revoke(self, generation, at):
        return self.send('revoke', generation=generation, at=at, endpoint='archive')

    def basis(self, **kwargs):
        self.register(1, 5, **kwargs)
        self.subscribe(1, 1, 5)

    def seed(self, *names, at=8):
        for name in names:
            self.publish(name, 6)
            self.enqueue(name, at)

    # --- 验收点 1：超时不自动释放实际在途，重试仍受旧尝试占用约束 -----------------

    def test_timeout_does_not_release_physical_credit(self):
        self.basis(credit=2)
        self.seed('a', 'b')
        first = self.batch('first', 9)
        self.assertEqual(len(first['members']), 2)
        self.assertEqual(first['network_used'], 2)
        self.assertEqual(first['network_available'], 0)
        # Timeout only flips the logical obligation to retry; the receiver may still hold both.
        expired = self.send('expire', batch='first', at=14)
        self.assertEqual({i['state'] for i in expired['items']}, {'retry'})
        blocked = self.batch('want-two', 16)
        self.assertEqual(blocked['status'], 'batch_credit_exhausted')
        self.assertEqual(blocked['network_used'], 2)
        self.assertEqual(self.rows('batches'),
                         [r for r in self.rows('batches') if r['batch'] == 'first'])

    def test_old_attempt_release_allows_exactly_one_retry(self):
        self.basis(credit=2)
        self.seed('a', 'b')
        self.batch('first', 9)
        self.send('expire', batch='first', at=14)
        # Retry availability is backed off to 16; at 15 nothing is ready yet.
        self.assertEqual(self.batch('not-ready', 15)['status'], 'batch_empty')
        self.assertEqual(self.batch('blocked', 16)['status'], 'batch_credit_exhausted')
        freed = self.release('first', 'a', 1, 16)
        self.assertEqual(freed['network_available'], 1)
        self.assertEqual(freed['network_used'], 1)
        again = self.batch('retry-batch', 17)
        self.assertEqual(again['status'], 'batch_prepared')
        self.assertEqual([(m['event'], m['attempt']) for m in again['members']], [('a', 2)])
        self.assertEqual(again['network_used'], 2)
        # The single freed slot is spent; b is still backed by its occupied first attempt.
        self.assertEqual(self.batch('still-blocked', 17)['status'], 'batch_credit_exhausted')

    # --- 验收点 2：旧尝试释放只归还一次，迟到凭据不能完成新 run -------------------

    def test_duplicate_release_and_late_accepted_never_double_count(self):
        self.basis(credit=2)
        self.seed('a', 'b')
        self.batch('first', 9)
        self.send('expire', batch='first', at=14)
        self.release('first', 'a', 1, 15)
        self.batch('retry-batch', 16)
        # Replaying the identical receiver evidence never mints a second unit of credit.
        replay = self.release('first', 'a', 1, 17)
        self.assertEqual(replay['status'], 'credential_replayed')
        self.assertEqual(self.batch('no-extra-credit', 17)['status'],
                         'batch_credit_exhausted')
        # A fresh receipt ID cannot revive the same evidence either.
        replay2 = self.send('release', receipt='forged-duplicate', endpoint='archive',
                            generation=1, batch='first',
                            delivery=delivery_key('labels', 'a'), attempt=1, at=18)
        self.assertEqual(replay2['status'], 'credential_replayed')
        # An ACK for the expired old batch is fenced: it cannot settle the new attempt/run.
        late = self.ack('first', 16, ('a', 'accepted'), ('b', 'accepted'))
        self.assertEqual(late['status'], 'ack_fenced')
        new = next(m for m in self.rows('batch_items') if m['batch'] == 'retry-batch')
        self.assertIsNone(new['disposition'])
        self.assertEqual(
            next(i for i in self.rows('items') if i['event'] == 'a')['state'], 'in_flight')

    def test_release_is_physical_only_and_never_settles_the_item(self):
        self.basis(credit=2)
        self.seed('a')
        self.batch('first', 9)
        self.release('first', 'a', 1, 10)
        item = next(i for i in self.rows('items') if i['event'] == 'a')
        self.assertEqual(item['state'], 'in_flight')
        self.assertEqual(self.rows('acknowledgements'), [])
        # Logical acknowledgement still follows the original fence and completes the delivery.
        acked = self.ack('first', 11, ('a', 'accepted'))
        self.assertEqual(acked['status'], 'ack_applied')
        self.assertEqual(
            next(i for i in self.rows('items') if i['event'] == 'a')['state'], 'delivered')
        # A late release for an already released attempt adds nothing.
        self.assertEqual(self.release('first', 'a', 1, 12)['status'], 'credential_replayed')

    # --- 凭据必须绑定端点代、批次和尝试 -----------------------------------------

    def test_credential_fences_generation_batch_member_and_attempt(self):
        self.basis(credit=2)
        self.seed('a', 'b')
        first = self.batch('first', 9)
        # Unsent member: b is in this batch, but a bogus attempt number never existed.
        self.assertEqual(self.release('first', 'a', 9, 10)['status'], 'credential_fenced')
        # Foreign batch identity.
        self.assertEqual(
            self.send('release', receipt='foreign-batch', endpoint='archive', generation=1,
                     batch='other-batch', delivery=delivery_key('labels', 'a'),
                     attempt=1, at=10)['status'], 'credential_fenced')
        # Foreign endpoint generation.
        self.assertEqual(
            self.send('release', receipt='foreign-gen', endpoint='archive', generation=2,
                     batch='first', delivery=delivery_key('labels', 'a'),
                     attempt=1, at=10)['status'], 'credential_fenced')
        # Evidence timestamped before the physical send proves nothing.
        self.assertEqual(self.release('first', 'a', 1, 8)['status'], 'credential_fenced')
        # Nothing was recorded, so the genuine release still succeeds once.
        self.assertEqual(self.release('first', 'a', 1, 10)['status'], 'credential_recorded')
        self.assertEqual(len(first['members']), 2)

    def test_revocation_never_forges_receiver_release(self):
        self.basis(credit=2)
        self.seed('a', 'b')
        self.batch('first', 9)
        self.revoke(1, 10)
        # The receiver still owes real release evidence; revocation creates none.
        self.assertEqual(
            self.ledger.db.execute(
                "SELECT COUNT(*) FROM attempt_credentials").fetchone()[0], 0)
        # Genuine post-revocation receiver evidence remains valid and frees exactly one slot.
        freed = self.release('first', 'a', 1, 11)
        self.assertEqual(freed['status'], 'credential_recorded')
        self.assertEqual(freed['network_available'], 1)

    # --- 验收点 3：持久接收与应用 ACK 的责任分离（合同二） ----------------------

    def test_durable_persist_returns_network_credit_but_consumes_processing_quota(self):
        self.basis(credit=2, durable=1)
        self.seed('a', 'b')
        first = self.batch('first', 9)
        self.assertEqual(first['network_used'], 2)
        held = self.persist('first', 'a', 1, 10)
        self.assertEqual(held['kind'], 'persist')
        self.assertEqual(held['network_available'], 1)
        self.assertEqual(held['durable_used'], 1)
        # The logical obligation is untouched: persist is not an ACK.
        self.assertEqual(
            next(i for i in self.rows('items') if i['event'] == 'a')['state'], 'in_flight')
        # Only one processing slot exists; a second durable acceptance is refused.
        self.assertEqual(self.persist('first', 'b', 1, 10)['status'],
                         'durable_quota_exhausted')
        # Timeout moves the obligations to retry while the receiver still processes a.
        self.send('expire', batch='first', at=14)
        # Returned network credit permits one more physical send even though the durable
        # processing queue stays full; retry availability opens at 16.
        second = self.batch('second', 16)
        self.assertEqual([m['event'] for m in second['members']], ['a'])
        self.assertEqual(second['network_used'], 2)
        self.assertEqual(second['durable_used'], 1)
        self.assertEqual(
            self.persist('second', 'a', 2, 16)['status'], 'durable_quota_exhausted')
        # A late ACK for the expired first batch cannot settle the new run.
        self.assertEqual(self.ack('first', 15, ('a', 'accepted'))['status'], 'ack_fenced')
        # Explicit receiver release ends processing of attempt 1 and frees the slot.
        self.assertEqual(self.release('first', 'a', 1, 17)['status'], 'credential_recorded')
        self.assertEqual(durable_used(self.ledger.db, 'archive', 1), 0)
        # The second attempt can now be durably queued; replaying attempt 1's evidence
        # still mints no capacity.
        self.assertEqual(
            self.persist('second', 'a', 2, 18)['status'], 'credential_recorded')
        self.assertEqual(
            self.persist('first', 'a', 1, 18)['status'], 'credential_replayed')
        # An application ACK of the live attempt ends processing without extra credentials.
        self.ack('second', 19, ('a', 'accepted'))
        self.assertEqual(durable_used(self.ledger.db, 'archive', 1), 0)

    def test_persist_then_release_separates_network_and_processing_lifetimes(self):
        self.basis(credit=1, durable=2)
        self.seed('a')
        self.batch('first', 9)
        self.persist('first', 'a', 1, 10)
        self.assertEqual(network_used(self.ledger.db, 'archive', 1), 0)
        self.assertEqual(durable_used(self.ledger.db, 'archive', 1), 1)
        # A later explicit release ends processing occupancy without touching item state.
        ended = self.release('first', 'a', 1, 12)
        self.assertEqual(ended['status'], 'credential_recorded')
        self.assertEqual(ended['durable_used'], 0)
        self.assertEqual(
            next(i for i in self.rows('items') if i['event'] == 'a')['state'], 'in_flight')
        self.assertEqual(self.persist('first', 'a', 1, 13)['status'], 'credential_replayed')

    def test_persist_refused_without_durable_contract(self):
        self.basis(credit=2, durable=0)
        self.seed('a')
        self.batch('first', 9)
        self.assertEqual(self.persist('first', 'a', 1, 10)['status'],
                         'durable_contract_absent')
        # The hold-to-completion model still accepts ordinary release evidence.
        self.assertEqual(self.release('first', 'a', 1, 10)['status'], 'credential_recorded')

    def test_timeout_after_persist_keeps_processing_accounting_separate(self):
        self.basis(credit=1, durable=1)
        self.seed('a')
        self.batch('first', 9)
        self.persist('first', 'a', 1, 10)
        self.assertEqual(network_used(self.ledger.db, 'archive', 1), 0)
        self.assertEqual(durable_used(self.ledger.db, 'archive', 1), 1)
        # Timeout flips the logical obligation to retry; network credit already returned,
        # so a new physical attempt can be sent while the old one is still being processed.
        self.send('expire', batch='first', at=14)
        again = self.batch('retry-batch', 16)
        self.assertEqual(again['status'], 'batch_prepared')
        self.assertEqual(again['members'][0]['attempt'], 2)
        # But the single durable processing slot is still occupied by attempt 1: the
        # receiver cannot durably queue this new attempt until processing ends.
        self.assertEqual(
            self.persist('retry-batch', 'a', 2, 17)['status'], 'durable_quota_exhausted')
        # Explicit release evidence ends processing and opens the slot.
        self.assertEqual(self.release('first', 'a', 1, 18)['status'], 'credential_recorded')
        self.assertEqual(durable_used(self.ledger.db, 'archive', 1), 0)
        self.assertEqual(
            self.persist('retry-batch', 'a', 2, 19)['status'], 'credential_recorded')

    # --- 旧端点保持原语义 -------------------------------------------------------

    def test_legacy_endpoint_keeps_unbounded_purely_logical_semantics(self):
        self.basis()  # no attempt_credit
        self.seed('a', 'b', 'c')
        packed = self.batch('first', 9)
        self.assertNotIn('network_used', packed)
        self.send('expire', batch='first', at=14)
        # No credit contract means receiver credentials are rejected outright.
        self.assertEqual(self.release('first', 'a', 1, 15)['status'],
                         'credit_contract_absent')
        self.assertEqual(self.persist('first', 'a', 1, 15)['status'],
                         'credit_contract_absent')
        # Retry packing stays bounded only by batch size and readiness.
        again = self.batch('retry-batch', 16)
        self.assertEqual(len(again['members']), 3)

    def test_credit_register_validation_and_generation_carryover(self):
        with self.assertRaises(Invalid):
            self.send('register', endpoint='bad', generation=1, effective=1, ack='per_item',
                      batch_limit=4, ack_ms=5, retry_limit=4, retry_ms=2,
                      attempt_credit=5)
        with self.assertRaises(Invalid):
            self.send('register', endpoint='bad2', generation=1, effective=1, ack='per_item',
                      batch_limit=4, ack_ms=5, retry_limit=4, retry_ms=2,
                      attempt_credit=None, durable_quota=1)
        self.basis(credit=2)
        self.seed('a')
        self.batch('first', 9)
        # A new generation starts with its own untouched capacity pool.
        self.register(2, 11, credit=2)
        self.subscribe(2, 2, 11)
        self.publish('c', 11)
        self.enqueue('c', 11)
        new = self.batch('gen2', 12, version=2)
        self.assertEqual([m['event'] for m in new['members']], ['c'])
        self.assertEqual(new['network_used'], 1)
        # Old-generation evidence cannot spend the new generation's credit.
        self.assertEqual(
            self.send('release', receipt='wrong-gen', endpoint='archive', generation=2,
                     batch='first', delivery=delivery_key('labels', 'a'),
                     attempt=1, at=13)['status'], 'credential_fenced')

    def test_redrive_new_run_still_pays_physical_credit(self):
        self.basis(credit=1, retries=1)
        self.seed('a')
        self.batch('first', 9)
        self.send('expire', batch='first', at=14)
        # Retry limit reached -> dead; no retry-eligible work exists, and the old attempt
        # still holds the single physical credit.
        self.assertEqual(
            next(i for i in self.rows('items') if i['event'] == 'a')['state'], 'dead')
        self.assertEqual(self.batch('nothing-while-dead', 16)['status'], 'batch_empty')
        self.send('redrive_open', case_id='case-1', subscription='labels', event='a', at=16,
                  expires=21, operator='analyst', reason='investigation')
        self.send('redrive_approve', case_id='case-1', at=17, approver='reviewer')
        # The new run is ready, but a physical slot is still occupied by attempt 1.
        self.assertEqual(self.batch('still-blocked', 18)['status'],
                         'batch_credit_exhausted')
        self.release('first', 'a', 1, 18)
        fresh = self.batch('new-run', 19)
        self.assertEqual(fresh['members'][0]['attempt'], 1)
        self.assertEqual(fresh['network_used'], 1)

    def test_credit_state_replays_exactly_from_command_bytes(self):
        self.basis(credit=2, durable=1)
        self.seed('a', 'b')
        self.batch('first', 9)
        self.persist('first', 'a', 1, 10)
        self.send('expire', batch='first', at=14)
        self.release('first', 'b', 1, 15)
        self.batch('retry-batch', 16)
        self.compare_fresh_replay()
