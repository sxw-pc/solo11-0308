"""Acceptance for the two meanings of completion over historical window [10, 20).

Synthetic production record: one topic ``print``, three shards, one B->C handoff and at
most twenty events per scenario. Everything is observed through a temporary SQLite ledger,
and the journal replay (export -> fresh restore -> audit) must reproduce every decision,
including the integrity breaches.

The promises under test:

* ``backfill_open`` fixes only members already captured at open time; ``backfill_run`` is
  done once those known members are dispatched. An empty pending queue is never evidence
  that the producer will not send older events.
* A historical window closes only when every bound shard has one continuous producer
  chain, no source-sequence hole, overlaps counted once, and a tail seal whose
  occurred-time bound reaches the window edge. The local maximum captured seq, or a
  missing gap in local data, is not proof.
* Contradictions after closure leave an integrity breach and trigger real supplementary
  delivery; the original closure credential is never rewritten and an old backfill
  ``completed`` is never reinterpreted as a full-window guarantee.
"""
import json

from webhookcontract import open_ledger
from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario

TOPIC = "print"
KIND = "printed"
WINDOW = dict(from_at=10, until_at=20)
SHARDS = ["s0", "s1", "s2"]


class HistoricalCompleteness(Scenario):
    def contract(self):
        self.send("register", endpoint="archive", generation=1, effective=5, ack="per_item",
                  batch_limit=10, ack_ms=50, retry_limit=2, retry_ms=2)
        self.send("subscribe", subscription="labels", version=1, endpoint="archive", generation=1,
                  effective=5, topic=TOPIC, kinds=[KIND])

    def produce(self, event, occurred, captured, shard, producer, seq):
        return self.send("produce", event=event, topic=TOPIC, kind=KIND, occurred=occurred,
                         captured=captured, payload=f"payload-{event}", shard=shard,
                         producer=producer, seq=seq)

    def seal(self, shard, producer, sealed_seq, bound, at, evidence=None):
        return self.send("seal_source", topic=TOPIC, shard=shard, producer=producer,
                         sealed_seq=sealed_seq, occurred_bound=bound, at=at,
                         evidence=evidence or f"seal-{producer}-{shard}-{sealed_seq}")

    def handoff(self, shard, old, new, boundary, at):
        return self.send("handoff_source", topic=TOPIC, shard=shard, old_producer=old,
                         new_producer=new, boundary_seq=boundary, at=at)

    def open_window(self, at=12, shards=None, window="hist-10-20"):
        return self.send("historical_open", window=window, topic=TOPIC, at=at,
                         from_at=WINDOW["from_at"], until_at=WINDOW["until_at"],
                         shards=SHARDS if shards is None else shards, operator="olivia")

    def check(self, window="hist-10-20"):
        return self.send("window_check", window=window)

    def close(self, at, window="hist-10-20"):
        return self.send("window_close", window=window, at=at)

    def backfill(self, job, at, end=20):
        opened = self.send("backfill_open", job=job, subscription="labels", at=at,
                           from_at=10, until_at=end, operator="analyst")
        run = self.send("backfill_run", job=job, at=at)
        return opened, run

    def shard_report(self, receipt, shard):
        return next(r for r in receipt["shards"] if r["shard"] == shard)

    def seed_partial_production(self):
        """A owns all three shards and fully seals them; B owns s1 but only seals to 18."""
        # shard s0, producer A: two in-window events
        self.produce("a0", 11, 11, "s0", "A", 1)
        self.produce("a1", 14, 14, "s0", "A", 2)
        # shard s2, producer A
        self.produce("a2", 12, 12, "s2", "A", 1)
        # shard s1, producer B: event at 18 only, no event at 19 yet
        self.produce("b0", 18, 18, "s1", "B", 1)
        self.seal("s0", "A", 2, 20, 19)
        self.seal("s2", "A", 1, 20, 19)
        # B's seal reaches only occurred 18: nothing above seq 1 is promised away.
        self.seal("s1", "B", 1, 18, 19)

    def test_backfill_completes_known_members_but_window_stays_open(self):
        self.contract()
        self.seed_partial_production()
        self.open_window()
        # The backfill captures exactly the four events already on the machine.
        opened, run = self.backfill("bf-known", 21)
        self.assertEqual(opened["capture_cut"], 21)
        self.assertEqual(opened["completion_meaning"],
                         "members_captured_by_open_dispatched_only")
        self.assertEqual(run["completion"], "captured_members_dispatched")
        self.assertEqual(run["known_members"], 4)
        self.assertEqual(run["historical_closure"], "not_claimed_by_backfill")
        # No pending work remains, yet the honest query keeps the whole window open.
        receipt = self.check()
        self.assertEqual(receipt["state"], "open")
        self.assertTrue(receipt["known_members_drained"])
        self.assertIn("known_members_drained_but_historical_window_not_closed", receipt["reasons"])
        s1 = self.shard_report(receipt, "s1")
        self.assertIn("seal_occurred_bound_short", s1["reasons"])
        self.assertEqual(s1["tail_occurred_bound"], 18)
        # A local maximum or an empty queue cannot mint a credential.
        self.assertEqual(self.close(22)["status"], "window_not_closed")
        self.assertEqual(self.rows("closure_credentials"), [])

        # B later sends the event that occurred at 19 (captured at 23, after the backfill
        # cut). Late capture is accepted: local time never excludes it.
        late = self.produce("b1", 19, 23, "s1", "B", 2)
        self.assertEqual(late["breaches"], [])  # still open, so no breach yet
        # The backfill's completed membership is unchanged; the late event is a new live item.
        self.assertEqual(self.check()["state"], "open")

        # Only after B extends its seal to the window edge can the shard prove closure.
        self.seal("s1", "B", 2, 20, 24)
        closed = self.close(25)
        self.assertEqual(closed["status"], "window_closed")
        credential = closed["credential"]
        receipt = self.check()
        self.assertEqual(receipt["state"], "closed")
        self.assertEqual(receipt["credential"], credential)

    def test_handoff_with_missing_18_to_19_coverage_cannot_close_and_overlap_counts_once(self):
        self.contract()
        self.seed_partial_production()
        self.open_window()
        # B hands s1 to C at boundary seq 1. C continues at seq 2 (one continuous chain),
        # and the overlap boundary is a single source position counted once.
        self.handoff("s1", "B", "C", 1, 26)
        self.produce("c0", 19, 27, "s1", "C", 2)
        # Before C seals, the tail producer is unsealed: closure must fail even though B's
        # old seal and every observed sequence look tidy.
        refusal = self.close(28)
        self.assertEqual(refusal["status"], "window_not_closed")
        self.assertTrue(any("s1:producer_unsealed" in r for r in refusal["reasons"]))
        self.seal("s1", "C", 2, 20, 29)
        receipt = self.close(30)
        self.assertEqual(receipt["status"], "window_closed")
        check = self.check()
        s1 = self.shard_report(check, "s1")
        self.assertEqual([h["continuous"] for h in s1["handoffs"]], [True])
        self.assertEqual(s1["union_seqs"], [1, 2])
        self.assertEqual(s1["overlaps"], 0)
        self.assertEqual(s1["tail_producer"], "C")
        self.assertEqual(s1["tail_occurred_bound"], 20)

        # A re-emission at the handoff boundary is one overlapping source position, not a
        # duplicate obligation and not a reason to take the max water level blindly.
        overlap = self.produce("c1", 15, 31, "s1", "C", 1)
        self.assertEqual(overlap["breaches"], ["hist-10-20"])  # window already closed
        s1 = self.shard_report(self.check(), "s1")
        self.assertEqual(s1["union_seqs"], [1, 2])
        self.assertEqual(s1["overlaps"], 1)

    def test_discontinuous_handoff_boundary_leaves_window_open(self):
        self.contract()
        self.produce("a0", 11, 11, "s0", "A", 1)
        self.produce("a2", 12, 12, "s2", "A", 1)
        self.produce("b0", 18, 18, "s1", "B", 1)
        self.seal("s0", "A", 1, 20, 19)
        self.seal("s2", "A", 1, 20, 19)
        self.seal("s1", "B", 1, 18, 19)
        self.open_window()
        # B claims a boundary at seq 3 although it only produced through seq 1: the
        # 18->19 coverage is discontinuous and must not be papered over by max watermarks.
        self.handoff("s1", "B", "C", 3, 26)
        self.produce("c0", 19, 27, "s1", "C", 4)
        self.seal("s1", "C", 4, 20, 29)
        refusal = self.close(30)
        self.assertEqual(refusal["status"], "window_not_closed")
        self.assertTrue(any("s1:handoff_boundary_not_continuous" in r for r in refusal["reasons"]))
        s1 = self.shard_report(self.check(), "s1")
        self.assertFalse(s1["handoffs"][0]["continuous"])
        self.assertEqual(s1["gaps"], [2, 3])

    def test_within_producer_source_seq_hole_is_not_hidden_by_local_max(self):
        self.contract()
        # s0 and s2 are complete; s1 has seq 1 and 3 but is missing seq 2.
        self.produce("a0", 11, 11, "s0", "A", 1)
        self.produce("a2", 12, 12, "s2", "A", 1)
        self.produce("b0", 13, 13, "s1", "B", 1)
        self.produce("b2", 16, 16, "s1", "B", 3)
        self.seal("s0", "A", 1, 20, 19)
        self.seal("s2", "A", 1, 20, 19)
        # The seal even claims seq 3 is the top, so the local max equals the sealed seq;
        # the hole at seq 2 must still keep the window open.
        self.seal("s1", "B", 3, 20, 19)
        self.open_window()
        refusal = self.close(22)
        self.assertEqual(refusal["status"], "window_not_closed")
        self.assertTrue(any("s1:source_seq_gap" in r for r in refusal["reasons"]))
        s1 = self.shard_report(self.check(), "s1")
        self.assertEqual(s1["gaps"], [2])
        self.assertEqual(s1["union_seqs"], [1, 3])

    def test_local_max_is_not_proof_and_uncovered_shard_keeps_window_open(self):
        self.contract()
        self.seed_partial_production()
        self.open_window()
        # Bind a fourth shard that has zero production evidence.
        self.open_window(at=12, shards=SHARDS + ["s3"], window="hist-four")
        refusal = self.close(22, window="hist-four")
        self.assertEqual(refusal["status"], "window_not_closed")
        self.assertTrue(any("s3:shard_without_production_evidence" in r for r in refusal["reasons"]))
        # Conversely, an extra shard appearing outside the bound set cannot extend the
        # promise silently: binding only s0..s2 while s4 gets production leaves it open.
        self.produce("x0", 13, 13, "s4", "D", 1)
        refusal = self.close(23)
        self.assertEqual(refusal["status"], "window_not_closed")
        self.assertTrue(any("s4:shard_covered_but_not_bound_to_window" in r for r in refusal["reasons"]))

    def test_post_closure_late_event_and_conflicting_proof_breach_with_real_redelivery(self):
        self.contract()
        self.seed_partial_production()
        self.open_window()
        self.produce("b1", 19, 23, "s1", "B", 2)
        self.seal("s1", "B", 2, 20, 24)
        first = self.close(25)
        self.assertEqual(first["status"], "window_closed")
        original_credential = first["credential"]

        # A new event occurring at 17 arrives late: in-window, after closure.
        late = self.produce("b2", 17, 40, "s1", "B", 3)
        self.assertEqual(late["breaches"], ["hist-10-20"])
        # Real supplementary delivery under the live contract, stable delivery key.
        self.assertEqual(late["deliveries"],
                         [{"subscription": "labels",
                           "delivery": delivery_key("labels", "b2"), "new": True}])
        receipt = self.check()
        self.assertEqual(receipt["state"], "breached")
        self.assertEqual(receipt["open_breaches"], ["late_event_after_closure"])
        # The original credential is retained untouched; close refuses while breached.
        self.assertEqual(self.close(41)["status"], "window_integrity_breached")
        self.assertEqual([r["credential"] for r in self.rows("closure_credentials")],
                         [original_credential])

        # A contradictory producer proof (seal regression) is itself a breach.
        regression = self.seal("s1", "B", 2, 16, 42, evidence="seal-contradiction")
        self.assertEqual(regression["status"], "seal_regression")
        self.assertEqual(regression["breaches"], ["hist-10-20"])
        self.assertIn("seal_conflict_after_closure", self.check()["open_breaches"])

        # Two events claiming the same source position is a conflicting production proof.
        clash = self.produce("b3", 17, 43, "s1", "B", 3)
        self.assertEqual(clash["status"], "producer_seq_conflict")
        self.assertEqual(clash["held_event"], "b2")
        self.assertEqual(clash["breaches"], ["hist-10-20"])
        self.assertIn("production_conflict_after_closure", self.check()["open_breaches"])

        # The late event really goes out through the normal delivery pipeline.
        batch = self.send("batch", batch="makeup", subscription="labels", version=1, at=44, limit=10)
        self.assertIn(delivery_key("labels", "b2"), {m["delivery"] for m in batch["members"]})
        ack = self.send("ack", batch="makeup", receipt="receipt-makeup", at=45,
                        outcomes=[{"delivery": m["delivery"], "outcome": "accepted"}
                                  for m in batch["members"]])
        self.assertEqual(ack["remaining"], 0)

        # Full production coverage again, with a new bound that covers the late seq.
        # Each breach is acknowledged explicitly through a journaled command; the rows stay
        # as evidence. Recovery then mints a fresh credential; the old one stays unmodified.
        self.seal("s1", "B", 3, 20, 46, evidence="seal-recovered")
        for kind in ("late_event_after_closure", "seal_conflict_after_closure",
                     "production_conflict_after_closure"):
            resolved = self.send("resolve_breach", window="hist-10-20", kind=kind,
                                 at=46, resolver="auditor")
            self.assertEqual(resolved["status"], "breach_resolved")
        self.assertEqual(self.check()["state"], "open")
        # Breach history is retained, marked resolved rather than deleted.
        self.assertEqual(len(self.rows("integrity_breaches")), 3)
        self.assertTrue(all(r["resolved_at"] is not None for r in self.rows("integrity_breaches")))
        second = self.close(47)
        self.assertEqual(second["status"], "window_closed")
        self.assertNotEqual(second["credential"], original_credential)
        credentials = [r["credential"] for r in self.rows("closure_credentials")]
        self.assertEqual(sorted(credentials), sorted([original_credential, second["credential"]]))
        self.assertEqual(self.check()["state"], "closed")

    def test_out_of_bound_events_keep_delivering_in_real_time(self):
        self.contract()
        self.seed_partial_production()
        self.open_window()
        self.produce("b1", 19, 23, "s1", "B", 2)
        self.seal("s1", "B", 2, 20, 24)
        self.assertEqual(self.close(25)["status"], "window_closed")
        # occurred == until_at is outside the half-open window: no breach, still delivered.
        # It rides a shard the window never bound, so the closure promise is untouched.
        outside = self.produce("after", 20, 30, "s9", "E", 1)
        self.assertEqual(outside["breaches"], [])
        self.assertEqual(outside["deliveries"][0]["delivery"], delivery_key("labels", "after"))
        self.assertEqual(self.check()["state"], "closed")

    def test_decisions_replay_through_fresh_sqlite_including_breaches(self):
        self.contract()
        self.seed_partial_production()
        self.open_window()
        self.handoff("s1", "B", "C", 1, 26)
        self.produce("c0", 19, 27, "s1", "C", 2)
        self.seal("s1", "C", 2, 20, 29)
        self.close(30)
        self.produce("late", 17, 40, "s1", "C", 3)
        self.compare_fresh_replay()
        self.assertEqual(self.check()["state"], "breached")

    def test_unknown_window_and_duplicate_identities_are_rejected(self):
        self.assertEqual(self.check(window="missing")["status"], "window_unknown")
        self.contract()
        self.produce("a0", 11, 11, "s0", "A", 1)
        with self.assertRaises(Invalid):
            self.produce("a0", 12, 12, "s0", "A", 2)  # event identity already recorded
        self.open_window()
        with self.assertRaises(Invalid):
            self.open_window()  # window ID already exists
