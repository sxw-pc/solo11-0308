"""Physical durability of the two-block coded archive: rank by real data, not receipt count."""
import hashlib

from webhookcontract.delivery import delivery_key, rebuild_pair, xor_bytes
from webhookcontract.store import digest
from support import Scenario

X = b"block-x-alpha-0001"
Y = b"block-y-bravo-0002"
P = xor_bytes(X, Y)
NODES = ("node-x", "node-y", "node-p")


def h(raw):
    return hashlib.sha256(raw).hexdigest()


class CodedArchiveDurability(Scenario):
    def publish_event(self, event="evt-1", at=10):
        return self.send("publish", event=event, topic="vault", kind="sealed",
                         occurred=at, captured=at, payload=f"identity-{event}")

    def open_archive(self, archive="arc-1", layout="coded", nodes=NODES, x=X, y=Y, at=11):
        return self.send("archive_open", archive=archive, event="evt-1", at=at, layout=layout,
                         nodes=list(nodes), block_x=x.hex(), block_y=y.hex())

    def ack_fragment(self, archive, node, line, shard_digest, at, disposition="accepted",
                     receipt=None):
        return self.send("archive_ack", archive=archive, receipt=receipt or f"frag-{self.n}",
                         at=at, node=node, line=line, shard_digest=shard_digest,
                         disposition=disposition)

    def seal(self, archive="arc-1", at=12, shards=(X, Y, P), nodes=NODES):
        results = []
        for line, (node, shard) in enumerate(zip(nodes, shards)):
            results.append(self.ack_fragment(archive, node, line, digest(shard), at + line))
        return results

    def test_coded_fragments_rebuild_originals_from_any_pair_at_test_level(self):
        # The test itself performs reconstruction instead of trusting the ledger label.
        self.assertEqual(digest(P), digest(xor_bytes(X, Y)))
        for pair in ((0, 1), (0, 2), (1, 2)):
            shards = {line: (X, Y, P)[line] for line in pair}
            rebuilt_x, rebuilt_y = rebuild_pair(shards)
            self.assertEqual((rebuilt_x, rebuilt_y), (X, Y))
            self.assertEqual(digest(rebuilt_x + rebuilt_y), digest(X + Y))
        # Two copies of x carry no information about y: the rank claim must not pass.
        self.assertNotEqual(digest(xor_bytes(X, X)), digest(Y))

    def test_two_confirmations_remain_rank_deficient_but_three_bound_lines_seal(self):
        self.publish_event()
        opened = self.open_archive()
        self.assertEqual(opened["status"], "archive_opened")
        self.assertEqual(opened["source_digest"], digest(X + Y))
        self.assertEqual(opened["shard_digests"],
                         {0: digest(X), 1: digest(Y), 2: digest(P)})
        first = self.ack_fragment("arc-1", NODES[0], 0, digest(X), 12)
        self.assertEqual((first["status"], first["rank"], first["durable"]),
                         ("archive_rank_deficient", 1, False))
        second = self.ack_fragment("arc-1", NODES[1], 1, digest(Y), 13)
        self.assertEqual((second["status"], second["rank"], second["durable"]),
                         ("archive_rank_deficient", 2, False))
        check = self.send("archive_verify", archive="arc-1")
        self.assertEqual(check["status"], "archive_rank_deficient")
        self.assertTrue(check["reconstruction_matches_contract"])
        self.assertEqual((check["reconstructed_digest_x"], check["reconstructed_digest_y"]),
                         (digest(X), digest(Y)))
        third = self.ack_fragment("arc-1", NODES[2], 2, digest(P), 14)
        self.assertEqual((third["status"], third["rank"], third["durable"]),
                         ("archive_durable", 3, True))
        self.assertEqual(self.rows("coded_archives")[0]["state"], "sealed")
        self.assertTrue(self.send("archive_verify", archive="arc-1")["durable"])

    def test_three_receipts_holding_x_x_parity_never_reach_durability(self):
        self.publish_event()
        self.open_archive()
        # Contract line 1 expects y on node-y, but that node actually holds another x.
        self.ack_fragment("arc-1", NODES[0], 0, digest(X), 12)
        fake_y = self.ack_fragment("arc-1", NODES[1], 1, digest(X), 13)
        self.assertEqual((fake_y["status"], fake_y["rank"], fake_y["durable"]),
                         ("archive_receipt_unbound", 1, False))
        parity = self.ack_fragment("arc-1", NODES[2], 2, digest(P), 14)
        self.assertEqual((parity["status"], parity["rank"]), ("archive_rank_deficient", 2))
        # Three receipts exist, but only two distinct bound lines: losing the parity
        # node leaves x alone, so the obligation must stay open.
        self.assertEqual(len(self.rows("archive_receipts")), 3)
        self.assertEqual(len(self.rows("archive_placements")), 2)
        self.assertEqual(self.send("archive_verify", archive="arc-1")["status"],
                         "archive_rank_deficient")

    def test_duplicate_rows_and_same_node_confirmations_add_no_rank(self):
        self.publish_event()
        self.open_archive()
        self.ack_fragment("arc-1", NODES[0], 0, digest(X), 12, receipt="r-1")
        again = self.ack_fragment("arc-1", NODES[0], 0, digest(X), 13, receipt="r-2")
        self.assertEqual((again["status"], again["rank"]), ("archive_rank_deficient", 1))
        # A second node reporting the same x digest against its own parity/y line is unbound.
        foreign = self.ack_fragment("arc-1", NODES[2], 2, digest(X), 14, receipt="r-3")
        self.assertEqual(foreign["status"], "archive_receipt_unbound")
        self.assertEqual(len(self.rows("archive_placements")), 1)
        self.assertEqual({r["line"] for r in self.rows("archive_placements")}, {0})

    def test_accepted_send_with_wrong_binding_is_transport_only(self):
        self.publish_event()
        self.open_archive()
        wrong_digest = self.ack_fragment("arc-1", NODES[0], 0, digest(Y), 12)
        self.assertEqual(wrong_digest["status"], "archive_receipt_unbound")
        wrong_node = self.ack_fragment("arc-1", NODES[2], 0, digest(X), 13)
        self.assertEqual(wrong_node["status"], "archive_receipt_unbound")
        rejected = self.ack_fragment("arc-1", NODES[1], 1, digest(Y), 14, disposition="rejected")
        self.assertEqual(rejected["status"], "archive_receipt_unbound")
        receipts = self.rows("archive_receipts")
        self.assertTrue(all(r["bound"] == 0 for r in receipts))
        self.assertEqual(self.rows("archive_placements"), [])
        self.assertFalse(self.send("archive_verify", archive="arc-1")["durable"])

    def test_replica_layout_is_selectable_but_never_promised_durable(self):
        self.publish_event()
        opened = self.open_archive(layout="replica")
        self.assertTrue(opened["infeasible"])
        self.assertEqual(opened["state"], "infeasible")
        self.assertEqual(self.rows("archive_contract_lines"), [])
        accepted = self.ack_fragment("arc-1", NODES[0], 0, digest(X), 12)
        self.assertEqual((accepted["status"], accepted["durable"]),
                         ("archive_layout_infeasible", False))
        self.assertEqual(self.send("archive_verify", archive="arc-1")["status"],
                         "archive_layout_infeasible")
        self.assertEqual(self.send("archive_lose", archive="arc-1", at=20, node=NODES[0])["status"],
                         "archive_layout_infeasible")
        # The transport receipt is still on record; no fragment placement was invented.
        self.assertEqual(len(self.rows("archive_receipts")), 1)
        self.assertEqual(self.rows("archive_placements"), [])

    def test_node_loss_opens_repair_for_missing_data_without_republishing_event(self):
        self.publish_event()
        self.open_archive()
        self.seal()
        events_before = self.rows("events")
        lose = self.send("archive_lose", archive="arc-1", at=20, node=NODES[1])
        self.assertEqual(lose["status"], "repair_opened")
        self.assertEqual((lose["line"], lose["event"]), (1, "evt-1"))
        self.assertEqual(self.rows("coded_archives")[0]["state"], "repairing")
        self.assertEqual(self.rows("archive_repairs")[0]["state"], "open")
        # The original event is not republished: identity evidence stays exactly one row.
        self.assertEqual(self.rows("events"), events_before)
        verified = {r["line"] for r in self.rows("archive_placements") if r["valid"]}
        self.assertEqual(verified, {0, 2})
        # Reconstruction from the two surviving shards still yields the frozen originals.
        surviving = {0: X, 2: P}
        rebuilt_x, rebuilt_y = rebuild_pair(surviving)
        self.assertEqual(digest(rebuilt_x + rebuilt_y), digest(X + Y))
        wrong = self.send("archive_repair_ack", repair=lose["repair"], receipt="bad-patch",
                          at=21, node=NODES[1], shard_digest=digest(X), disposition="accepted")
        self.assertEqual(wrong["status"], "archive_receipt_unbound")
        self.assertEqual(self.rows("archive_repairs")[0]["state"], "open")
        patched = self.send("archive_repair_ack", repair=lose["repair"], receipt="good-patch",
                            at=22, node=NODES[1], shard_digest=digest(Y), disposition="accepted")
        self.assertEqual((patched["status"], patched["durable"]), ("archive_durable", True))
        self.assertEqual(self.rows("coded_archives")[0]["state"], "sealed")
        self.assertEqual(self.rows("archive_repairs")[0]["state"], "closed")
        self.assertTrue(self.send("archive_verify", archive="arc-1")["durable"])
        self.assertEqual(self.rows("events"), events_before)

    def test_repair_cycle_repeats_for_each_node_and_preserves_delivery_records(self):
        # Normal single-endpoint delivery exists alongside the byte archive and must
        # keep its identity-string semantics and its confirmed business receipt.
        self.send("register", endpoint="frame", generation=1, effective=1, ack="per_item",
                  batch_limit=4, ack_ms=5, retry_limit=2, retry_ms=2)
        self.send("subscribe", subscription="labels", version=1, endpoint="frame", generation=1,
                  effective=1, topic="vault", kinds=["sealed"])
        self.publish_event()
        self.send("enqueue", subscription="labels", event="evt-1", at=10)
        prepared = self.send("batch", batch="batch-1", subscription="labels", version=1,
                             at=10, limit=4)
        key = prepared["members"][0]["delivery"]
        self.assertEqual(key, delivery_key("labels", "evt-1"))
        normal = self.send("ack", batch="batch-1", receipt="business-receipt", at=11,
                           outcomes=[{"delivery": key, "outcome": "accepted"}])
        self.assertEqual(normal["items"][0]["state"], "delivered")
        self.open_archive(at=11)
        self.seal()
        items_before = self.rows("items")
        receipts_before = self.rows("acknowledgements")
        for lost_node, line in zip(NODES, (0, 1, 2)):
            lose = self.send("archive_lose", archive="arc-1", at=30 + line, node=lost_node)
            self.assertEqual(lose["status"], "repair_opened")
            shard = (X, Y, P)[line]
            healed = self.send("archive_repair_ack", repair=lose["repair"],
                               receipt=f"patch-{line}", at=31 + line, node=lost_node,
                               shard_digest=digest(shard), disposition="accepted")
            self.assertEqual(healed["status"], "archive_durable")
            # Delivery key, item state and business receipt survive untouched.
            self.assertEqual(self.rows("items"), items_before)
            self.assertEqual(self.rows("acknowledgements"), receipts_before)
            self.assertEqual(self.rows("items")[0]["delivery"], key)
        self.assertEqual(len(self.rows("events")), 1)

    def test_same_line_can_fail_a_second_time_after_a_closed_repair(self):
        self.publish_event()
        self.open_archive()
        self.seal()
        for attempt in (1, 2):
            lose = self.send("archive_lose", archive="arc-1", at=40 + attempt, node=NODES[1])
            self.assertEqual(lose["status"], "repair_opened")
            self.assertEqual(lose["line"], 1)
            healed = self.send("archive_repair_ack", repair=lose["repair"],
                               receipt=f"patch-y-{attempt}", at=41 + attempt, node=NODES[1],
                               shard_digest=digest(Y), disposition="accepted")
            self.assertEqual(healed["status"], "archive_durable")
        self.assertEqual([r["state"] for r in self.rows("archive_repairs")],
                         ["closed", "closed"])
        self.assertEqual(len(self.rows("events")), 1)

    def test_normal_ack_cannot_impersonate_archive_durability(self):
        self.send("register", endpoint="frame", generation=1, effective=1, ack="per_item",
                  batch_limit=4, ack_ms=5, retry_limit=2, retry_ms=2)
        self.send("subscribe", subscription="labels", version=1, endpoint="frame", generation=1,
                  effective=1, topic="vault", kinds=["sealed"])
        self.publish_event()
        self.send("enqueue", subscription="labels", event="evt-1", at=10)
        self.send("batch", batch="batch-1", subscription="labels", version=1, at=10, limit=4)
        self.send("ack", batch="batch-1", receipt="business-receipt", at=11,
                  outcomes=[{"delivery": delivery_key("labels", "evt-1"),
                             "outcome": "accepted"}])
        self.open_archive()
        # A delivered business item says nothing about physical fragment durability.
        self.assertEqual(self.rows("archive_placements"), [])
        self.assertFalse(self.send("archive_verify", archive="arc-1")["durable"])
        self.assertEqual(self.rows("items")[0]["state"], "delivered")

    def test_frozen_contract_fences_and_replay_equivalence(self):
        self.publish_event()
        self.open_archive()
        self.assertEqual(self.send("archive_ack", archive="missing", receipt="r-x", at=12,
                                   node=NODES[0], line=0, shard_digest=digest(X),
                                   disposition="accepted")["status"], "archive_unknown")
        self.ack_fragment("arc-1", NODES[0], 0, digest(X), 12, receipt="r-x")
        with self.assertRaisesRegex(ValueError, "receipt ID already used"):
            self.ack_fragment("arc-1", NODES[1], 1, digest(Y), 13, receipt="r-x")
        self.seal(at=14)
        late = self.ack_fragment("arc-1", NODES[1], 1, digest(Y), 30, receipt="late")
        self.assertEqual(late["status"], "archive_sealed")
        lose = self.send("archive_lose", archive="arc-1", at=31, node=NODES[2])
        self.assertEqual(lose["status"], "repair_opened")
        self.send("archive_repair_ack", repair=lose["repair"], receipt="patch", at=32,
                  node=NODES[2], shard_digest=digest(P), disposition="accepted")
        self.reopen()
        self.assertEqual(self.rows("coded_archives")[0]["state"], "sealed")
        self.compare_fresh_replay()

    def test_unequal_blocks_and_bad_node_sets_are_rejected(self):
        self.publish_event()
        with self.assertRaisesRegex(ValueError, "equal length"):
            self.open_archive(y=Y + b"z")
        with self.assertRaisesRegex(ValueError, "three distinct contract nodes"):
            self.open_archive(nodes=("a", "a", "b"), archive="arc-dup")
        self.assertEqual(self.rows("coded_archives"), [])
