import unittest

from webhookcontract.delivery import (MANIFEST_LABEL_BUDGET, decode_manifest, delivery_key,
                                      encode_manifest, label_subfield_bytes, member_digest)
from webhookcontract.domain import Invalid
from support import Scenario


def label(number):
    """A 33-byte ASCII event label."""
    return ("label-%02d-" % number).ljust(33, "x")


LABELS = [label(i) for i in range(1, 9)]  # eight known 33-byte event labels


class ManifestCodec(unittest.TestCase):
    def test_label_subfield_counts_actual_utf8_bytes(self):
        members = [{"delivery": "d%d" % i, "event": event, "try": 1, "run": 1}
                   for i, event in enumerate(LABELS[:4])]
        full = encode_manifest(members)
        self.assertEqual(label_subfield_bytes(full), 4 * 33)
        self.assertGreaterEqual(label_subfield_bytes(full), 132)
        self.assertGreater(label_subfield_bytes(full), MANIFEST_LABEL_BUDGET)
        wide = encode_manifest([{"delivery": "d", "event": "界" * 10, "try": 1, "run": 1}])
        self.assertEqual(label_subfield_bytes(wide), 30)  # UTF-8 bytes, not characters

    def test_references_shrink_the_label_subfield_and_round_trip(self):
        members = [{"delivery": delivery_key("labels", e), "event": e, "try": 2, "run": 1}
                   for e in LABELS[:4]]
        dictionary = {(m["delivery"], m["event"], m["run"]): i for i, m in enumerate(members)}
        wire = encode_manifest(members, dictionary, 1)
        self.assertEqual(wire["form"], "refs")
        self.assertEqual(wire["generation"], 1)
        self.assertLessEqual(label_subfield_bytes(wire), MANIFEST_LABEL_BUDGET)
        entries = {i: (m["delivery"], m["event"], m["run"]) for i, m in enumerate(members)}
        self.assertEqual(decode_manifest(wire, entries), members)
        self.assertEqual(member_digest(decode_manifest(wire, entries)), member_digest(members))
        # Without a dictionary the original full list is returned untouched.
        self.assertEqual(decode_manifest(encode_manifest(members)), members)

    def test_unknown_or_conflicting_references_are_rejected(self):
        members = [{"delivery": "d", "event": "e", "try": 1, "run": 1}]
        wire = encode_manifest(members, {("d", "e", 1): 0}, 1)
        with self.assertRaises(Invalid):
            decode_manifest(wire)  # no dictionary knowledge at all
        with self.assertRaises(Invalid):
            decode_manifest(wire, {1: ("d", "e", 1)})  # unknown reference
        conflict = decode_manifest(wire, {0: ("d", "e", 2)})  # conflicting entry expands...
        self.assertNotEqual(member_digest(conflict), member_digest(members))  # ...to another digest
        with self.assertRaises(Invalid):
            decode_manifest({"form": "mystery", "members": []})

    def test_dictionary_never_matches_by_label_or_stale_run_alone(self):
        members = [{"delivery": "d", "event": "e", "try": 1, "run": 2}]
        by_label = encode_manifest(members, {("other", "e", 2): 0}, 1)  # same label, other delivery
        self.assertEqual(by_label["form"], "full")
        stale_run = encode_manifest(members, {("d", "e", 1): 0}, 1)  # old run
        self.assertEqual(stale_run["form"], "full")


class DecodableManifest(Scenario):
    def setUp(self):
        super().setUp()
        self.send("register", endpoint="archive", generation=1, effective=5, ack="per_item",
                  batch_limit=4, ack_ms=50, retry_limit=2, retry_ms=2)
        self.send("subscribe", subscription="labels", version=1, endpoint="archive", generation=1,
                  effective=5, topic="print", kinds=["printed"])

    def publish(self, event, at=6):
        return self.send("publish", event=event, topic="print", kind="printed", occurred=at,
                         captured=at, payload="payload-%s" % event)

    def enqueue(self, event, at=8):
        return self.send("enqueue", subscription="labels", event=event, at=at)

    def seed(self, *events):
        for event in events:
            self.publish(event)
            self.enqueue(event)

    def install(self, generation, entries, at, receipt=None):
        return self.send("dictionary_install", endpoint="archive", generation=generation,
                         receipt=receipt or "receiver-persist-%d" % generation,
                         entries=entries, at=at)

    def reset(self, at, notice="receiver-restart-1"):
        return self.send("dictionary_reset", endpoint="archive", notice=notice, at=at)

    def batch(self, batch, at, limit=4):
        return self.send("batch", batch=batch, subscription="labels", version=1, at=at, limit=limit)

    def ack(self, batch, at, *events, digest=None):
        data = dict(batch=batch, receipt="receipt-%d" % self.n, at=at,
                    outcomes=[{"delivery": delivery_key("labels", e), "outcome": "accepted"}
                              for e in events])
        if digest is not None:
            data["manifest_digest"] = digest
        return self.send("ack", **data)

    def redeliver(self, batch, at):
        return self.send("manifest_redeliver", batch=batch, at=at)

    @staticmethod
    def entries(events, run=1):
        return [{"ref": i, "delivery": delivery_key("labels", e), "event": e, "run": run}
                for i, e in enumerate(events)]

    @staticmethod
    def expand(manifest, entries):
        return decode_manifest(manifest, {e["ref"]: (e["delivery"], e["event"], e["run"])
                                          for e in entries})

    def frozen_members(self, batch):
        events = {item["delivery"]: item["event"] for item in self.rows("items")}
        return [{"delivery": r["delivery"], "event": events[r["delivery"]],
                 "try": r["try"], "run": r["run"]}
                for r in self.rows("batch_items") if r["batch"] == batch]

    def test_references_fit_budget_and_expand_to_frozen_members(self):
        self.seed(*LABELS[:4])
        entries = self.entries(LABELS[:4])
        self.assertEqual(self.install(1, entries, 9)["status"], "dictionary_installed")
        prepared = self.batch("batch-1", 10)
        self.assertEqual(prepared["status"], "batch_prepared")
        self.assertEqual(prepared["manifest"]["form"], "refs")
        self.assertEqual(prepared["manifest"]["generation"], 1)
        self.assertEqual(prepared["manifest"]["members"], [{"ref": i, "try": 1} for i in range(4)])
        self.assertLessEqual(label_subfield_bytes(prepared["manifest"]), MANIFEST_LABEL_BUDGET)
        # Expansion matches the frozen members item by item: delivery, event, try and run.
        expanded = self.expand(prepared["manifest"], entries)
        frozen = [{"delivery": m["delivery"], "event": m["event"], "try": m["attempt"],
                   "run": m["run"]} for m in prepared["members"]]
        self.assertEqual(expanded, frozen)
        self.assertEqual(member_digest(expanded), prepared["digest"])
        self.assertEqual(member_digest(self.frozen_members("batch-1")), prepared["digest"])
        # A decodable batch needs no recovery; a digest-proven ack settles it.
        self.assertEqual(self.redeliver("batch-1", 11)["status"], "manifest_still_decodable")
        settled = self.ack("batch-1", 12, *LABELS[:4], digest=prepared["digest"])
        self.assertEqual((settled["status"], settled["remaining"]), ("ack_applied", 0))
        self.compare_fresh_replay()

    def test_dictionary_knowledge_comes_from_receipts_not_send_success(self):
        self.seed("a", "b", "c")
        first = self.batch("batch-1", 9, limit=2)
        self.assertEqual(first["status"], "batch_prepared")
        self.assertNotIn("manifest", first)  # un-negotiated endpoint: original full list
        self.assertEqual([m["event"] for m in first["members"]], ["a", "b"])
        self.assertEqual(self.rows("dictionaries"), [])
        self.assertEqual(self.ack("batch-1", 10, "a", "b")["status"], "ack_applied")
        second = self.batch("batch-2", 11)
        self.assertNotIn("manifest", second)  # a successful send taught nothing
        self.assertEqual(self.redeliver("batch-2", 12)["status"], "manifest_redelivery_fenced")
        self.assertEqual(self.ack("batch-2", 13, "c")["status"], "ack_applied")
        self.assertEqual(self.rows("dictionaries"), [])
        # Dictionary evidence requires a known endpoint and a monotonic generation.
        self.assertEqual(self.send("dictionary_install", endpoint="ghost", generation=1,
                                   receipt="ghost-1", entries=self.entries(["a"]), at=13)["status"],
                         "dictionary_endpoint_unknown")
        self.assertEqual(self.send("dictionary_reset", endpoint="ghost", notice="ghost-reset",
                                   at=13)["status"], "dictionary_endpoint_unknown")
        self.publish("d")
        self.enqueue("d", 14)
        self.assertEqual(self.install(1, self.entries(["d"]), 15)["status"], "dictionary_installed")
        self.assertEqual(self.install(1, self.entries(["d"]), 16,
                                      receipt="receiver-persist-dup")["status"],
                         "dictionary_generation_stale")
        third = self.batch("batch-3", 17)
        self.assertEqual(third["manifest"]["form"], "refs")
        self.assertEqual(third["manifest"]["members"], [{"ref": 0, "try": 1}])
        self.assertEqual(self.ack("batch-3", 18, "d")["status"], "ack_manifest_digest_required")
        self.assertEqual(self.ack("batch-3", 19, "d", digest=third["digest"])["status"],
                         "ack_applied")
        self.compare_fresh_replay()

    def test_in_flight_reset_recovers_without_reopening_attempts(self):
        self.seed(*LABELS)
        entries = self.entries(LABELS[:4])
        self.install(1, entries, 9)
        prepared = self.batch("batch-1", 10)
        self.assertEqual(prepared["manifest"]["form"], "refs")
        digest = prepared["digest"]
        attempts_before = {i["delivery"]: i["attempts"] for i in self.rows("items")}
        reset = self.reset(11)
        self.assertEqual((reset["status"], reset["voided"], reset["waiting"]),
                         ("dictionary_reset", 1, 1))
        self.assertEqual([d["state"] for d in self.rows("dictionaries")], ["void"])
        # The late reset leaves the sent manifest undecodable: no acknowledgement
        # can settle the batch, not even one carrying the correct digest.
        self.assertEqual(self.ack("batch-1", 12, *LABELS[:4])["status"], "ack_manifest_waiting")
        self.assertEqual(self.ack("batch-1", 13, *LABELS[:4], digest=digest)["status"],
                         "ack_manifest_waiting")
        states = {i["event"]: i["state"] for i in self.rows("items")}
        self.assertEqual({e: states[e] for e in LABELS[:4]},
                         {e: "in_flight" for e in LABELS[:4]})
        # Re-delivery supplies a self-contained manifest for the same frozen members.
        redelivered = self.redeliver("batch-1", 14)
        self.assertEqual(redelivered["status"], "manifest_redelivered")
        self.assertEqual(redelivered["manifest"]["form"], "full")
        self.assertEqual(redelivered["digest"], digest)
        frozen = [{"delivery": m["delivery"], "event": m["event"], "try": m["attempt"],
                   "run": m["run"]} for m in prepared["members"]]
        self.assertEqual(redelivered["manifest"]["members"],
                         sorted(frozen, key=lambda m: m["delivery"]))
        # Recovery reopened no business attempt and re-executed no member.
        self.assertEqual({i["delivery"]: i["attempts"] for i in self.rows("items")},
                         attempts_before)
        self.assertEqual(len(self.rows("batch_items")), 4)
        self.assertEqual({r["try"] for r in self.rows("batch_items")}, {1})
        manifest_row = [r for r in self.rows("batch_manifests") if r["batch"] == "batch-1"][0]
        self.assertEqual((manifest_row["form"], manifest_row["sends"],
                          manifest_row["decodable"], manifest_row["needs_digest"]),
                         ("full", 2, 1, 1))
        # Still the original try and run: only a matching expanded digest settles.
        self.assertEqual(self.ack("batch-1", 15, *LABELS[:4], digest="0" * 64)["status"],
                         "ack_manifest_digest_mismatch")
        settled = self.ack("batch-1", 16, *LABELS[:4], digest=digest)
        self.assertEqual((settled["status"], settled["remaining"]), ("ack_applied", 0))
        # New batches cannot use the voided dictionary: self-contained overflows
        # the 64-byte label budget (4 x 33 = 132) and must defer or split.
        deferred = self.batch("batch-2", 17)
        self.assertEqual(deferred["status"], "batch_manifest_over_budget")
        self.assertEqual((deferred["needed"], deferred["budget"]), (132, MANIFEST_LABEL_BUDGET))
        self.assertEqual(len(self.rows("batches")), 1)  # deferral consumed no batch ID
        split = self.batch("batch-2", 18, limit=1)
        self.assertEqual(split["status"], "batch_prepared")
        self.assertEqual(split["manifest"]["form"], "full")
        self.assertEqual(len(split["members"]), 1)
        self.assertEqual(label_subfield_bytes(split["manifest"]), 33)
        self.assertEqual(self.ack("batch-2", 19, LABELS[4])["status"], "ack_applied")
        self.compare_fresh_replay()

    def test_dictionary_entries_match_full_identity_not_label_or_old_run(self):
        self.seed(*LABELS[:4])
        # Same display labels and deliveries, but a stale run: no reference may be used.
        self.assertEqual(self.install(1, self.entries(LABELS[:4], run=7), 9)["status"],
                         "dictionary_installed")
        deferred = self.batch("batch-1", 10)
        self.assertEqual(deferred["status"], "batch_manifest_over_budget")
        self.assertEqual(deferred["needed"], 132)
        # A dictionary matching delivery, event and the current run enables references.
        self.assertEqual(self.install(2, self.entries(LABELS[:4]), 11)["status"],
                         "dictionary_installed")
        prepared = self.batch("batch-1", 12)
        self.assertEqual(prepared["manifest"]["form"], "refs")
        self.assertEqual(prepared["manifest"]["generation"], 2)
        self.assertEqual(self.ack("batch-1", 13, *LABELS[:4], digest=prepared["digest"])["status"],
                         "ack_applied")
        self.compare_fresh_replay()
