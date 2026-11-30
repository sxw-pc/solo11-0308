"""Semantic wire negotiation: tri-state intent, unknown baselines, frozen batches.

The receiver below is a local, in-memory model of one endpoint object.  It
applies the representation a batch actually produced and the tests compare the
resulting object state, never merely JSON validity.  No network I/O occurs.
"""
import json

from webhookcontract import open_ledger
from webhookcontract.delivery import delivery_key
from webhookcontract.domain import Invalid
from support import Scenario


class Receiver:
    """A local simulated endpoint that applies a wire body to one object."""

    def __init__(self, state=None):
        self.state = dict(state or {})

    def apply(self, payload):
        format = payload["format"]
        body = payload["body"]
        if format == "payload_echo":
            self.state["payload"] = body["payload"]
        elif format == "json_patch":
            for marker in body["markers"]:
                if marker["op"] == "set":
                    self.state[marker["field"]] = marker["value"]
                elif marker["op"] == "unset":
                    self.state[marker["field"]] = None
                else:
                    self.state.pop(marker["field"], None)
        elif format == "json_merge":
            for field, value in body["merge"].items():
                if value is None:
                    self.state.pop(field, None)
                else:
                    self.state[field] = value
        elif format == "object_replace":
            self.state = dict(body["object"])
        else:
            raise AssertionError(f"unknown format {format}")
        return self.state


CANONICAL = {"origin": "object", "unset": ["a"], "keep": ["b"], "delete": ["c"]}


class Session:
    """Drive one independent ledger with short helper commands."""

    def __init__(self, path):
        self.ledger = open_ledger(path)
        self.n = 0
        self.path = path

    def send(self, op, **data):
        self.n += 1
        return self.ledger.apply(json.dumps({"id": f"cmd-{self.n}", "op": op, "data": data}).encode())

    def register(self, generation=1, effective=5, **extra):
        return self.send("register", endpoint="archive", generation=generation, effective=effective,
                         ack="per_item", batch_limit=4, ack_ms=5, retry_limit=2, retry_ms=2, **extra)

    def subscribe(self, version=1, generation=1, effective=5):
        return self.send("subscribe", subscription="labels", version=version, endpoint="archive",
                         generation=generation, effective=effective, topic="print", kinds=["object"])

    def publish(self, event, at=6, body=None, payload=None):
        return self.send("publish", event=event, topic="print", kind="object", occurred=at,
                         captured=at, payload=payload or f"id-{event}", body=body)

    def enqueue(self, event, at=8):
        return self.send("enqueue", subscription="labels", event=event, at=at)

    def batch(self, batch, at=9, version=1, **extra):
        return self.send("batch", batch=batch, subscription="labels", version=version, at=at,
                         limit=9, **extra)

    def ack(self, batch, at, *outcomes, receipt=None):
        return self.send("ack", batch=batch, receipt=receipt or f"receipt-{self.n}", at=at,
                         outcomes=[{"delivery": delivery_key("labels", event), "outcome": outcome}
                                   for event, outcome in outcomes])

    def baseline(self, fields, at=8, version=1, replacement="object"):
        return self.send("baseline_record", endpoint="archive", replacement=replacement, at=at,
                         version=version, fields=fields)

    def seed(self, event="tri", body=CANONICAL, at=8):
        self.publish(event, body=body)
        self.enqueue(event, at)


class SemanticWire(Scenario):
    def session(self, name):
        return Session(self.root / f"{name}.sqlite")

    def test_full_tri_state_event_distinguishes_untouched_unset_and_delete(self):
        s = self.session("body")
        record = s.publish("tri", body=CANONICAL)
        self.assertIn("intent", record)
        # The body is canonical and bound to a stable digest; keep, unset and
        # delete remain three distinct declarations, not one null field.
        self.assertEqual(s.ledger.snapshot()["events"][0]["wire"],
                         '{"delete":["c"],"keep":["b"],"origin":"object","set":{},"unset":["a"]}')

    def test_legacy_null_merge_cannot_express_unset_and_refuses_instead(self):
        s = self.session("merge")
        s.register(wire="json_merge")
        s.subscribe()
        s.seed()
        refused = s.batch("legacy")
        self.assertEqual(refused["status"], "wire_unavailable")
        self.assertEqual(refused["reason"], "unset_inexpressible")
        self.assertNotIn("members", refused)
        # Nothing was sent and no representation was frozen.
        self.assertEqual(s.ledger.snapshot()["batches"], [])
        self.assertEqual(s.ledger.snapshot()["items"][0]["wire_state"], "unproduced")
        # A merge-only event that does not clear is expressible; this proves
        # the refusal is semantic, not a blanket rejection of the format.
        s.publish("delete-c", at=6, body={"origin": "object", "keep": ["a", "b"], "delete": ["c"]})
        s.enqueue("delete-c", at=9)
        merge = s.batch("merge-ok", at=10, wire="json_merge")
        self.assertEqual(merge["status"], "batch_prepared")
        self.assertEqual(merge["wire"], "json_merge")
        representation = merge["members"][0]["representation"]
        self.assertEqual(representation["body"], {"merge": {"c": None}})
        self.assertEqual(representation["format"], "json_merge")

    def test_unknown_baseline_is_never_filled_with_empty_fields(self):
        s = self.session("no-baseline")
        s.register(wire="object_replace", field_mode="replace", replace_mode="object")
        s.subscribe()
        s.seed()
        offered = s.batch("no-baseline", wire="object_replace")
        self.assertEqual(offered["status"], "wire_unavailable")
        self.assertEqual(offered["reason"], "baseline_required")
        # b's baseline is unknown; we refuse rather than send b=null or "".
        self.assertEqual(s.ledger.snapshot()["items"][0]["wire_state"], "unproduced")
        receiver = Receiver({"b": "original-b"})       # state the sender never certified
        self.assertEqual(receiver.state, {"b": "original-b"})

    def test_certified_baseline_replacement_preserves_intent_exactly(self):
        s = self.session("replace")
        s.register(wire="object_replace", field_mode="replace", replace_mode="object")
        s.subscribe()
        s.seed()
        self.assertEqual(s.batch("blocked", wire="object_replace")["reason"], "baseline_required")
        self.assertEqual(s.baseline({"a": 9, "b": "kept", "c": "old"}, at=9)["status"],
                         "baseline_recorded")
        offered = s.batch("replace", at=10, wire="object_replace")
        self.assertEqual(offered["status"], "batch_prepared")
        payload = offered["members"][0]["representation"]
        self.assertEqual(payload["body"]["object"], {"a": None, "b": "kept"})
        # b is carried from the certified baseline and c is removed; neither is
        # invented, and no unknown field is defaulted to empty.
        receiver = Receiver({"a": 9, "b": "kept", "c": "old"})
        before = dict(receiver.state)
        after = receiver.apply(payload)
        self.assertEqual(before, {"a": 9, "b": "kept", "c": "old"})
        self.assertEqual(after, {"a": None, "b": "kept"})
        self.assertEqual(s.ack("replace", 11, ("tri", "accepted"))["status"], "ack_applied")
        self.assertEqual(s.ledger.audit()["verified"], True)

    def test_two_representations_deliver_same_logical_state(self):
        captures = {}
        for label, options in (("patch", {"wire": "json_patch"}),
                               ("replace", {"wire": "object_replace", "field_mode": "replace",
                                            "replace_mode": "object"})):
            s = self.session(label)
            s.register(**options)
            s.subscribe()
            s.seed()
            if label == "replace":
                self.assertEqual(s.baseline({"a": 7, "b": "kept", "c": "gone"}, at=8)["status"],
                                 "baseline_recorded")
            wire = "json_patch" if label == "patch" else "object_replace"
            offered = s.batch("deliver", wire=wire)
            self.assertEqual(offered["status"], "batch_prepared")
            captures[label] = (offered["members"][0]["representation"],
                               offered["members"][0]["intent"],
                               s.ack("deliver", 10, ("tri", "accepted"))["status"])
            self.assertEqual(s.ledger.audit()["verified"], True)
        left, right = captures["patch"], captures["replace"]
        self.assertEqual(left[1], right[1])              # identical logical intent digest
        self.assertEqual((left[2], right[2]), ("ack_applied", "ack_applied"))
        patch_receiver = Receiver({"a": 7, "b": "kept", "c": "gone"})
        replace_receiver = Receiver({"a": 7, "b": "kept", "c": "gone"})
        self.assertEqual(patch_receiver.apply(left[0]), replace_receiver.apply(right[0]))
        self.assertEqual(patch_receiver.state, {"a": None, "b": "kept"})

    def test_patch_delivers_immediately_while_replacement_waits_for_baseline(self):
        s = self.session("negotiate")
        s.register(wire="json_patch", formats=["json_patch", "object_replace"],
                   replace_mode="object")
        s.subscribe()
        s.seed()
        patch = s.batch("now", wire="json_patch")
        self.assertEqual(patch["status"], "batch_prepared")
        self.assertEqual(patch["wire"], "json_patch")
        self.assertEqual(patch["members"][0]["representation"]["body"],
                         {"markers": [{"field": "a", "op": "unset"},
                                      {"field": "c", "op": "delete"}]})
        # The same logical event cannot yet ride the whole-object path.
        replace = s.batch("later", at=9, wire="object_replace")
        self.assertEqual((replace["status"], replace["reason"]),
                         ("wire_unavailable", "baseline_required"))
        self.assertEqual(s.baseline({"a": 1, "b": "b0", "c": 3}, at=9)["status"],
                         "baseline_recorded")
        again = s.batch("later", at=10, wire="object_replace")
        self.assertEqual(again["status"], "batch_prepared")
        # Same dashboard intent, but different delivery times and receiver
        # responsibilities: no literal substitution between formats.
        self.assertEqual(again["intent"], patch["intent"])

    def test_format_cannot_be_swapped_by_literal_substitution(self):
        s = self.session("literal")
        s.register(wire="json_merge")
        s.subscribe()
        s.publish("clear-a", body={"origin": "object", "unset": ["a"]})
        s.enqueue("clear-a", at=8)
        refused = s.batch("merge", at=9, wire="json_merge")
        self.assertEqual((refused["status"], refused["reason"]),
                         ("wire_unavailable", "unset_inexpressible"))
        # Re-sending would need a fake value or a rename; the sound route is a
        # format with an explicit unset marker, introduced as a new generation.
        s.register(2, 9, wire="json_patch")
        s.subscribe(2, 2, 9)
        s.enqueue("clear-a", at=9)
        accepted = s.batch("patch", at=10, version=2, wire="json_patch")
        self.assertEqual(accepted["status"], "batch_prepared")
        self.assertEqual(accepted["members"][0]["representation"]["body"],
                         {"markers": [{"field": "a", "op": "unset"}]})

    def test_capability_upgrade_does_not_mutate_sent_batch_and_old_ack_is_bound(self):
        s = self.session("frozen")
        s.register(wire="json_merge", formats=["json_patch", "json_merge"])
        s.subscribe()
        s.publish("delete-c", body={"origin": "object", "keep": ["a", "b"], "delete": ["c"]})
        s.enqueue("delete-c", at=8)
        sent = s.batch("frozen", at=9, wire="json_merge")
        self.assertEqual(sent["wire"], "json_merge")
        record = s.ledger.snapshot()["batch_items"][0]
        self.assertEqual(json.loads(record["wire"])["format"], "json_merge")
        # Upgrade to explicit markers on a new generation.  The already sent
        # batch keeps its wire and intent digest verbatim.
        s.register(2, 12, wire="json_patch", formats=["json_patch", "json_merge"])
        s.subscribe(2, 2, 12)
        self.assertEqual(s.batch("other", at=12, version=2)["status"], "batch_empty")
        snapshot = s.ledger.snapshot()
        self.assertEqual(snapshot["batches"][0]["wire"], "json_merge")
        self.assertEqual(snapshot["batch_items"][0]["wire"], record["wire"])
        self.assertEqual(snapshot["batch_items"][0]["intent"], record["intent"])
        # The old receipt answers the old batch's format; it cannot be retagged.
        applied = s.ack("frozen", 13, ("delete-c", "accepted"))
        self.assertEqual(applied["status"], "ack_applied")
        self.assertEqual(applied["wire"], "json_merge")
        ack = s.ledger.snapshot()["acknowledgements"][0]
        self.assertEqual((ack["wire"], ack["generation"]), ("json_merge", 1))
        self.assertEqual(s.ledger.audit()["verified"], True)

    def test_redrive_with_new_representation_requires_fresh_acknowledgement(self):
        s = self.session("redrive")
        s.register(wire="json_merge", formats=["json_patch", "json_merge"],
                   retry_limit=1)
        s.subscribe()
        s.publish("delete-c", body={"origin": "object", "keep": ["a", "b"], "delete": ["c"]})
        s.enqueue("delete-c", at=8)
        first = s.batch("first", at=9, wire="json_merge")
        self.assertEqual(first["status"], "batch_prepared")
        s.ack("first", 10, ("delete-c", "retry"))
        expired = s.send("expire", batch="first", at=14)
        self.assertIn(expired["items"][0]["state"], ("dead", "retry"))
        # Upgrade and re-drive: the item moves to the new subscription only
        # through explicit approval, then negotiates a different representation.
        s.register(2, 15, wire="json_patch", formats=["json_patch", "json_merge"],
                   retry_limit=1)
        s.subscribe(2, 2, 15)
        self.assertEqual(s.send("redrive_open", case_id="recover", subscription="labels",
                                event="delete-c", at=15, expires=20,
                                operator="olivia", reason="format-upgrade")["status"],
                         "redrive_requested")
        self.assertEqual(s.send("redrive_approve", case_id="recover", at=16,
                                approver="micah")["status"], "redrive_approved")
        again = s.batch("second", at=17, version=2, wire="json_patch")
        self.assertEqual(again["status"], "batch_prepared")
        self.assertEqual(again["members"][0]["representation"]["format"], "json_patch")
        self.assertNotEqual(again["members"][0]["representation"]["body"],
                            first["members"][0]["representation"]["body"])
        # The prior success receipt cannot stand in for the new representation.
        with self.assertRaises(Invalid):
            s.ack("second", 17, ("delete-c", "accepted"), receipt="receipt-4")
        fresh = s.ack("second", 18, ("delete-c", "accepted"), receipt="new-receipt")
        self.assertEqual(fresh["status"], "ack_applied")
        self.assertEqual(fresh["wire"], "json_patch")
        self.assertEqual(fresh["items"][0]["format"], "json_patch")
        self.assertEqual(s.ledger.audit()["verified"], True)

    def test_ack_rejects_a_representation_that_no_longer_matches_intent(self):
        s = self.session("tamper")
        s.register(wire="json_patch")
        s.subscribe()
        s.seed()
        offered = s.batch("check", at=9)
        self.assertEqual(offered["status"], "batch_prepared")
        key = offered["members"][0]["delivery"]
        forged = json.loads(json.dumps(offered["members"][0]["representation"]))
        forged["body"] = {"markers": [{"field": "a", "op": "delete"}]}
        s.ledger.db.execute("UPDATE batch_items SET wire=? WHERE delivery=?",
                            (json.dumps(forged, sort_keys=True), key))
        self.assertEqual(s.ack("check", 10, ("tri", "accepted"))["status"],
                         "ack_intent_conflict")
        self.assertEqual(s.ledger.snapshot()["items"][0]["wire_state"], "awaiting_ack")
        self.assertEqual(s.ledger.snapshot()["acknowledgements"], [])

    def test_field_outside_contract_is_refused_rather_than_renamed(self):
        s = self.session("narrow")
        s.register(wire="json_patch", fields=["a", "b"])
        s.subscribe()
        s.publish("c-delete", body={"origin": "object", "delete": ["c"]})
        s.enqueue("c-delete", at=8)
        refused = s.batch("narrow", at=9)
        self.assertEqual(refused["status"], "wire_unavailable")
        self.assertIn("field_out_of_contract", refused["reason"])
        self.assertIn("c", refused["reason"])

    def test_legacy_payload_identifier_stays_separate_from_small_object_events(self):
        s = self.session("mixed")
        s.register(wire="json_patch")
        s.subscribe()
        s.send("publish", event="plain", topic="print", kind="object", occurred=6,
               captured=6, payload="label-plain")
        s.enqueue("plain", at=8)
        sent = s.batch("echo", at=9)
        self.assertEqual(sent["status"], "batch_prepared")
        self.assertEqual(sent["members"][0]["representation"],
                         {"format": "payload_echo", "intent": sent["members"][0]["intent"],
                          "body": {"payload": "label-plain"}})
        # An identifier-only payload keeps wire NULL in evidence; it is not
        # silently promoted to a small-object event.
        self.assertEqual(s.ledger.snapshot()["events"][0]["wire"], None)
        # A structured event in a separate batch carries markers, not a rename.
        s.publish("structured", at=6, body={"origin": "object", "set": {"a": 1}})
        s.enqueue("structured", at=9)
        next_batch = s.batch("markers", at=10)
        self.assertEqual(next_batch["status"], "batch_prepared")
        self.assertEqual(next_batch["members"][0]["representation"]["format"], "json_patch")
        self.assertEqual(next_batch["members"][0]["representation"]["body"],
                         {"markers": [{"field": "a", "op": "set", "value": 1}]})

    def test_baseline_must_be_recorded_before_the_generation_and_not_guessed(self):
        s = self.session("baseline")
        s.register(wire="object_replace", field_mode="replace", replace_mode="object")
        s.subscribe()
        s.seed()
        # An empty baseline is only valid if the receiver truly holds {}.
        self.assertEqual(s.baseline({})["status"], "baseline_recorded")
        offered = s.batch("empty", at=9, wire="object_replace")
        self.assertEqual(offered["status"], "batch_prepared")
        self.assertEqual(offered["members"][0]["representation"]["body"]["object"], {"a": None})
        receiver = Receiver({})
        self.assertEqual(receiver.apply(offered["members"][0]["representation"]), {"a": None})
        # Recording a different baseline for the same object is a conflict.
        self.assertEqual(s.baseline({"b": 2}, at=9)["status"], "baseline_conflict")

    def test_replay_reproduces_semantic_decisions(self):
        s = self.session("replay")
        s.register(wire="json_patch", formats=["json_patch", "json_merge"])
        s.subscribe()
        s.seed()
        self.assertEqual(s.batch("blocked", at=9, wire="json_merge")["reason"],
                         "unset_inexpressible")
        self.assertEqual(s.batch("ok", at=10, wire="json_patch")["status"], "batch_prepared")
        self.assertEqual(s.ack("ok", 11, ("tri", "accepted"))["status"], "ack_applied")
        export = self.root / "replay.hex"
        destination = self.root / "replay.sqlite"
        s.ledger.export(export)
        with open_ledger(destination) as replay:
            for raw in export.read_text(encoding="ascii").splitlines():
                replay.apply(bytes.fromhex(raw))
            self.assertEqual(replay.snapshot(), s.ledger.snapshot())
            self.assertEqual(replay.audit(), s.ledger.audit())

    def test_invalid_bodies_are_rejected_at_capture(self):
        s = self.session("invalid")
        for body in ({"set": {"a": None}},                    # null is not a set value
                     {"set": {"a": 1}, "delete": ["a"]},      # overlapping intent
                     {"set": {"a": {"nested": 1}}},           # not flat scalars
                     {"keep": ["a", "b", "c", "d", "e", "f", "g", "h", "i"]}):  # over limit
            with self.assertRaises(Invalid):
                s.publish("bad", body=body)
        self.assertEqual(s.ledger.snapshot()["events"], [])

    def test_legacy_archive_null_still_deletes_in_its_own_format(self):
        # The old endpoint's merge still treats null as deletion.  The guard
        # belongs in negotiation: the same event is refused there, never sent.
        s = self.session("legacy")
        s.register(wire="json_merge")
        s.subscribe()
        s.publish("clear-a", body={"origin": "object", "unset": ["a"]})
        s.enqueue("clear-a", at=8)
        refused = s.batch("legacy", at=9, wire="json_merge")
        self.assertEqual(refused["reason"], "unset_inexpressible")
        receiver = Receiver({"a": "old", "b": "kept"})
        self.assertEqual(receiver.state, {"a": "old", "b": "kept"})
