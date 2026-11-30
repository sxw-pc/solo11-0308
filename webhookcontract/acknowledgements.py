"""Acknowledge frozen batch membership and record retry eligibility per item.

A receipt is bound to the exact generation, wire format and logical intent the
batch was produced under.  Endpoint capability upgrades therefore never
reinterpret an already sent batch, and a re-driven representation must earn a
fresh acknowledgement instead of inheriting the old representation's success.
"""
import json

from . import contracts, delivery
from .domain import Invalid, identity, integer, object_list, pick, result, row
from .store import encode, sha256


SCHEMA = """
CREATE TABLE IF NOT EXISTS acknowledgements(
    receipt TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(batch),
    at INTEGER NOT NULL, disposition TEXT NOT NULL,
    generation INTEGER NOT NULL, wire TEXT NOT NULL, intent TEXT NOT NULL
);
"""


def remaining(db, batch):
    return {r["delivery"]: r for r in db.execute("""SELECT b.*,i.event,i.state,i.attempts,i.run AS current_run
        FROM batch_items b JOIN items i USING(delivery) WHERE b.batch=? AND b.disposition IS NULL
        ORDER BY b.delivery""",(batch,))}


def settle_item(db, item, at, outcome, basis):
    if item["state"] != "in_flight" or item["current_run"] != item["run"] or item["attempts"] != item["try"]:
        raise RuntimeError("receipt lost its in-flight fence")
    if outcome == "accepted":
        status, available = "delivered", at
        db.execute("""UPDATE items SET state=?,available=?,wire_state='confirmed'
                      WHERE delivery=?""",(status,available,item["delivery"]))
    else:
        if outcome == "retry" and item["try"] < basis["retry_limit"]:
            status = "retry"
            available = at + basis["retry_ms"] * 2**(item["try"]-1)
        else:
            status, available = "dead", at
        # An unconfirmed item has no representation left to honour; the next
        # attempt must renegotiate under whatever capability is current then.
        db.execute("""UPDATE items SET state=?,available=?,wire=NULL,wire_state='unproduced'
                      WHERE delivery=?""",(status,available,item["delivery"]))
    db.execute("UPDATE batch_items SET disposition=? WHERE batch=? AND delivery=?",
               (outcome,item["batch"],item["delivery"]))
    return {"event":item["event"],"delivery":item["delivery"],"state":status,
            "available":available,"format":_format(item["wire"]),"intent":item["intent"]}


def _format(wire_text):
    return None if wire_text is None else json.loads(wire_text)["format"]


def batch_intent(db, batch):
    rows = db.execute("SELECT delivery,intent FROM batch_items WHERE batch=? ORDER BY delivery",(batch,))
    return sha256(encode([[entry["delivery"],entry["intent"]] for entry in rows]))


def representation_effect(wire_text):
    """The logical effect a recorded representation asks a receiver to apply.

    This is derived from explicit markers only, so no baseline is guessed: a
    delete marker guarantees absence, set a value, unset a present null.
    """
    if wire_text is None:
        return None
    built = json.loads(wire_text)
    body = built["body"]
    effect = {"set": {}, "unset": set(), "delete": set(), "object": None}
    if built["format"] == "payload_echo":
        effect["set"] = {"payload": body["payload"]}
    elif built["format"] == "json_merge":
        for field, value in body["merge"].items():
            if value is None:
                effect["delete"].add(field)
            else:
                effect["set"][field] = value
    elif built["format"] == "json_patch":
        for marker in body["markers"]:
            op = marker["op"]
            if op == "set":
                effect["set"][marker["field"]] = marker["value"]
            elif op == "unset":
                effect["unset"].add(marker["field"])
            else:
                effect["delete"].add(marker["field"])
    elif built["format"] == "object_replace":
        effect["object"] = dict(body["object"])
    else:
        raise Invalid("unknown wire format in recorded representation")
    return effect


def effect_matches(event, effect):
    """Check a representation really carries the event's declared intent."""
    if event["wire"] is None:
        return effect is not None and effect["set"] == {"payload": event["payload"]}
    logical = json.loads(event["wire"])
    if any(effect["set"].get(field) != value for field, value in logical["set"].items()):
        return False
    if not set(logical["unset"]) <= effect["unset"]:
        return False
    if not set(logical["delete"]) <= effect["delete"]:
        return False
    if logical["unset"] and (set(logical["unset"]) & effect["delete"]):
        # A clearing silently downgraded to a deletion would pass a JSON check
        # while changing the meaning; reject it explicitly.
        return False
    if effect["object"] is not None:
        for field, value in logical["set"].items():
            if field not in effect["object"] or effect["object"][field] != value:
                return False
        for field in logical["unset"]:
            if field not in effect["object"] or effect["object"][field] is not None:
                return False
        for field in logical["delete"]:
            if field in effect["object"]:
                return False
    return True


def ack(db, batch, receipt, at, outcomes):
    identity(batch)
    identity(receipt)
    integer(at,"at")
    declared = {}
    for entry in object_list(outcomes,"outcomes"):
        if set(entry) != {"delivery","outcome"}:
            raise Invalid("ack entry requires delivery and outcome")
        key = identity(entry["delivery"])
        if key in declared:
            raise Invalid("duplicate ack item")
        declared[key] = pick(entry["outcome"],"outcome",("accepted","retry","permanent"))
    if row(db,"SELECT 1 FROM acknowledgements WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    work = row(db,"SELECT * FROM batches WHERE batch=?",batch)
    if not work or work["state"] != "open" or not work["sent"] <= at < work["expires"]:
        return result("ack_fenced",batch=batch)
    basis = contracts.exact_endpoint(db,work["endpoint"],work["generation"])
    if not contracts.active(basis,at) or not contracts.advance(db,work["endpoint"],at):
        return result("ack_fenced",batch=batch)
    capability = contracts.capability(basis)
    # The receipt answers this batch's own frozen representation, not the
    # endpoint's current capability.  A later upgrade cannot silently retarget
    # it, and an upgrade that drops a format cannot orphan a sent batch.
    if batch_intent(db,batch) != work["intent"]:
        return result("ack_intent_conflict",batch=batch)
    members = remaining(db,batch)
    if not declared.keys() <= members.keys():
        return result("ack_membership_conflict",batch=batch)
    if work["ack"] == "atomic" and (members.keys() != declared.keys() or len(set(declared.values())) != 1):
        return result("atomic_ack_required",batch=batch,required=len(members))
    for key in declared:
        entry = members[key]
        if _format(entry["wire"]) != work["wire"]:
            return result("ack_format_conflict",batch=batch,delivery=key)
        event = row(db,"SELECT * FROM events WHERE event=?",entry["event"])
        if delivery.event_intent(event) != entry["intent"]:
            return result("ack_intent_conflict",batch=batch,delivery=key)
        if not effect_matches(event,representation_effect(entry["wire"])):
            return result("ack_intent_conflict",batch=batch,delivery=key)
    settled = [settle_item(db,members[key],at,declared[key],basis) for key in sorted(declared)]
    if members.keys() == declared.keys():
        db.execute("UPDATE batches SET state='settled' WHERE batch=?",(batch,))
    db.execute("INSERT INTO acknowledgements VALUES(?,?,?,'ack',?,?,?)",
               (receipt,batch,at,work["generation"],work["wire"],work["intent"]))
    return result("ack_applied",batch=batch,items=settled,remaining=len(members)-len(declared),
                  generation=work["generation"],wire=work["wire"])


def expire(db, batch, at):
    identity(batch)
    integer(at,"at")
    work = row(db,"SELECT * FROM batches WHERE batch=?",batch)
    if not work or work["state"] != "open" or at < work["expires"]:
        return result("expiry_fenced",batch=batch)
    basis = contracts.exact_endpoint(db,work["endpoint"],work["generation"])
    if not contracts.active(basis,at) or not contracts.advance(db,work["endpoint"],at):
        return result("expiry_fenced",batch=batch)
    settled = [settle_item(db,item,at,"retry",basis) for item in remaining(db,batch).values()]
    db.execute("UPDATE batches SET state='expired' WHERE batch=?",(batch,))
    return result("batch_expired",batch=batch,items=settled)
