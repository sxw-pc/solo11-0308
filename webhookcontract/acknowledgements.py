"""Acknowledge frozen batch membership and record retry eligibility per item.

A batch sent with a referenced manifest can only settle after the receiver
proves it expanded the manifest correctly: the acknowledgement must carry the
digest of the expanded members and it must match the frozen delivery, event,
try and run of every member.  While a referenced manifest is undecodable
(dictionary reset before self-contained re-delivery) no acknowledgement can
settle the batch at all — not even one that only remembered the batch number.
"""
from . import contracts
from .domain import Invalid, identity, integer, object_list, pick, result, row

SCHEMA = """
CREATE TABLE IF NOT EXISTS acknowledgements(
    receipt TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(batch),
    at INTEGER NOT NULL, disposition TEXT NOT NULL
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
    elif outcome == "retry" and item["try"] < basis["retry_limit"]:
        status = "retry"
        available = at + basis["retry_ms"] * 2**(item["try"]-1)
    else:
        status, available = "dead", at
    db.execute("UPDATE items SET state=?,available=? WHERE delivery=?",(status,available,item["delivery"]))
    db.execute("UPDATE batch_items SET disposition=? WHERE batch=? AND delivery=?",
               (outcome,item["batch"],item["delivery"]))
    return {"event":item["event"],"delivery":item["delivery"],"state":status,"available":available}


def ack(db, batch, receipt, at, outcomes, manifest_digest=None):
    identity(batch)
    identity(receipt)
    integer(at,"at")
    if manifest_digest is not None:
        identity(manifest_digest)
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
    manifest = row(db,"SELECT * FROM batch_manifests WHERE batch=?",batch)
    if manifest and manifest["needs_digest"]:
        if not manifest["decodable"]:
            # The referenced manifest outlived its dictionary: the sender still
            # owes a decodable manifest before anything about it can settle.
            return result("ack_manifest_waiting",batch=batch)
        if manifest_digest is None:
            return result("ack_manifest_digest_required",batch=batch)
        if manifest_digest != manifest["digest"]:
            return result("ack_manifest_digest_mismatch",batch=batch)
    members = remaining(db,batch)
    if not declared.keys() <= members.keys():
        return result("ack_membership_conflict",batch=batch)
    if work["ack"] == "atomic" and (members.keys() != declared.keys() or len(set(declared.values())) != 1):
        return result("atomic_ack_required",batch=batch,required=len(members))
    settled = [settle_item(db,members[key],at,declared[key],basis) for key in sorted(declared)]
    if members.keys() == declared.keys():
        db.execute("UPDATE batches SET state='settled' WHERE batch=?",(batch,))
    db.execute("INSERT INTO acknowledgements VALUES(?,?,?,'ack')",(receipt,batch,at))
    return result("ack_applied",batch=batch,items=settled,remaining=len(members)-len(declared))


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
