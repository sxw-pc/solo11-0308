"""Acknowledge frozen batch membership and record retry eligibility per item.

An acknowledgement that arrives after a member's business deadline still proves
the member was delivered.  The delivery fact and its late confirmation are kept
in separate columns: ``delivered_at`` records the actual receipt and
``breached_at`` records that the business deadline was missed.  A late success is
never rewritten as an undelivered obligation: it is not retried, because retrying
would manufacture a second business effect.  Only members that were not actually
accepted remain eligible for rescheduling.
"""
from . import contracts
from .domain import Invalid, identity, integer, object_list, pick, result, row

SCHEMA = """
CREATE TABLE IF NOT EXISTS acknowledgements(
    receipt TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(batch),
    at INTEGER NOT NULL, disposition TEXT NOT NULL, late INTEGER NOT NULL DEFAULT 0,
    complete_by INTEGER
);
"""


def remaining(db, batch):
    return {r["delivery"]: r for r in db.execute("""SELECT b.*,i.event,i.state,i.attempts,i.run AS current_run,
            i.deadline,i.processing,i.delivered_at,i.breached_at
        FROM batch_items b JOIN items i USING(delivery) WHERE b.batch=? AND b.disposition IS NULL
        ORDER BY b.delivery""",(batch,))}


def settle_item(db, item, at, outcome, basis):
    if item["state"] != "in_flight" or item["current_run"] != item["run"] or item["attempts"] != item["try"]:
        raise RuntimeError("receipt lost its in-flight fence")
    late = item["deadline"] is not None and at >= item["deadline"]
    if outcome == "accepted":
        status, available = "delivered", at
        db.execute("UPDATE items SET state=?,available=?,delivered_at=?,breached_at=? WHERE delivery=?",
                   (status,available,at,at if late else None,item["delivery"]))
    elif outcome == "retry" and item["try"] < basis["retry_limit"]:
        status = "retry"
        available = at + basis["retry_ms"] * 2**(item["try"]-1)
        db.execute("UPDATE items SET state=?,available=? WHERE delivery=?",(status,available,item["delivery"]))
    else:
        status, available = "dead", at
        db.execute("UPDATE items SET state=?,available=? WHERE delivery=?",(status,available,item["delivery"]))
    db.execute("UPDATE batch_items SET disposition=? WHERE batch=? AND delivery=?",
               (outcome,item["batch"],item["delivery"]))
    settled = {"event":item["event"],"delivery":item["delivery"],"state":status,"available":available}
    if outcome == "accepted" and item["deadline"] is not None:
        settled["deadline"] = item["deadline"]
        settled["delivered_at"] = at
        settled["breach"] = late
    return settled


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
    members = remaining(db,batch)
    if not declared.keys() <= members.keys():
        return result("ack_membership_conflict",batch=batch)
    if work["ack"] == "atomic" and (members.keys() != declared.keys() or len(set(declared.values())) != 1):
        return result("atomic_ack_required",batch=batch,required=len(members))
    settled = [settle_item(db,members[key],at,declared[key],basis) for key in sorted(declared)]
    if members.keys() == declared.keys():
        db.execute("UPDATE batches SET state='settled' WHERE batch=?",(batch,))
    late = any(entry.get("breach") for entry in settled)
    db.execute("INSERT INTO acknowledgements(receipt,batch,at,disposition,late,complete_by) "
               "VALUES(?,?,?,'ack',?,?)",(receipt,batch,at,1 if late else 0,work["complete_by"]))
    return result("ack_applied",batch=batch,items=settled,remaining=len(members)-len(declared),
                  late=late)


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
