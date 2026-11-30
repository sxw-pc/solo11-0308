"""Acknowledge frozen batch membership and record retry eligibility per item."""
from . import contracts, delivery
from .domain import Invalid, identity, integer, object_list, pick, result, row

SCHEMA = """
CREATE TABLE IF NOT EXISTS acknowledgements(
    receipt TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(batch),
    at INTEGER NOT NULL, disposition TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS attempt_credentials(
    receipt TEXT PRIMARY KEY, endpoint TEXT NOT NULL, generation INTEGER NOT NULL,
    batch TEXT NOT NULL REFERENCES batches(batch), delivery TEXT NOT NULL,
    try INTEGER NOT NULL, kind TEXT NOT NULL, at INTEGER NOT NULL,
    UNIQUE(batch,delivery,try,kind)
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


def _credential(db, receipt, endpoint, generation, batch, delivery_id, attempt, kind, at):
    identity(receipt)
    contracts.endpoint_label(endpoint)
    integer(generation,"generation",1)
    identity(batch)
    identity(delivery_id)
    integer(attempt,"attempt",1)
    integer(at,"at")
    pick(kind,"kind",("release","persist"))
    if row(db,"SELECT 1 FROM attempt_credentials WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    work = row(db,"SELECT * FROM batches WHERE batch=?",batch)
    # Credentials are bound to endpoint generation, batch and the concrete attempt. A batch
    # from another generation, an unsent member or a pre-sent timestamp proves nothing.
    if not work or work["endpoint"] != endpoint or work["generation"] != generation or at < work["sent"]:
        return result("credential_fenced",receipt=receipt,batch=batch)
    member = db.execute("SELECT * FROM batch_items WHERE batch=? AND delivery=? AND try=?",
                        (batch, delivery_id, attempt)).fetchone()
    if member is None:
        return result("credential_fenced",receipt=receipt,batch=batch)
    basis = contracts.exact_endpoint(db,endpoint,generation)
    if basis is None or basis["attempt_credit"] is None:
        return result("credit_contract_absent",receipt=receipt,batch=batch)
    prior = db.execute("SELECT kind FROM attempt_credentials WHERE batch=? AND delivery=? AND try=? "
                       "AND kind=?", (batch, delivery_id, attempt, kind)).fetchone()
    if prior is not None:
        # Replaying the same durable evidence must never mint capacity a second time. A
        # persist followed by a release is valid: they govern distinct capacity pools.
        return result("credential_replayed",receipt=receipt,batch=batch,delivery=delivery_id)
    if kind == "persist" and not basis["durable_quota"]:
        return result("durable_contract_absent",receipt=receipt,batch=batch)
    if kind == "persist" and delivery.durable_used(db,endpoint,generation) >= basis["durable_quota"]:
        return result("durable_quota_exhausted",receipt=receipt,batch=batch,delivery=delivery_id)
    if not contracts.advance(db,endpoint,at):
        return result("credential_fenced",receipt=receipt,batch=batch)
    db.execute("INSERT INTO attempt_credentials VALUES(?,?,?,?,?,?,?,?)",
               (receipt,endpoint,generation,batch,delivery_id,attempt,kind,at))
    network_used = delivery.network_used(db,endpoint,generation)
    durable_used = delivery.durable_used(db,endpoint,generation) if basis["durable_quota"] else 0
    return result("credential_recorded",receipt=receipt,batch=batch,delivery=delivery_id,
                  attempt=attempt,kind=kind,attempt_credit=basis["attempt_credit"],
                  durable_quota=basis["durable_quota"],network_used=network_used,
                  durable_used=durable_used,
                  network_available=basis["attempt_credit"]-network_used)


def release(db, receipt, endpoint, generation, batch, delivery, attempt, at):
    return _credential(db,receipt,endpoint,generation,batch,delivery,attempt,"release",at)


def persist(db, receipt, endpoint, generation, batch, delivery, attempt, at):
    return _credential(db,receipt,endpoint,generation,batch,delivery,attempt,"persist",at)
