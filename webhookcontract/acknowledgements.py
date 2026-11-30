"""Acknowledge frozen batch membership, publish group legs, and answer group reads.

A batch receipt settles the members a single endpoint already holds; group receipts are a
different matter. A prepare proves only that one receiver durably holds its leg at a pinned
generation and has not shown it to business readers. Only the group commit may publish, each
leg's final publish receipt proves business visibility, and a late receipt after the decision
completes that same decision instead of reopening it.
"""
from . import contracts, delivery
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


def group_publish(db, grp, leg, receipt, at):
    """Record one receiver's final proof that its leg became visible to business readers."""
    identity(grp)
    identity(receipt)
    integer(leg,"leg",1,2)
    integer(at,"at")
    work = row(db,"SELECT * FROM event_groups WHERE grp=?",grp)
    if work is None:
        return result("group_unknown",group=grp)
    pinned = row(db,"SELECT * FROM group_legs WHERE grp=? AND leg=?",grp,leg)
    if pinned is None:
        return result("group_leg_unknown",group=grp,leg=leg)
    if work["state"] == "aborted":
        # Content released by an abort never becomes visible; its prepare ACK is stale.
        return result("group_aborted",group=grp,leg=leg,abort_receipt=work["abort_receipt"])
    if work["state"] != "committed":
        return result("group_decision_missing",group=grp,leg=leg)
    if pinned["published"] is not None:
        return result("group_leg_reaffirmed",group=grp,leg=leg,published=pinned["published"])
    if not contracts.advance(db,pinned["endpoint"],at):
        return result("group_publish_fenced",group=grp,leg=leg)
    if delivery.receipt_used(db,receipt) or row(db,"SELECT 1 FROM acknowledgements WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    # The decision is final, so a recovered receiver may still complete its leg even when its
    # generation was revoked after the decision: only fulfilment, never the outcome, changes.
    db.execute("UPDATE group_legs SET published=?,publish_receipt=? WHERE grp=? AND leg=?",
               (at,receipt,grp,leg))
    db.execute("""UPDATE items SET state='delivered',available=? WHERE state IN (?, 'revoked')
                  AND delivery IN (SELECT delivery FROM group_members WHERE grp=? AND leg=?)""",
               (at,delivery._HELD_ITEM_STATE,grp,leg))
    legs = [row(db,"SELECT published FROM group_legs WHERE grp=? AND leg=?",grp,n)["published"]
            for n in (1,2)]
    return result("group_leg_published",group=grp,leg=leg,at=at,
                  complete=all(value is not None for value in legs))


def _published(db, grp, leg):
    return row(db,"SELECT published FROM group_legs WHERE grp=? AND leg=?",grp,leg)["published"] is not None


def group_read(db, grp, reader, at, digest=None, leg=None):
    """Two read contracts over one decided group; neither exposes a mixed version.

    ``coordinated_read`` is a group-wide barrier: no reader crosses the group version until
    both legs carry a final publish proof. ``split_read`` lets a reader take one published
    leg, but only when it presents the group decision, and names the leg it is still awaiting.
    A reader that needs both legs is always held to a published pair.
    """
    identity(grp)
    identity(reader)
    integer(at,"at")
    work = row(db,"SELECT * FROM event_groups WHERE grp=?",grp)
    if work is None:
        return result("read_unknown_group",group=grp)
    if work["state"] != "committed":
        return result("read_undecided",group=grp,state=work["state"])
    published = {n:_published(db,grp,n) for n in (1,2)}
    if work["mode"] == "coordinated_read":
        if not all(published.values()):
            return result("read_barrier",group=grp,
                          missing=sorted(n for n,ready in published.items() if not ready))
        return _read_result(db,grp,work,reader,at,legs=(1,2),awaiting=())
    # split_read: every request must carry and prove the joint decision.
    if digest is None:
        return result("read_decision_required",group=grp,decision=work["commit_digest"])
    identity(digest)
    if digest != work["commit_digest"]:
        return result("read_decision_mismatch",group=grp)
    if leg is not None:
        integer(leg,"leg",1,2)
        needed = (leg,)
    else:
        needed = (1,2)
    missing = sorted(n for n in needed if not published[n])
    if missing:
        # A reader that needs both never sees one leg from this decision without the other.
        return result("read_barrier",group=grp,missing=missing)
    awaiting = tuple(sorted(n for n in (1,2) if not published[n]))
    return _read_result(db,grp,work,reader,at,legs=needed,awaiting=awaiting)


def _read_result(db, grp, work, reader, at, legs, awaiting):
    """Every served row carries the group decision so no reader can mistake it for a local version."""
    members = db.execute(f"""SELECT m.leg,m.event,m.delivery,i.state FROM group_members m
        JOIN items i USING(delivery) WHERE m.grp=? AND m.leg IN ({','.join('?'*len(legs))})
        ORDER BY m.leg,m.event""",(grp,*legs)).fetchall()
    return result("read_served",group=grp,reader=reader,at=at,decision=work["commit_digest"],
                  legs=list(legs),awaiting=list(awaiting),
                  members=[{"leg":m["leg"],"event":m["event"],"delivery":m["delivery"],
                            "state":m["state"]} for m in members])
