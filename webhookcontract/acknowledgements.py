"""Acknowledge frozen batch membership and record retry eligibility per item."""
import re

from . import contracts, delivery
from .domain import Invalid, identity, integer, object_list, pick, result, row

SCHEMA = """
CREATE TABLE IF NOT EXISTS acknowledgements(
    receipt TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(batch),
    at INTEGER NOT NULL, disposition TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS archive_receipts(
    receipt TEXT PRIMARY KEY, archive TEXT NOT NULL REFERENCES coded_archives(archive),
    at INTEGER NOT NULL, node TEXT NOT NULL, line INTEGER, shard_digest TEXT,
    disposition TEXT NOT NULL, bound INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS archive_placements(
    archive TEXT NOT NULL, node TEXT NOT NULL, line INTEGER NOT NULL,
    shard_digest TEXT NOT NULL, receipt TEXT NOT NULL, at INTEGER NOT NULL, valid INTEGER NOT NULL,
    PRIMARY KEY(archive,node,line)
);
CREATE INDEX IF NOT EXISTS placement_rank ON archive_placements(archive,valid);
"""

DIGEST_HEX = re.compile(r"[0-9a-f]{64}")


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


# --- Coded archive fragment acknowledgements: physical durability, not send acceptance ---

def _archive_receipt(db, receipt):
    if row(db, "SELECT 1 FROM archive_receipts WHERE receipt=?", receipt):
        raise Invalid("receipt ID already used")


def _bound_line(db, archive_row, node, line, shard_digest):
    """A receipt binds only when node, coded line, and real shard digest all match
    the frozen contract. Anything else is a transport-level acceptance at best."""
    if shard_digest is None or not DIGEST_HEX.fullmatch(shard_digest):
        return None
    bound = row(db, """SELECT * FROM archive_contract_lines
                       WHERE archive=? AND line=? AND node=? AND shard_digest=?""",
                archive_row["archive"], line, node, shard_digest)
    return bound


def archive_ack(db, archive, receipt, at, node, line, shard_digest, disposition):
    identity(archive)
    identity(receipt)
    identity(node)
    integer(at, "at")
    integer(line, "line", 0, 2)
    pick(disposition, "disposition", ("accepted", "rejected"))
    if shard_digest is not None and not isinstance(shard_digest, str):
        raise Invalid("shard_digest must be a hexadecimal digest string or null")
    _archive_receipt(db, receipt)
    archive_row = delivery._archive_row(db, archive)
    if archive_row is None:
        return result("archive_unknown", archive=archive)
    if archive_row["state"] not in ("open", "repairing"):
        return result("archive_sealed", archive=archive, state=archive_row["state"])
    if archive_row["infeasible"]:
        # The replica layout cannot promise durability at this capacity; receipts
        # are still recorded as transport acceptance, but never close the obligation.
        db.execute("INSERT INTO archive_receipts VALUES(?,?,?,?,?,?,?,0)",
                   (receipt, archive, at, node, line, shard_digest, disposition))
        return result("archive_layout_infeasible", archive=archive, state=archive_row["state"],
                      rank=0, durable=False)
    bound = _bound_line(db, archive_row, node, line, shard_digest)
    if disposition == "rejected" or bound is None:
        # HTTP-style acceptance of a send is recorded, but it carries no information
        # rank and cannot close any part of the durability obligation.
        db.execute("INSERT INTO archive_receipts VALUES(?,?,?,?,?,?,?,0)",
                   (receipt, archive, at, node, line, shard_digest, disposition))
        return result("archive_receipt_unbound", archive=archive, node=node, line=line,
                      state=archive_row["state"],
                      rank=len(delivery._valid_lines(db, archive)), durable=False)
    if archive_row["state"] == "repairing":
        if not row(db, "SELECT 1 FROM archive_repairs WHERE archive=? AND line=? AND state='open'",
                   archive, line):
            db.execute("INSERT INTO archive_receipts VALUES(?,?,?,?,?,?,?,1)",
                       (receipt, archive, at, node, line, shard_digest, disposition))
            return result("repair_fenced", archive=archive, line=line, state="repairing")
    # Repeated rows or several confirmations from the same node add no information
    # rank: the placement key is (archive, node, line), and rank counts distinct lines.
    db.execute("""INSERT INTO archive_placements VALUES(?,?,?,?,?,?,1)
                  ON CONFLICT(archive,node,line) DO UPDATE SET shard_digest=excluded.shard_digest,
                      receipt=excluded.receipt, at=excluded.at, valid=1""",
               (archive, node, line, shard_digest, receipt, at))
    db.execute("INSERT INTO archive_receipts VALUES(?,?,?,?,?,?,?,1)",
               (receipt, archive, at, node, line, shard_digest, disposition))
    refreshed = delivery._archive_row(db, archive)
    if delivery.evaluate_durability(db, refreshed):
        db.execute("UPDATE coded_archives SET state='sealed' WHERE archive=?", (archive,))
        db.execute("UPDATE archive_repairs SET state='closed' WHERE archive=? AND state='open'",
                   (archive,))
        return result("archive_durable", archive=archive, state="sealed", rank=3, durable=True,
                      source_digest=refreshed["source_digest"])
    return result("archive_rank_deficient", archive=archive, state=refreshed["state"],
                  rank=len(delivery._valid_lines(db, archive)), durable=False)


def archive_repair_ack(db, repair, receipt, at, node, shard_digest, disposition):
    identity(repair)
    identity(receipt)
    identity(node)
    integer(at, "at")
    pick(disposition, "disposition", ("accepted", "rejected"))
    if shard_digest is not None and not isinstance(shard_digest, str):
        raise Invalid("shard_digest must be a hexadecimal digest string or null")
    _archive_receipt(db, receipt)
    work = row(db, "SELECT * FROM archive_repairs WHERE repair=?", repair)
    if work is None:
        return result("repair_unknown", repair=repair)
    if work["state"] != "open":
        return result("repair_closed", repair=repair, state=work["state"])
    archive_row = delivery._archive_row(db, work["archive"])
    if archive_row["state"] != "repairing":
        return result("repair_fenced", repair=repair, state=archive_row["state"])
    line = work["line"]
    bound = _bound_line(db, archive_row, node, line, shard_digest)
    if disposition == "rejected" or bound is None:
        db.execute("INSERT INTO archive_receipts VALUES(?,?,?,?,?,?,?,0)",
                   (receipt, work["archive"], at, node, line, shard_digest, disposition))
        return result("archive_receipt_unbound", archive=work["archive"], node=node, line=line,
                      state="repairing",
                      rank=len(delivery._valid_lines(db, work["archive"])), durable=False)
    db.execute("""INSERT INTO archive_placements VALUES(?,?,?,?,?,?,1)
                  ON CONFLICT(archive,node,line) DO UPDATE SET shard_digest=excluded.shard_digest,
                      receipt=excluded.receipt, at=excluded.at, valid=1""",
               (work["archive"], node, line, shard_digest, receipt, at))
    db.execute("INSERT INTO archive_receipts VALUES(?,?,?,?,?,?,?,1)",
               (receipt, work["archive"], at, node, line, shard_digest, disposition))
    refreshed = delivery._archive_row(db, work["archive"])
    if delivery.evaluate_durability(db, refreshed):
        db.execute("UPDATE coded_archives SET state='sealed' WHERE archive=?", (work["archive"],))
        db.execute("UPDATE archive_repairs SET state='closed' WHERE repair=?", (repair,))
        return result("archive_durable", repair=repair, archive=work["archive"],
                      state="sealed", rank=3, durable=True,
                      source_digest=refreshed["source_digest"])
    return result("archive_rank_deficient", repair=repair, archive=work["archive"],
                  state="repairing", rank=len(delivery._valid_lines(db, work["archive"])),
                  durable=False)
