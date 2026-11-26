"""Historical authorization and two-operator delivery redrive with basis revalidation."""
from . import contracts, delivery
from .domain import Invalid, identity, integer, result, row

SCHEMA = """
CREATE TABLE IF NOT EXISTS backfills(
    job TEXT PRIMARY KEY, subscription TEXT NOT NULL, version INTEGER NOT NULL,
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, opened INTEGER NOT NULL,
    from_at INTEGER NOT NULL, until_at INTEGER NOT NULL, operator TEXT NOT NULL,
    state TEXT NOT NULL, completed INTEGER
);
CREATE TABLE IF NOT EXISTS backfill_members(
    job TEXT NOT NULL REFERENCES backfills(job), event TEXT NOT NULL REFERENCES events(event),
    decision TEXT NOT NULL, PRIMARY KEY(job,event)
);
CREATE TABLE IF NOT EXISTS redrives(
    case_id TEXT PRIMARY KEY, delivery TEXT NOT NULL REFERENCES items(delivery),
    old_run INTEGER NOT NULL, old_state TEXT NOT NULL, new_version INTEGER NOT NULL,
    new_generation INTEGER NOT NULL, requested INTEGER NOT NULL, expires INTEGER NOT NULL,
    operator TEXT NOT NULL, reason TEXT NOT NULL, state TEXT NOT NULL, approver TEXT
);
"""


def backfill_open(db, job, subscription, at, from_at, until_at, operator):
    identity(job)
    identity(subscription)
    identity(operator)
    integer(at,"at")
    integer(from_at,"from_at",0,at)
    integer(until_at,"until_at",from_at+1,at)
    if row(db,"SELECT 1 FROM backfills WHERE job=?",job):
        raise Invalid("backfill ID already exists")
    basis = contracts.live_basis(db,subscription,at)
    if not basis or not contracts.advance(db,basis["endpoint"],at):
        return result("backfill_basis_unavailable",job=job)
    # Input already captured by this command is the only eligible evidence.
    events = db.execute("""SELECT * FROM events WHERE occurred>=? AND occurred<? AND captured<=?
                          AND topic=? ORDER BY occurred,event LIMIT 10001""",
                        (from_at,until_at,at,basis["topic"])).fetchall()
    if len(events) > 10_000:
        return result("backfill_window_too_large",job=job)
    db.execute("INSERT INTO backfills VALUES(?,?,?,?,?,?,?,?,?,'staged',NULL)",
               (job,subscription,basis["version"],basis["endpoint"],basis["generation"],at,
                from_at,until_at,operator))
    members = [(job,event["event"],"candidate" if contracts.matches(basis,event) else "filtered")
               for event in events]
    db.executemany("INSERT INTO backfill_members VALUES(?,?,?)",members)
    return result("backfill_staged",job=job,candidates=sum(m[2]=="candidate" for m in members),
                  filtered=sum(m[2]=="filtered" for m in members))


def backfill_run(db, job, at):
    identity(job)
    integer(at,"at")
    work = row(db,"SELECT * FROM backfills WHERE job=?",job)
    if not work or work["state"] != "staged" or at < work["opened"]:
        return result("backfill_fenced",job=job)
    if not contracts.advance(db,work["endpoint"],at):
        return result("backfill_stale",job=job)
    basis = contracts.live_basis(db,work["subscription"],at)
    if not basis or basis["version"] != work["version"]:
        db.execute("UPDATE backfills SET state='invalidated',completed=? WHERE job=?",(at,job))
        return result("backfill_invalidated",job=job)
    events = db.execute("""SELECT e.* FROM backfill_members m JOIN events e USING(event)
                           WHERE m.job=? AND m.decision='candidate' ORDER BY e.event""",(job,)).fetchall()
    created, existing = [], []
    for event in events:
        key,new = delivery.create_item(db,basis,event,at)
        (created if new else existing).append(key)
        db.execute("UPDATE backfill_members SET decision=? WHERE job=? AND event=?",
                   ("created" if new else "existing",job,event["event"]))
    db.execute("UPDATE backfills SET state='completed',completed=? WHERE job=?",(at,job))
    return result("backfill_applied",job=job,created=created,existing=existing)


def redrive_open(db, case_id, subscription, event, at, expires, operator, reason):
    identity(case_id)
    identity(subscription)
    identity(event)
    identity(operator)
    identity(reason)
    integer(at,"at")
    integer(expires,"expires",at+1)
    if row(db,"SELECT 1 FROM redrives WHERE case_id=?",case_id):
        raise Invalid("redrive case already exists")
    key = delivery.delivery_key(subscription,event)
    item = row(db,"SELECT * FROM items WHERE delivery=?",key)
    if not item or item["state"] not in ("revoked","dead") or not contracts.advance(db,item["endpoint"],at):
        return result("redrive_ineligible",case_id=case_id)
    basis = contracts.live_basis(db,subscription,at)
    evidence = row(db,"SELECT * FROM events WHERE event=?",event)
    if not basis or not contracts.matches(basis,evidence):
        return result("redrive_contract_mismatch",case_id=case_id)
    db.execute("INSERT INTO redrives VALUES(?,?,?,?,?,?,?,?,?,?,'requested',NULL)",
               (case_id,key,item["run"],item["state"],basis["version"],basis["generation"],
                at,expires,operator,reason))
    return result("redrive_requested",case_id=case_id,delivery=key,version=basis["version"])


def redrive_approve(db, case_id, at, approver):
    identity(case_id)
    identity(approver)
    integer(at,"at")
    work = row(db,"SELECT * FROM redrives WHERE case_id=?",case_id)
    if not work or work["state"] != "requested" or at < work["requested"]:
        return result("redrive_fenced",case_id=case_id)
    if approver == work["operator"]:
        return result("independent_operator_required",case_id=case_id)
    item = row(db,"SELECT * FROM items WHERE delivery=?",work["delivery"])
    if not contracts.advance(db,item["endpoint"],at):
        return result("redrive_fenced",case_id=case_id)
    if at >= work["expires"]:
        db.execute("UPDATE redrives SET state='expired' WHERE case_id=?",(case_id,))
        return result("redrive_expired",case_id=case_id)
    basis = contracts.live_basis(db,item["subscription"],at)
    if not basis or basis["version"] != work["new_version"] or (
        item["run"],item["state"]
    ) != (work["old_run"],work["old_state"]):
        db.execute("UPDATE redrives SET state='invalidated' WHERE case_id=?",(case_id,))
        return result("redrive_basis_drift",case_id=case_id)
    db.execute("""UPDATE items SET version=?,generation=?,state='ready',available=?,attempts=0,run=run+1
                  WHERE delivery=?""",(work["new_version"],work["new_generation"],at,work["delivery"]))
    db.execute("UPDATE redrives SET state='approved',approver=? WHERE case_id=?",(approver,case_id))
    return result("redrive_approved",case_id=case_id,delivery=work["delivery"],run=item["run"]+1)
