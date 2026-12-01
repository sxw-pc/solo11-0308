"""Historical authorization and two-operator delivery redrive with basis revalidation.

This module also records the certified causal prefixes a receiver has confirmed
for each (subscription, object, stream generation): independent history
branches acknowledged by the receiver, stop-write proofs, and snapshot installs
that open a new stream generation. delivery.py gates batching on these facts.
"""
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
CREATE TABLE IF NOT EXISTS frontiers(
    subscription TEXT NOT NULL, object TEXT NOT NULL, stream INTEGER NOT NULL,
    depth INTEGER NOT NULL, event TEXT NOT NULL, mechanism TEXT NOT NULL,
    evidence TEXT NOT NULL, certified INTEGER NOT NULL,
    PRIMARY KEY(subscription,object,stream)
);
CREATE TABLE IF NOT EXISTS branches(
    branch TEXT PRIMARY KEY, subscription TEXT NOT NULL, object TEXT NOT NULL,
    stream INTEGER NOT NULL, endpoint TEXT NOT NULL, generation INTEGER NOT NULL,
    open_depth INTEGER NOT NULL, target TEXT NOT NULL, target_depth INTEGER NOT NULL,
    opened INTEGER NOT NULL, credential TEXT NOT NULL, state TEXT NOT NULL, certified INTEGER
);
CREATE TABLE IF NOT EXISTS branch_members(
    branch TEXT NOT NULL REFERENCES branches(branch), event TEXT NOT NULL,
    depth INTEGER NOT NULL, role TEXT NOT NULL, PRIMARY KEY(branch,event)
);
CREATE TABLE IF NOT EXISTS branch_receipts(
    receipt TEXT PRIMARY KEY, branch TEXT NOT NULL REFERENCES branches(branch),
    at INTEGER NOT NULL, credential TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stop_writes(
    subscription TEXT NOT NULL, object TEXT NOT NULL, stream INTEGER NOT NULL,
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, at INTEGER NOT NULL,
    credential TEXT NOT NULL, PRIMARY KEY(subscription,object,stream)
);
CREATE TABLE IF NOT EXISTS snapshots(
    snapshot TEXT PRIMARY KEY, subscription TEXT NOT NULL, object TEXT NOT NULL,
    stream INTEGER NOT NULL, through TEXT NOT NULL, depth INTEGER NOT NULL,
    at INTEGER NOT NULL, credential TEXT NOT NULL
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
    outcomes = {"created": [], "existing": [], "covered": []}
    for event in events:
        key,outcome = delivery.create_item(db,basis,event,at)
        outcomes[outcome].append(key)
        db.execute("UPDATE backfill_members SET decision=? WHERE job=? AND event=?",
                   (outcome,job,event["event"]))
    db.execute("UPDATE backfills SET state='completed',completed=? WHERE job=?",(at,job))
    return result("backfill_applied",job=job,created=outcomes["created"],
                  existing=outcomes["existing"],covered=outcomes["covered"])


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


def branch_open(db, branch, subscription, object, at, credential):
    """Stage an independent history branch from the certified frontier to the
    first already-delivered event of the object's current stream generation."""
    identity(branch)
    identity(subscription)
    identity(object)
    identity(credential)
    integer(at,"at")
    if row(db,"SELECT 1 FROM branches WHERE branch=?",branch):
        raise Invalid("branch ID already exists")
    basis = contracts.live_basis(db,subscription,at)
    if not basis or not contracts.advance(db,basis["endpoint"],at):
        return result("branch_basis_unavailable",branch=branch)
    if row(db,"SELECT 1 FROM causal_links WHERE object=? LIMIT 1",object) is None:
        return result("causal_object_unknown",branch=branch)
    stream,depth = delivery.frontier_of(db,subscription,object)
    if row(db,"SELECT 1 FROM stop_writes WHERE subscription=? AND object=? AND stream=?",
           subscription,object,stream):
        return result("branch_route_committed",branch=branch)
    if row(db,"SELECT 1 FROM branches WHERE subscription=? AND object=? AND stream=?",
           subscription,object,stream):
        return result("branch_exists",branch=branch)
    segment, join = [], None
    for link in db.execute("""SELECT event,depth FROM causal_links WHERE object=? AND depth>?
                              ORDER BY depth""",(object,depth)):
        segment.append(link)
        item = row(db,"SELECT state FROM items WHERE subscription=? AND event=?",
                   subscription,link["event"])
        if item and item["state"] == "delivered":
            join = link
            break
    if join is None:
        return result("branch_no_join",branch=branch)
    for link in segment[:-1]:
        item = row(db,"SELECT state FROM items WHERE subscription=? AND event=?",
                   subscription,link["event"])
        if item and item["state"] == "in_flight":
            return result("branch_conflict",branch=branch,event=link["event"])
    db.execute("""INSERT INTO branches(branch,subscription,object,stream,endpoint,generation,
                  open_depth,target,target_depth,opened,credential,state,certified)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,'open',NULL)""",
               (branch,subscription,object,stream,basis["endpoint"],basis["generation"],
                depth,join["event"],join["depth"],at,credential))
    db.executemany("INSERT INTO branch_members VALUES(?,?,?,?)",
                   [(branch,link["event"],link["depth"],
                     "join" if link["depth"] == join["depth"] else "gap") for link in segment])
    return result("branch_opened",branch=branch,stream=stream,target=join["event"],
                  target_depth=join["depth"],gap=[link["event"] for link in segment[:-1]])


def branch_confirm(db, branch, receipt, at, credential):
    """Record the receiver's acknowledgement of an open history branch. Only
    this confirmation certifies the prefix; staging the branch does not."""
    identity(branch)
    identity(receipt)
    identity(credential)
    integer(at,"at")
    if row(db,"SELECT 1 FROM branch_receipts WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    work = row(db,"SELECT * FROM branches WHERE branch=?",branch)
    if not work or work["state"] != "open" or at < work["opened"]:
        return result("branch_fenced",branch=branch)
    basis = contracts.exact_endpoint(db,work["endpoint"],work["generation"])
    if not contracts.active(basis,at) or not contracts.advance(db,work["endpoint"],at):
        return result("branch_fenced",branch=branch)
    if delivery.frontier_of(db,work["subscription"],work["object"]) != (work["stream"],work["open_depth"]):
        return result("branch_fenced",branch=branch)
    delivered = []
    for member in db.execute("""SELECT event FROM branch_members WHERE branch=? AND role='gap'
                                ORDER BY depth""",(branch,)):
        changed = db.execute("""UPDATE items SET state='delivered',available=?
                                WHERE subscription=? AND event=? AND state IN ('ready','retry')""",
                             (at,work["subscription"],member["event"])).rowcount
        if changed:
            delivered.append(member["event"])
    db.execute("INSERT OR REPLACE INTO frontiers VALUES(?,?,?,?,?,?,?,?)",
               (work["subscription"],work["object"],work["stream"],work["target_depth"],
                work["target"],"branch",receipt,at))
    db.execute("INSERT INTO branch_receipts VALUES(?,?,?,?)",(receipt,branch,at,credential))
    db.execute("UPDATE branches SET state='certified',certified=? WHERE branch=?",(at,branch))
    return result("branch_certified",branch=branch,stream=work["stream"],
                  depth=work["target_depth"],delivered=delivered)


def stop_write(db, subscription, object, at, credential):
    """Record a credentialed proof that the archive stopped writing an object."""
    identity(subscription)
    identity(object)
    identity(credential)
    integer(at,"at")
    basis = contracts.live_basis(db,subscription,at)
    if not basis or not contracts.advance(db,basis["endpoint"],at):
        return result("stop_write_basis_unavailable",object=object)
    if row(db,"SELECT 1 FROM causal_links WHERE object=? LIMIT 1",object) is None:
        return result("causal_object_unknown",object=object)
    stream,_ = delivery.frontier_of(db,subscription,object)
    if row(db,"SELECT 1 FROM branches WHERE subscription=? AND object=? AND stream=?",
           subscription,object,stream):
        return result("stop_write_route_committed",object=object)
    if row(db,"SELECT 1 FROM stop_writes WHERE subscription=? AND object=? AND stream=?",
           subscription,object,stream):
        return result("stop_write_exists",object=object)
    db.execute("INSERT INTO stop_writes VALUES(?,?,?,?,?,?,?)",
               (subscription,object,stream,basis["endpoint"],basis["generation"],at,credential))
    return result("writes_stopped",object=object,stream=stream)


def snapshot_install(db, snapshot, subscription, object, through, at, credential):
    """Install a complete snapshot covering the chain through an event, then
    open a new stream generation whose certified prefix starts at that event."""
    identity(snapshot)
    identity(subscription)
    identity(object)
    identity(through)
    identity(credential)
    integer(at,"at")
    if row(db,"SELECT 1 FROM snapshots WHERE snapshot=?",snapshot):
        raise Invalid("snapshot ID already used")
    stream,depth = delivery.frontier_of(db,subscription,object)
    stop = row(db,"SELECT * FROM stop_writes WHERE subscription=? AND object=? AND stream=?",
               subscription,object,stream)
    if not stop or at < stop["at"]:
        return result("stop_write_required",snapshot=snapshot)
    link = delivery.causal_link(db,through)
    if link is None or link["object"] != object:
        return result("snapshot_through_unknown",snapshot=snapshot)
    if link["depth"] < depth:
        return result("snapshot_stale",snapshot=snapshot)
    basis = contracts.exact_endpoint(db,stop["endpoint"],stop["generation"])
    if not contracts.active(basis,at) or not contracts.advance(db,stop["endpoint"],at):
        return result("snapshot_fenced",snapshot=snapshot)
    covered = db.execute("""SELECT event,depth FROM causal_links WHERE object=? AND depth<=?
                            ORDER BY depth""",(object,link["depth"])).fetchall()
    if len(covered) != link["depth"]:
        return result("snapshot_incomplete",snapshot=snapshot)
    states = {r["event"]: r["state"] for r in db.execute(
        "SELECT event,state FROM items WHERE subscription=?",(subscription,))}
    if any(states.get(c["event"]) == "in_flight" for c in covered):
        return result("snapshot_conflict",snapshot=snapshot)
    absorbed = []
    for c in covered:
        if states.get(c["event"]) in ("ready","retry"):
            db.execute("""UPDATE items SET state='absorbed',available=?
                          WHERE subscription=? AND event=?""",(at,subscription,c["event"]))
            absorbed.append(delivery.delivery_key(subscription,c["event"]))
    new_stream = stream + 1
    db.execute("INSERT INTO snapshots VALUES(?,?,?,?,?,?,?,?)",
               (snapshot,subscription,object,new_stream,through,link["depth"],at,credential))
    db.execute("INSERT INTO frontiers VALUES(?,?,?,?,?,?,?,?)",
               (subscription,object,new_stream,link["depth"],through,"snapshot",snapshot,at))
    return result("snapshot_installed",snapshot=snapshot,stream=new_stream,
                  depth=link["depth"],absorbed=absorbed)


def advance_frontier(db, item, receipt, at):
    """Advance the certified prefix when an accepted delivery is the next link
    of the object's current stream generation. Receipts from batches prepared
    under an older stream never advance a newer generation."""
    stream = item["stream"]
    if stream is None:
        return None
    link = delivery.causal_link(db,item["event"])
    if link is None:
        return None
    current,depth = delivery.frontier_of(db,item["subscription"],link["object"])
    if stream != current or link["depth"] != depth + 1:
        return None
    db.execute("INSERT OR REPLACE INTO frontiers VALUES(?,?,?,?,?,?,?,?)",
               (item["subscription"],link["object"],stream,link["depth"],item["event"],
                "live",receipt,at))
    return {"object":link["object"],"stream":stream,"depth":link["depth"],"event":item["event"]}
