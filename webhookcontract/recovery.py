"""Historical authorization, window completeness proofs, and two-operator redrive.

Two different meanings of "done" live here and must never be conflated:

* A backfill only fixes the members already captured at open time (the capture cut) and
  is complete once those known members have been dispatched. It proves nothing about
  whether the producer will still send older events.
* A historical window is closed only when every bound shard has complete production
  evidence: one continuous producer chain per shard, no source-sequence holes, overlaps
  counted once, and a tail producer seal whose occurred-time bound reaches the window
  edge. The largest locally captured sequence, or the absence of a pending item, is not
  evidence of closure. Closure credentials are immutable; later contradictory evidence
  records an integrity breach instead of rewriting the old credential.
"""
import hashlib
import json

from . import contracts, delivery
from .domain import Invalid, identity, integer, result, row
from .store import encode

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
CREATE TABLE IF NOT EXISTS historical_windows(
    window TEXT PRIMARY KEY, topic TEXT NOT NULL,
    from_at INTEGER NOT NULL, until_at INTEGER NOT NULL,
    shards TEXT NOT NULL, opened INTEGER NOT NULL, operator TEXT NOT NULL,
    state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS closure_credentials(
    credential TEXT PRIMARY KEY, window TEXT NOT NULL, topic TEXT NOT NULL,
    from_at INTEGER NOT NULL, until_at INTEGER NOT NULL,
    basis TEXT NOT NULL, sealed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS integrity_breaches(
    breach INTEGER PRIMARY KEY AUTOINCREMENT,
    window TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL, at INTEGER NOT NULL,
    resolved_at INTEGER, resolver TEXT,
    UNIQUE(window,kind,detail)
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
    # Capture cut: input already captured by this command is the only eligible evidence.
    # Events arriving later are never pulled into this job; they stay a live obligation.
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
                  filtered=sum(m[2]=="filtered" for m in members),
                  capture_cut=at,
                  completion_meaning="members_captured_by_open_dispatched_only")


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
    # The job is complete for its fixed capture-cut membership only. Historical closure is
    # a separate, shard-bound proof and must never be implied by this receipt.
    return result("backfill_applied",job=job,created=created,existing=existing,
                  completion="captured_members_dispatched",capture_cut=work["opened"],
                  known_members=len(events),dispatched=len(events),
                  historical_closure="not_claimed_by_backfill")


# ---------------------------------------------------------------- historical windows

def note_breach_row(db, window, kind, detail):
    """Persist one breach against a window and mark the window breached. Idempotent.

    A re-occurrence after resolution reopens the window; breach history is never deleted.
    """
    encoded = encode(detail)
    db.execute("""INSERT OR IGNORE INTO integrity_breaches(window,kind,detail,at)
                  VALUES(?,?,?,?)""",(window,kind,encoded,detail.get("at", 0)))
    db.execute("UPDATE integrity_breaches SET resolved_at=NULL, resolver=NULL "
               "WHERE window=? AND kind=? AND detail=?",(window,kind,encoded))
    db.execute("UPDATE historical_windows SET state='breached' WHERE window=?",(window,))
    return window


def closed_windows(db, topic, occurred):
    # Windows already in breach stay in scope: every later contradiction is recorded too.
    return db.execute(
        """SELECT * FROM historical_windows WHERE topic=? AND state IN ('closed','breached')
           AND from_at<=? AND ?<until_at""",(topic,occurred,occurred)).fetchall()


def note_breaches(db, topic, occurred, kind, detail):
    """Attach a breach to every closed/breached window whose occurred span contains it."""
    return [note_breach_row(db,window["window"],kind,detail)
            for window in closed_windows(db,topic,occurred)]


def note_shard_breaches(db, topic, shard, kind, detail):
    """Attach a breach to closed/breached windows for a shard-level proof (seal/handoff).

    A proof about a bound shard breaches every closed window on that topic; a proof about
    a shard the window never bound is itself an uncovered-shard breach of the closure.
    """
    windows = db.execute(
        "SELECT * FROM historical_windows WHERE topic=? AND state IN ('closed','breached')",
        (topic,)).fetchall()
    marked = []
    for window in windows:
        bound = shard in json.loads(window["shards"])
        label = kind if bound else "uncovered_shard_after_closure"
        marked.append(note_breach_row(db,window["window"],label,detail))
    return marked


def shard_evidence(db, topic, shard):
    produced = db.execute("""SELECT * FROM produced_events WHERE topic=? AND shard=?
                             ORDER BY producer,seq""",(topic,shard)).fetchall()
    handoffs = db.execute("""SELECT * FROM producer_handoffs WHERE topic=? AND shard=?
                             ORDER BY at,old_producer""",(topic,shard)).fetchall()
    seal_rows = db.execute("""SELECT * FROM producer_seals WHERE topic=? AND shard=?
                              ORDER BY seal_id""",(topic,shard)).fetchall()
    seals = {}
    for seal in seal_rows:
        seals[seal["producer"]] = seal  # latest seal per producer wins
    per_producer = {}
    for record in produced:
        per_producer.setdefault(record["producer"],[]).append(record["seq"])
    return per_producer, handoffs, seals


def evaluate_shard(db, topic, shard, until_at):
    per_producer, handoffs, seals = shard_evidence(db,topic,shard)
    report = {"shard": shard, "reasons": [], "producers": sorted(per_producer),
              "handoffs": [], "seals": [], "union_seqs": [], "overlaps": 0,
              "gaps": [], "tail_producer": None, "tail_occurred_bound": None}
    producers = set(per_producer) | {h["old_producer"] for h in handoffs} | \
                {h["new_producer"] for h in handoffs}
    if not producers:
        report["reasons"].append("shard_without_production_evidence")
        return report
    incoming, outgoing = {}, {}
    for handoff in handoffs:
        old, new = handoff["old_producer"], handoff["new_producer"]
        if old in outgoing or new in incoming:
            report["reasons"].append("handoff_topology_conflict")
        incoming[new] = handoff
        outgoing[old] = handoff
    roots = sorted(p for p in producers if p not in incoming)
    if len(roots) != 1:
        report["reasons"].append("handoff_topology_conflict")
        chain = sorted(producers)
    else:
        chain, current, seen = [], roots[0], set()
        while True:
            if current in seen:
                report["reasons"].append("handoff_topology_conflict")
                break
            seen.add(current)
            chain.append(current)
            handoff = outgoing.get(current)
            if handoff is None:
                break
            current = handoff["new_producer"]
        if seen != producers:
            report["reasons"].append("handoff_chain_broken")
    for handoff in handoffs:
        old_max = max(per_producer.get(handoff["old_producer"],[]), default=None)
        new_min = min(per_producer.get(handoff["new_producer"],[]), default=None)
        continuous = (old_max is not None and new_min is not None
                      and old_max == handoff["boundary_seq"]
                      and new_min == handoff["boundary_seq"] + 1)
        report["handoffs"].append({"old_producer": handoff["old_producer"],
                                   "new_producer": handoff["new_producer"],
                                   "boundary_seq": handoff["boundary_seq"],
                                   "old_coverage_max": old_max,
                                   "new_coverage_min": new_min,
                                   "continuous": continuous})
        if not continuous:
            report["reasons"].append("handoff_boundary_not_continuous")
    for producer in sorted(per_producer):
        seal = seals.get(producer)
        if seal is None:
            report["reasons"].append("producer_unsealed")
            continue
        report["seals"].append({"producer": producer,
                                "sealed_seq": seal["sealed_seq"],
                                "occurred_bound": seal["occurred_bound"]})
        if max(per_producer[producer]) > seal["sealed_seq"]:
            report["reasons"].append("production_beyond_sealed_seq")
    counts = {}
    for seqs in per_producer.values():
        for seq in seqs:
            counts[seq] = counts.get(seq,0) + 1
    union = sorted(counts)
    report["union_seqs"] = union
    report["overlaps"] = sum(1 for count in counts.values() if count > 1)
    if union:
        report["gaps"] = [i for i in range(union[0],union[-1]+1) if i not in counts]
        if report["gaps"]:
            report["reasons"].append("source_seq_gap")
    tail = chain[-1] if chain else None
    report["tail_producer"] = tail
    tail_seal = seals.get(tail) if tail else None
    if tail_seal is not None:
        report["tail_occurred_bound"] = tail_seal["occurred_bound"]
        if tail_seal["occurred_bound"] < until_at:
            report["reasons"].append("seal_occurred_bound_short")
    return report


def evaluate_window(db, window_row):
    topic, until_at = window_row["topic"], window_row["until_at"]
    shards = json.loads(window_row["shards"])
    shard_reports = [evaluate_shard(db,topic,shard,until_at) for shard in shards]
    reasons = []
    for report in shard_reports:
        reasons.extend(f"{report['shard']}:{reason}" for reason in report["reasons"])
    # Only production inside the occurred span can extend or break the window promise;
    # events outside the half-open span are a separate real-time stream.
    known = {r["shard"] for r in db.execute("""
        SELECT DISTINCT p.shard FROM produced_events p JOIN events e USING(event)
        WHERE p.topic=? AND e.occurred>=? AND e.occurred<?""",
        (topic, window_row["from_at"], window_row["until_at"]))}
    extra = sorted(known - set(shards))
    for name in extra:
        reasons.append(f"{name}:shard_covered_but_not_bound_to_window")
    breach_rows = db.execute(
        "SELECT kind,detail,at,resolved_at,resolver FROM integrity_breaches "
        "WHERE window=? ORDER BY breach",(window_row["window"],)).fetchall()
    breaches = [dict(r) for r in breach_rows]
    open_breaches = [b for b in breaches if b["resolved_at"] is None]
    return shard_reports, reasons, breaches, open_breaches


def topic_subscriptions(db, topic):
    return [r["subscription"] for r in db.execute(
        "SELECT DISTINCT subscription FROM subscriptions WHERE topic=? ORDER BY subscription",(topic,))]


def backfill_drainage(db, window_row):
    names = topic_subscriptions(db,window_row["topic"])
    if not names:
        return []
    placeholders = ",".join("?" for _ in names)
    jobs = db.execute(f"""SELECT * FROM backfills WHERE subscription IN ({placeholders})
                          AND from_at<=? AND until_at>=? ORDER BY job""",
                      (*names,window_row["from_at"],window_row["until_at"])).fetchall()
    drainage = []
    for work in jobs:
        members = db.execute(
            "SELECT COUNT(*) AS n FROM backfill_members WHERE job=? AND decision='candidate'",
            (work["job"],)).fetchone()["n"]
        drainage.append({"job": work["job"], "state": work["state"],
                         "capture_cut": work["opened"], "known_members": members,
                         "drained": work["state"] == "completed"})
    return drainage


def historical_open(db, window, topic, at, from_at, until_at, shards, operator):
    identity(window); identity(topic); identity(operator)
    integer(at,"at")
    # The span is in event-occurred time; its upper edge may lie beyond this command's
    # clock. Only the opening moment itself must not be issued from the past.
    integer(from_at,"from_at",0,at)
    integer(until_at,"until_at",from_at+1)
    if not isinstance(shards,list) or not 1 <= len(shards) <= 128:
        raise Invalid("shards must be a list of 1–128 identifiers")
    shards = [identity(s) for s in shards]
    if len(set(shards)) != len(shards):
        raise Invalid("duplicate shard in window binding")
    if row(db,"SELECT 1 FROM historical_windows WHERE window=?",window):
        raise Invalid("window ID already exists")
    db.execute("""INSERT INTO historical_windows
                  (window,topic,from_at,until_at,shards,opened,operator,state)
                  VALUES(?,?,?,?,?,?,?,'open')""",
               (window,topic,from_at,until_at,encode(sorted(shards)),at,operator))
    # The closure promise is bound to this exact shard set; later extra shards cannot be
    # hidden by taking a water-level maximum.
    return result("historical_window_opened",window=window,topic=topic,
                  from_at=from_at,until_at=until_at,shards=sorted(shards),
                  closure_promise="bound_to_shard_set_and_sealed_source_seqs")


def post_closure_uncovered_shards(db, work, open_kinds):
    """Shards with in-window production evidence that a closed window never bound.

    Production outside the occurred-time span is a normal live stream and never counts.
    """
    if work["state"] not in ("closed", "breached"):
        return []
    bound = set(json.loads(work["shards"]))
    known = {r["shard"] for r in db.execute("""
        SELECT DISTINCT p.shard FROM produced_events p JOIN events e USING(event)
        WHERE p.topic=? AND e.occurred>=? AND e.occurred<?""",
        (work["topic"], work["from_at"], work["until_at"]))}
    return sorted(s for s in known - bound
                  if not any(b["kind"] == "uncovered_shard_after_closure"
                             and json.loads(b["detail"]).get("shard") == s for b in open_kinds))


def record_uncovered_breaches(db, work, open_breaches):
    return [note_breach_row(db, work["window"], "uncovered_shard_after_closure",
                            {"shard": shard, "bound_shards": json.loads(work["shards"])})
            for shard in post_closure_uncovered_shards(db, work, open_breaches)]


def current_basis_id(work, shard_reports):
    """Content hash of the exact coverage a credential would have to certify today."""
    return hashlib.sha256(
        encode(closure_basis(work, shard_reports)).encode("utf-8")).hexdigest()[:32]


def window_check(db, window):
    identity(window)
    work = row(db,"SELECT * FROM historical_windows WHERE window=?",window)
    if work is None:
        return result("window_unknown",window=window)
    shard_reports, reasons, breaches, open_breaches = evaluate_window(db,work)
    if record_uncovered_breaches(db, work, open_breaches):
        shard_reports, reasons, breaches, open_breaches = evaluate_window(db,work)
    drainage = backfill_drainage(db,work)
    known_drained = bool(drainage) and all(item["drained"] for item in drainage)
    # A credential certifies one exact content basis. After a breach changes the evidence,
    # the old row stays on record but no longer certifies the current basis, so the window
    # is open until a fresh credential over the complete new coverage is minted.
    basis_id = current_basis_id(work, shard_reports)
    current = row(db,"SELECT credential,sealed_at FROM closure_credentials WHERE credential=?",
                  basis_id)
    historical = db.execute(
        "SELECT credential FROM closure_credentials WHERE window=? ORDER BY sealed_at",
        (window,)).fetchall()
    if open_breaches:
        state = "breached"
    elif not reasons and current is not None:
        state = "closed"
    else:
        state = "open"
        if known_drained and current is None:
            # The honest distinction: dispatching every known member still leaves the
            # historical window open until producer seals prove nothing older can arrive.
            reasons.append("known_members_drained_but_historical_window_not_closed")
    return result("window_check",window=window,topic=work["topic"],state=state,
                  from_at=work["from_at"],until_at=work["until_at"],
                  shards=shard_reports,reasons=reasons,breaches=breaches,
                  open_breaches=[b["kind"] for b in open_breaches],
                  backfills=drainage,known_members_drained=known_drained,
                  credential=current["credential"] if current else None,
                  historical_credentials=[r["credential"] for r in historical])


def resolve_breach(db, window, kind, at, resolver):
    """Acknowledge a recorded breach after supplementary delivery and corrected proofs.

    The breach row stays as evidence; only its resolution marker is set. A fresh closure
    credential still requires complete production coverage and is minted separately.
    """
    identity(window); identity(kind); identity(resolver)
    integer(at,"at")
    work = row(db,"SELECT * FROM historical_windows WHERE window=?",window)
    if work is None:
        return result("window_unknown",window=window)
    targets = db.execute(
        "SELECT breach FROM integrity_breaches WHERE window=? AND kind=? AND resolved_at IS NULL",
        (window,kind)).fetchall()
    if not targets:
        return result("breach_resolution_unknown",window=window,kind=kind)
    db.execute("""UPDATE integrity_breaches SET resolved_at=?, resolver=?
                  WHERE window=? AND kind=? AND resolved_at IS NULL""",
               (at,resolver,window,kind))
    remaining = db.execute(
        "SELECT COUNT(*) AS n FROM integrity_breaches WHERE window=? AND resolved_at IS NULL",
        (window,)).fetchone()["n"]
    if remaining == 0:
        db.execute("UPDATE historical_windows SET state='open' WHERE window=?",(window,))
    return result("breach_resolved",window=window,kind=kind,
                  resolved=len(targets),open_breaches=remaining)


def closure_basis(work, shard_reports):
    return {"window": work["window"], "topic": work["topic"],
            "from_at": work["from_at"], "until_at": work["until_at"],
            "shards": [{"shard": report["shard"],
                        "chain": report["producers"],
                        "union_seqs": report["union_seqs"],
                        "overlaps": report["overlaps"],
                        "handoffs": report["handoffs"],
                        "seals": report["seals"],
                        "tail_producer": report["tail_producer"],
                        "tail_occurred_bound": report["tail_occurred_bound"]}
                       for report in shard_reports]}


def window_close(db, window, at):
    identity(window)
    integer(at,"at")
    work = row(db,"SELECT * FROM historical_windows WHERE window=?",window)
    if work is None:
        return result("window_unknown",window=window)
    shard_reports, reasons, breaches, open_breaches = evaluate_window(db,work)
    if open_breaches:
        return result("window_integrity_breached",window=window,
                      breaches=[b["kind"] for b in open_breaches])
    if reasons:
        # No local maximum and no "nothing pending" observation can close the window.
        return result("window_not_closed",window=window,reasons=reasons)
    basis = closure_basis(work,shard_reports)
    credential_id = current_basis_id(work,shard_reports)
    existing = row(db,"SELECT credential FROM closure_credentials WHERE credential=?",credential_id)
    if existing is None:
        db.execute("""INSERT INTO closure_credentials(credential,window,topic,from_at,until_at,
                                                      basis,sealed_at) VALUES(?,?,?,?,?,?,?)""",
                   (credential_id,work["window"],work["topic"],work["from_at"],
                    work["until_at"],encode(basis),at))
    # Old credentials stay in place forever; a re-closure after recovery mints a new one
    # only when the complete production coverage is present again.
    db.execute("UPDATE historical_windows SET state='closed' WHERE window=?",(window,))
    return result("window_closed",window=window,credential=credential_id,
                  shards=[{"shard": r["shard"], "union_seqs": r["union_seqs"],
                           "overlaps": r["overlaps"],
                           "tail_occurred_bound": r["tail_occurred_bound"]}
                          for r in shard_reports])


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
