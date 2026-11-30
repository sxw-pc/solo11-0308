"""Event obligations, stable delivery identities, and deterministic batch packing.

A delivery obligation may carry an optional service-level commitment: a business
``deadline`` (exclusive) and the receiver's acknowledged ``processing`` upper
bound, both fixed when the obligation is first accepted.  A deadline-aware batch
is planned from those bounds instead of merely filling the oldest candidates.

The completion bound follows the receiving contract:

* an ``atomic`` receiver confirms the whole batch together, so the batch finishes
  when its slowest constrained member finishes and that shared bound applies to
  every member;
* a ``per_item`` receiver finishes each member independently, so each member is
  bounded by its own processing time.

Planning may only use obligations that are not yet part of a sent batch.  A batch
that is already open keeps its frozen membership and attempt generation.  If
combining a member would push an already protected member past its deadline, the
member is deferred instead of silently weakening the commitment.  A member whose
lateness the business explicitly authorised (``allow_late``) may be included when
the current submission is the last one available in the window, and is then
reported as an explicit late commitment rather than a guarantee.

Batches made only of obligations without deadlines keep the original ordering and
receipts.
"""
import hashlib

from . import contracts
from .domain import Invalid, boolean, identity, integer, result, row
from .store import encode

# Synthetic send cost.  The workbench never performs network I/O; this scenario
# fixes it at zero, so a completion bound equals the processing bound.
SEND_OVERHEAD = 0

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(
    event TEXT PRIMARY KEY, topic TEXT NOT NULL, kind TEXT NOT NULL,
    occurred INTEGER NOT NULL, captured INTEGER NOT NULL, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS items(
    delivery TEXT PRIMARY KEY, subscription TEXT NOT NULL,
    version INTEGER NOT NULL, event TEXT NOT NULL REFERENCES events(event),
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, state TEXT NOT NULL,
    available INTEGER NOT NULL, attempts INTEGER NOT NULL, run INTEGER NOT NULL,
    deadline INTEGER, processing INTEGER, allow_late INTEGER NOT NULL DEFAULT 0,
    delivered_at INTEGER, breached_at INTEGER,
    FOREIGN KEY(subscription,version) REFERENCES subscriptions(subscription,version),
    UNIQUE(subscription,event)
);
CREATE INDEX IF NOT EXISTS item_ready ON items(subscription,version,state,available,delivery);
CREATE TABLE IF NOT EXISTS batches(
    batch TEXT PRIMARY KEY, subscription TEXT NOT NULL, version INTEGER NOT NULL,
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, ack TEXT NOT NULL,
    sent INTEGER NOT NULL, expires INTEGER NOT NULL, state TEXT NOT NULL,
    complete_by INTEGER, deadline INTEGER
);
CREATE TABLE IF NOT EXISTS batch_items(
    batch TEXT NOT NULL REFERENCES batches(batch), delivery TEXT NOT NULL REFERENCES items(delivery),
    try INTEGER NOT NULL, run INTEGER NOT NULL, disposition TEXT,
    PRIMARY KEY(batch,delivery)
);
"""


def publish(db, event, topic, kind, occurred, captured, payload):
    identity(event)
    identity(topic)
    identity(kind)
    identity(payload)
    integer(occurred,"occurred")
    integer(captured,"captured",occurred)
    if row(db,"SELECT 1 FROM events WHERE event=?",event):
        raise Invalid("event identity already recorded")
    db.execute("INSERT INTO events VALUES(?,?,?,?,?,?)",(event,topic,kind,occurred,captured,payload))
    return result("event_recorded",event=event)


def delivery_key(subscription, event):
    return hashlib.sha256(encode([subscription,event]).encode("utf-8")).hexdigest()[:32]


def create_item(db, basis, event, at, deadline=None, processing=None, allow_late=False):
    key = delivery_key(basis["subscription"],event["event"])
    inserted = db.execute("""INSERT INTO items(delivery,subscription,version,event,endpoint,generation,
                                state,available,attempts,run,deadline,processing,allow_late,
                                delivered_at,breached_at)
                             VALUES(?,?,?,?,?,?,'ready',?,0,1,?,?,?,NULL,NULL)
                             ON CONFLICT(subscription,event) DO NOTHING""",
                          (key,basis["subscription"],basis["version"],event["event"],basis["endpoint"],
                           basis["generation"],at,deadline,processing,1 if allow_late else 0)).rowcount
    return key, bool(inserted)


def enqueue(db, subscription, event, at, deadline=None, processing=None, allow_late=False):
    identity(subscription)
    identity(event)
    integer(at,"at")
    boolean(allow_late,"allow_late")
    if (deadline is None) != (processing is None):
        raise Invalid("deadline and processing must be supplied together")
    if deadline is not None:
        integer(deadline,"deadline",at + 1)
        integer(processing,"processing",1)
    elif allow_late:
        raise Invalid("allow_late requires a deadline commitment")
    evidence = row(db,"SELECT * FROM events WHERE event=?",event)
    basis = contracts.live_basis(db,subscription,at)
    if evidence is None or evidence["captured"] > at or not basis:
        return result("live_basis_unavailable",event=event)
    if not contracts.advance(db,basis["endpoint"],at):
        return result("delivery_stale",event=event)
    if evidence["occurred"] < basis["effective"] or not contracts.matches(basis,evidence):
        return result("outside_live_contract",event=event,version=basis["version"])
    key,new = create_item(db,basis,evidence,at,deadline,processing,allow_late)
    if not new:
        pinned = row(db,"SELECT * FROM items WHERE delivery=?",key)
        pinned_version = pinned["version"]
        deadline,processing = pinned["deadline"],pinned["processing"]
        allow_late = bool(pinned["allow_late"])
    else:
        pinned_version = basis["version"]
    return result("delivery_ready" if new else "delivery_exists",delivery=key,version=pinned_version,
                  deadline=deadline,processing=processing,allow_late=allow_late)


def _completion(item, selection, basis, at):
    """Completion bound of one member under the receiver's acknowledgement contract."""
    if item["deadline"] is None:
        return None
    if basis["ack"] == "atomic":
        constrained = [member for member in selection if member["deadline"] is not None]
        return at + SEND_OVERHEAD + max(member["processing"] for member in constrained)
    return at + SEND_OVERHEAD + item["processing"]


def _on_time(item, selection, basis, at):
    completion = _completion(item, selection, basis, at)
    return completion is None or completion < item["deadline"]


def _plan_key(item):
    """Urgent committed obligations first, then the legacy ordering.

    Within each group the original ``available, occurred, event, delivery`` order
    is preserved, so a batch with no commitments is selected exactly as before.
    """
    return (item["deadline"] is None, item["deadline"] if item["deadline"] is not None else 0,
            item["available"], item["occurred"], item["event"], item["delivery"])


def _deferred(item, reason):
    return {"delivery":item["delivery"],"event":item["event"],"deadline":item["deadline"],
            "processing":item["processing"],"reason":reason}


def _select(candidates, basis, capacity, at, submissions):
    """Greedy, order-preserving selection that never silently breaks a deadline."""
    selected, deferred = [], []
    for item in candidates:
        if item["deadline"] is None:
            if len(selected) >= capacity:
                continue
            if basis["ack"] == "atomic" and any(
                    member["deadline"] is not None for member in selected):
                # An atomic receiver finishes the batch when its slowest member
                # finishes.  A member without a declared processing bound would make
                # the shared completion bound unprovable, so it is not mixed into a
                # batch that carries a commitment.
                deferred.append(_deferred(item,"unbounded_coupling"))
                continue
            selected.append(item)
            continue
        if len(selected) >= capacity:
            deferred.append(_deferred(item,"capacity"))
            continue
        trial = selected + [item]
        breaches = [member for member in trial
                    if member["deadline"] is not None and not _on_time(member,trial,basis,at)]
        if not breaches:
            selected = trial
            continue
        permitted = all(member["allow_late"] for member in breaches)
        candidate_unreachable = not _on_time(item,trial,basis,at)
        if permitted and submissions is not None and (submissions == 1 or candidate_unreachable):
            # The business already authorised this lateness, and this is the last
            # submission left in the window (or the member can never be on time).
            # The selection is still reported with explicit late members so that no
            # impossible member is presented as a deadline guarantee.
            selected = trial
            continue
        reason = "deadline_unreachable" if candidate_unreachable else "deadline_coupling"
        deferred.append(_deferred(item,reason))
    return selected, deferred


def batch(db, batch, subscription, version, at, limit, submissions=None):
    identity(batch)
    identity(subscription)
    integer(version,"version",1)
    integer(at,"at")
    integer(limit,"limit",1,128)
    if submissions is not None:
        integer(submissions,"submissions",1)
    if row(db,"SELECT 1 FROM batches WHERE batch=?",batch):
        raise Invalid("batch ID already used")
    pinned = row(db,"SELECT * FROM subscriptions WHERE subscription=? AND version=?",subscription,version)
    if pinned is None or pinned["effective"] > at:
        return result("batch_basis_unavailable",batch=batch)
    endpoint = pinned["endpoint"]
    basis = contracts.exact_endpoint(db,endpoint,pinned["generation"])
    if not contracts.active(basis,at):
        return result("batch_basis_revoked",batch=batch)
    if not contracts.advance(db,endpoint,at):
        return result("delivery_stale",batch=batch)
    capacity = min(limit,basis["batch_limit"])
    # Already sent batches are frozen: only ready/retry obligations are eligible.
    candidates = db.execute("""SELECT i.*,e.occurred AS occurred FROM items i JOIN events e ON e.event=i.event
        WHERE i.subscription=? AND i.version=? AND i.generation=? AND i.state IN ('ready','retry')
        AND i.available<=?""",(subscription,version,basis["generation"],at)).fetchall()
    if not candidates:
        return result("batch_empty",batch=batch,deferred=[])
    candidates = sorted(candidates,key=_plan_key)
    selected, deferred = _select(candidates,basis,capacity,at,submissions)
    if not selected:
        return result("batch_empty",batch=batch,deferred=deferred)
    constrained = [item for item in selected if item["deadline"] is not None]
    complete_by = deadline = None
    if constrained:
        deadline = min(item["deadline"] for item in constrained)
        if basis["ack"] == "atomic":
            # Whole-batch confirmation couples every member to the slowest one.
            complete_by = at + SEND_OVERHEAD + max(item["processing"] for item in constrained)
        # A per-item receiver confirms members separately, so the batch has no
        # shared completion bound; each member reports its own ``complete_by``.
    expires = at + basis["ack_ms"]
    db.execute("INSERT INTO batches(batch,subscription,version,endpoint,generation,ack,sent,expires,"
               "state,complete_by,deadline) VALUES(?,?,?,?,?,?,?,?,'open',?,?)",
               (batch,subscription,version,endpoint,basis["generation"],basis["ack"],at,expires,
                complete_by,deadline))
    members = []
    for item in selected:
        key = item["delivery"]
        attempt = item["attempts"] + 1
        db.execute("INSERT INTO batch_items(batch,delivery,try,run,disposition) VALUES(?,?,?,?,NULL)",
                   (batch,key,attempt,item["run"]))
        db.execute("UPDATE items SET state='in_flight',attempts=? WHERE delivery=?",(attempt,key))
        member = {"delivery":key,"event":item["event"],"attempt":attempt,"run":item["run"]}
        if item["deadline"] is not None:
            guaranteed = _on_time(item,selected,basis,at)
            member.update({"deadline":item["deadline"],"processing":item["processing"],
                           "complete_by":_completion(item,selected,basis,at),
                           "guaranteed":guaranteed,
                           "late_excused":bool(not guaranteed and item["allow_late"])})
        members.append(member)
    late = [member["delivery"] for member in members if member.get("late_excused")]
    return result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                  ack=basis["ack"],expires=expires,complete_by=complete_by,deadline=deadline,
                  guaranteed=all(member.get("guaranteed",True) for member in members),
                  late_excused=late,deferred=deferred,members=members)
