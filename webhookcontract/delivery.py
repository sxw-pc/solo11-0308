"""Event obligations, stable delivery identities, and deterministic batch packing."""
import hashlib
import json

from . import contracts
from .domain import Invalid, identity, integer, result, row
from .store import encode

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
    FOREIGN KEY(subscription,version) REFERENCES subscriptions(subscription,version),
    UNIQUE(subscription,event)
);
CREATE INDEX IF NOT EXISTS item_ready ON items(subscription,version,state,available,delivery);
CREATE TABLE IF NOT EXISTS batches(
    batch TEXT PRIMARY KEY, subscription TEXT NOT NULL, version INTEGER NOT NULL,
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, ack TEXT NOT NULL,
    sent INTEGER NOT NULL, expires INTEGER NOT NULL, state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS batch_items(
    batch TEXT NOT NULL REFERENCES batches(batch), delivery TEXT NOT NULL REFERENCES items(delivery),
    try INTEGER NOT NULL, run INTEGER NOT NULL, disposition TEXT,
    PRIMARY KEY(batch,delivery)
);
CREATE TABLE IF NOT EXISTS produced_events(
    record INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL, shard TEXT NOT NULL, producer TEXT NOT NULL, seq INTEGER NOT NULL,
    event TEXT NOT NULL UNIQUE REFERENCES events(event),
    UNIQUE(topic,shard,producer,seq)
);
CREATE TABLE IF NOT EXISTS producer_seals(
    seal_id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL, shard TEXT NOT NULL, producer TEXT NOT NULL,
    sealed_seq INTEGER NOT NULL, occurred_bound INTEGER NOT NULL,
    at INTEGER NOT NULL, evidence TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS producer_handoffs(
    topic TEXT NOT NULL, shard TEXT NOT NULL,
    old_producer TEXT NOT NULL, new_producer TEXT NOT NULL,
    boundary_seq INTEGER NOT NULL, at INTEGER NOT NULL,
    PRIMARY KEY(topic,shard,old_producer,new_producer)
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


def create_item(db, basis, event, at):
    key = delivery_key(basis["subscription"],event["event"])
    inserted = db.execute("""INSERT INTO items VALUES(?,?,?,?,?,?,'ready',?,0,1)
                             ON CONFLICT(subscription,event) DO NOTHING""",
                          (key,basis["subscription"],basis["version"],event["event"],basis["endpoint"],
                           basis["generation"],at)).rowcount
    return key, bool(inserted)


def enqueue(db, subscription, event, at):
    identity(subscription)
    identity(event)
    integer(at,"at")
    evidence = row(db,"SELECT * FROM events WHERE event=?",event)
    basis = contracts.live_basis(db,subscription,at)
    if evidence is None or evidence["captured"] > at or not basis:
        return result("live_basis_unavailable",event=event)
    if not contracts.advance(db,basis["endpoint"],at):
        return result("delivery_stale",event=event)
    if evidence["occurred"] < basis["effective"] or not contracts.matches(basis,evidence):
        return result("outside_live_contract",event=event,version=basis["version"])
    key,new = create_item(db,basis,evidence,at)
    pinned_version = basis["version"] if new else row(db,"SELECT version FROM items WHERE delivery=?",key)[0]
    return result("delivery_ready" if new else "delivery_exists",delivery=key,version=pinned_version)


def batch(db, batch, subscription, version, at, limit):
    identity(batch)
    identity(subscription)
    integer(version,"version",1)
    integer(at,"at")
    integer(limit,"limit",1,128)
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
    selected = db.execute("""SELECT i.* FROM items i JOIN events e ON e.event=i.event
        WHERE i.subscription=? AND i.version=? AND i.generation=? AND i.state IN ('ready','retry')
        AND i.available<=? ORDER BY i.available,e.occurred,e.event,i.delivery LIMIT ?""",
        (subscription,version,basis["generation"],at,min(limit,basis["batch_limit"]))).fetchall()
    if not selected:
        return result("batch_empty",batch=batch)
    expires = at + basis["ack_ms"]
    db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,'open')",
               (batch,subscription,version,endpoint,basis["generation"],basis["ack"],at,expires))
    members = []
    for item in selected:
        key = item["delivery"]
        attempt = item["attempts"] + 1
        db.execute("INSERT INTO batch_items VALUES(?,?,?,?,NULL)",(batch,key,attempt,item["run"]))
        db.execute("UPDATE items SET state='in_flight',attempts=? WHERE delivery=?",(attempt,key))
        members.append({"delivery":key,"event":item["event"],"attempt":attempt,"run":item["run"]})
    return result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                  ack=basis["ack"],expires=expires,members=members)


def live_topic_bases(db, topic, at):
    """Current live subscription bases that accept a topic, each at its own pinned version."""
    names = [r["subscription"] for r in db.execute(
        "SELECT DISTINCT subscription FROM subscriptions ORDER BY subscription")]
    bases = []
    for name in names:
        basis = contracts.live_basis(db, name, at)
        if basis and basis["topic"] == topic:
            bases.append(basis)
    return bases


def produce(db, event, topic, kind, occurred, captured, payload, shard, producer, seq):
    """Capture an event together with its trusted synthetic production coordinates.

    The coordinates (shard, producer, source seq) are what historical completeness is
    judged against. Local capture time never excludes a late event: closure is decided on
    occurred time plus producer seals, not on how late the event reached this machine.
    """
    identity(event); identity(topic); identity(kind); identity(payload)
    identity(shard); identity(producer)
    integer(occurred, "occurred")
    integer(captured, "captured", occurred)
    integer(seq, "seq", 0)
    if row(db, "SELECT 1 FROM events WHERE event=?", event):
        raise Invalid("event identity already recorded")
    db.execute("INSERT INTO events VALUES(?,?,?,?,?,?)",
               (event, topic, kind, occurred, captured, payload))
    clash = row(db, """SELECT * FROM produced_events WHERE topic=? AND shard=?
                       AND producer=? AND seq=?""", topic, shard, producer, seq)
    if clash is not None:
        # Two different events claim one source position: a contradictory production proof.
        # The command stays in the journal as evidence; the coordinate is not overwritten.
        from . import recovery
        breaches = recovery.note_breaches(
            db, topic, occurred, "production_conflict_after_closure",
            {"shard": shard, "producer": producer, "seq": seq,
             "held_event": clash["event"], "conflict_event": event})
        return result("producer_seq_conflict", event=event, held_event=clash["event"],
                      shard=shard, producer=producer, seq=seq, breaches=breaches)
    db.execute("""INSERT INTO produced_events(topic,shard,producer,seq,event)
                  VALUES(?,?,?,?,?)""", (topic, shard, producer, seq, event))
    from . import recovery
    breaches = []
    for window in recovery.closed_windows(db, topic, occurred):
        if shard in json.loads(window["shards"]):
            kind_breach = "late_event_after_closure"
            detail = {"shard": shard, "producer": producer, "seq": seq, "event": event,
                      "occurred": occurred, "captured": captured}
        else:
            kind_breach = "uncovered_shard_after_closure"
            detail = {"shard": shard, "producer": producer, "seq": seq, "event": event,
                      "occurred": occurred, "window_shards": json.loads(window["shards"])}
        breaches.append(recovery.note_breach_row(db, window["window"], kind_breach, detail))
    # Real supplementary delivery: every currently live subscription for the topic still
    # owes this event. Delivery keys stay stable, so existing obligations are not duplicated.
    deliveries = []
    for basis in live_topic_bases(db, topic, captured):
        evidence = row(db, "SELECT * FROM events WHERE event=?", event)
        if contracts.matches(basis, evidence) and evidence["occurred"] >= basis["effective"]:
            key, new = create_item(db, basis, evidence, captured)
            deliveries.append({"subscription": basis["subscription"], "delivery": key, "new": new})
    return result("event_produced", event=event, shard=shard, producer=producer, seq=seq,
                  breaches=breaches, deliveries=deliveries)


def seal_source(db, topic, shard, producer, sealed_seq, occurred_bound, at, evidence):
    """Record a producer's seal: no source seq above sealed_seq and no later event with
    occurred time below occurred_bound will ever be emitted by this producer on this shard."""
    identity(topic); identity(shard); identity(producer); identity(evidence)
    integer(sealed_seq, "sealed_seq", 0)
    integer(occurred_bound, "occurred_bound")
    integer(at, "at")
    latest = row(db, """SELECT * FROM producer_seals WHERE topic=? AND shard=? AND producer=?
                        ORDER BY seal_id DESC LIMIT 1""", topic, shard, producer)
    if latest and (sealed_seq < latest["sealed_seq"] or occurred_bound < latest["occurred_bound"]):
        from . import recovery
        detail = {"shard": shard, "producer": producer,
                  "held": {"sealed_seq": latest["sealed_seq"],
                           "occurred_bound": latest["occurred_bound"]},
                  "claim": {"sealed_seq": sealed_seq, "occurred_bound": occurred_bound}}
        breaches = recovery.note_shard_breaches(
            db, topic, shard, "seal_conflict_after_closure", detail)
        return result("seal_regression", shard=shard, producer=producer, breaches=breaches)
    cursor = db.execute("""INSERT INTO producer_seals
                           (topic,shard,producer,sealed_seq,occurred_bound,at,evidence)
                           VALUES(?,?,?,?,?,?,?)""",
                        (topic, shard, producer, sealed_seq, occurred_bound, at, evidence))
    return result("source_sealed", seal_id=cursor.lastrowid, shard=shard, producer=producer,
                  sealed_seq=sealed_seq, occurred_bound=occurred_bound)


def handoff_source(db, topic, shard, old_producer, new_producer, boundary_seq, at):
    """Record a producer handoff on one shard. The chain continuity (old and new coverage
    meeting at boundary_seq, overlap counted once) is verified by the window engine."""
    identity(topic); identity(shard); identity(old_producer); identity(new_producer)
    if old_producer == new_producer:
        raise Invalid("handoff requires distinct producers")
    integer(boundary_seq, "boundary_seq", 0)
    integer(at, "at")
    prior = row(db, """SELECT * FROM producer_handoffs WHERE topic=? AND shard=?
                       AND old_producer=? AND new_producer=?""",
                topic, shard, old_producer, new_producer)
    if prior:
        if prior["boundary_seq"] == boundary_seq:
            return result("producer_handoff_exists", shard=shard,
                          old_producer=old_producer, new_producer=new_producer,
                          boundary_seq=boundary_seq)
        from . import recovery
        detail = {"shard": shard, "old_producer": old_producer,
                  "new_producer": new_producer,
                  "held_boundary": prior["boundary_seq"], "claim_boundary": boundary_seq}
        breaches = recovery.note_shard_breaches(
            db, topic, shard, "handoff_conflict_after_closure", detail)
        return result("producer_handoff_conflict", shard=shard, breaches=breaches)
    db.execute("""INSERT INTO producer_handoffs
                  (topic,shard,old_producer,new_producer,boundary_seq,at)
                  VALUES(?,?,?,?,?,?)""",
               (topic, shard, old_producer, new_producer, boundary_seq, at))
    return result("producer_handoff_recorded", shard=shard, old_producer=old_producer,
                  new_producer=new_producer, boundary_seq=boundary_seq)
