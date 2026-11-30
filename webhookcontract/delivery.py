"""Event obligations, stable delivery identities, and deterministic batch packing."""
import hashlib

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
"""


def network_used(db, endpoint, generation):
    """Physical network attempts still holding the receiver's in-transit credit."""
    return db.execute("""SELECT COUNT(*) FROM batch_items bi JOIN batches b USING(batch)
        WHERE b.endpoint=? AND b.generation=?
        AND NOT EXISTS(SELECT 1 FROM attempt_credentials c
                       WHERE c.batch=bi.batch AND c.delivery=bi.delivery
                       AND c.try=bi.try AND c.kind IN ('release','persist'))""",
                      (endpoint, generation)).fetchone()[0]


def durable_used(db, endpoint, generation):
    """Durable processing-queue slots: persistently received attempts whose application
    processing has not ended. Capacity is bound to the concrete attempt. A timeout only
    schedules a logical retry and does NOT prove the receiver finished processing, so the
    old attempt keeps its slot; the slot ends on an application-accepted disposition or on
    an explicit receiver release."""
    return db.execute("""SELECT COUNT(*) FROM attempt_credentials c
        JOIN batches b USING(batch)
        JOIN batch_items bi ON bi.batch=c.batch AND bi.delivery=c.delivery AND bi.try=c.try
        WHERE b.endpoint=? AND b.generation=? AND c.kind='persist'
        AND COALESCE(bi.disposition,'') <> 'accepted'
        AND NOT EXISTS(SELECT 1 FROM attempt_credentials r
                       WHERE r.batch=c.batch AND r.delivery=c.delivery
                       AND r.try=c.try AND r.kind='release')""",
                      (endpoint, generation)).fetchone()[0]


def capacity(db, basis):
    """None for legacy endpoints; otherwise the remaining physical network credit."""
    if basis["attempt_credit"] is None:
        return None
    return basis["attempt_credit"] - network_used(db, basis["endpoint"], basis["generation"])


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
    # Every prepared send consumes one receiver-declared physical attempt credit. Logical
    # delivery de-duplication cannot merge two attempts, and timeouts never release credit.
    room = capacity(db,basis)
    if room is not None:
        if room <= 0:
            return result("batch_credit_exhausted",batch=batch,
                          attempt_credit=basis["attempt_credit"],
                          network_used=network_used(db,endpoint,basis["generation"]),
                          durable_used=(durable_used(db,endpoint,basis["generation"])
                                        if basis["durable_quota"] else 0))
        selected = selected[:room]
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
    outcome = result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                     ack=basis["ack"],expires=expires,members=members)
    if basis["attempt_credit"] is not None:
        used = network_used(db,endpoint,basis["generation"])
        outcome.update(attempt_credit=basis["attempt_credit"],
                       network_used=used,
                       network_available=basis["attempt_credit"]-used,
                       durable_used=(durable_used(db,endpoint,basis["generation"])
                                     if basis["durable_quota"] else 0))
    return outcome
