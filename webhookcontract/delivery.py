"""Event obligations, stable delivery identities, and deterministic batch packing.

Causal links bind an event to its object and predecessor. A linked event is
released into a batch only when the receiver holds a certified continuous
prefix for the object's current stream generation (recorded in recovery.py);
events without links are never gated, so unordered subscriptions are unchanged.
"""
import hashlib

from . import contracts
from .domain import Invalid, identity, integer, result, row
from .store import encode

CAUSAL_OBJECTS = 2  # at most two objects per workbench
CAUSAL_DEPTH = 8    # at most eight linked events per object

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(
    event TEXT PRIMARY KEY, topic TEXT NOT NULL, kind TEXT NOT NULL,
    occurred INTEGER NOT NULL, captured INTEGER NOT NULL, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS causal_links(
    event TEXT PRIMARY KEY REFERENCES events(event),
    object TEXT NOT NULL, predecessor TEXT, depth INTEGER NOT NULL,
    bound INTEGER NOT NULL, credential TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS causal_object ON causal_links(object,depth);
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
    stream INTEGER, prefix INTEGER,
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


def causal_bind(db, event, object, predecessor, at, credential):
    """Bind one event to its object and causal predecessor under a synthetic credential."""
    identity(event)
    identity(object)
    identity(credential)
    integer(at,"at")
    if predecessor is not None:
        identity(predecessor)
    if row(db,"SELECT 1 FROM events WHERE event=?",event) is None:
        return result("causal_event_unknown",event=event)
    if row(db,"SELECT 1 FROM causal_links WHERE event=?",event):
        raise Invalid("event already bound")
    if row(db,"SELECT 1 FROM stop_writes WHERE object=?",object):
        return result("writes_stopped",object=object)
    if predecessor is None:
        if row(db,"SELECT 1 FROM causal_links WHERE object=? AND predecessor IS NULL",object):
            return result("causal_head_exists",object=object)
        depth = 1
    else:
        parent = row(db,"SELECT * FROM causal_links WHERE event=?",predecessor)
        if parent is None:
            return result("causal_predecessor_unknown",predecessor=predecessor)
        if parent["object"] != object:
            return result("causal_object_mismatch",predecessor=predecessor)
        depth = parent["depth"] + 1
        if depth > CAUSAL_DEPTH:
            return result("causal_depth_limit",object=object)
    objects = {r["object"] for r in db.execute("SELECT DISTINCT object FROM causal_links")}
    if object not in objects and len(objects) >= CAUSAL_OBJECTS:
        return result("causal_object_limit",object=object)
    db.execute("INSERT INTO causal_links VALUES(?,?,?,?,?,?)",(event,object,predecessor,depth,at,credential))
    return result("causal_bound",event=event,object=object,depth=depth)


def causal_link(db, event):
    return row(db,"SELECT * FROM causal_links WHERE event=?",event)


def frontier_of(db, subscription, object):
    """Current stream generation and certified prefix depth; (1, 0) before any recovery."""
    found = row(db,"""SELECT stream,depth FROM frontiers WHERE subscription=? AND object=?
                      ORDER BY stream DESC LIMIT 1""",subscription,object)
    return (found["stream"],found["depth"]) if found else (1,0)


def causal_release(db, subscription, link):
    """Stream generation and certified prefix an event may be batched under, else None.

    Only the next uncertified link of the chain is released; an event promised
    to an open history branch is held for that branch.
    """
    stream,depth = frontier_of(db,subscription,link["object"])
    if depth != link["depth"] - 1:
        return None
    held = row(db,"""SELECT 1 FROM branch_members m JOIN branches b USING(branch)
                      WHERE b.subscription=? AND b.object=? AND m.event=? AND m.role='gap'
                      AND b.state='open'""",subscription,link["object"],link["event"])
    if held:
        return None
    return stream,depth


def delivery_key(subscription, event):
    return hashlib.sha256(encode([subscription,event]).encode("utf-8")).hexdigest()[:32]


def create_item(db, basis, event, at):
    key = delivery_key(basis["subscription"],event["event"])
    if row(db,"SELECT 1 FROM items WHERE delivery=?",key):
        return key,"existing"
    link = causal_link(db,event["event"])
    if link is not None:
        _,depth = frontier_of(db,basis["subscription"],link["object"])
        if depth >= link["depth"]:
            return key,"covered"  # certified or absorbed already; no new obligation
    inserted = db.execute("""INSERT INTO items VALUES(?,?,?,?,?,?,'ready',?,0,1)
                             ON CONFLICT(subscription,event) DO NOTHING""",
                          (key,basis["subscription"],basis["version"],event["event"],basis["endpoint"],
                           basis["generation"],at)).rowcount
    return key,("created" if inserted else "existing")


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
    key,outcome = create_item(db,basis,evidence,at)
    if outcome == "created":
        return result("delivery_ready",delivery=key,version=basis["version"])
    if outcome == "covered":
        return result("delivery_covered",delivery=key,version=basis["version"])
    pinned_version = row(db,"SELECT version FROM items WHERE delivery=?",key)["version"]
    return result("delivery_exists",delivery=key,version=pinned_version)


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
        AND i.available<=? ORDER BY i.available,e.occurred,e.event,i.delivery""",
        (subscription,version,basis["generation"],at)).fetchall()
    cap = min(limit,basis["batch_limit"])
    packed = []
    for item in selected:
        link = causal_link(db,item["event"])
        stream = prefix = None
        if link is not None:
            release = causal_release(db,subscription,link)
            if release is None:
                continue  # blocked: the certified prefix has not reached this event
            stream,prefix = release
        packed.append((item,stream,prefix))
        if len(packed) == cap:
            break
    if not packed:
        return result("batch_empty",batch=batch)
    expires = at + basis["ack_ms"]
    db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,'open')",
               (batch,subscription,version,endpoint,basis["generation"],basis["ack"],at,expires))
    members = []
    for item,stream,prefix in packed:
        key = item["delivery"]
        attempt = item["attempts"] + 1
        db.execute("INSERT INTO batch_items VALUES(?,?,?,?,NULL,?,?)",(batch,key,attempt,item["run"],stream,prefix))
        db.execute("UPDATE items SET state='in_flight',attempts=? WHERE delivery=?",(attempt,key))
        member = {"delivery":key,"event":item["event"],"attempt":attempt,"run":item["run"]}
        if stream is not None:
            member["stream"] = stream
            member["prefix"] = prefix
        members.append(member)
    return result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                  ack=basis["ack"],expires=expires,members=members)
