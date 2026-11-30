"""Event obligations, stable delivery identities, deterministic batch packing, and group decisions."""
import hashlib

from . import contracts
from .domain import Invalid, identity, integer, object_list, pick, result, row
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
CREATE TABLE IF NOT EXISTS event_groups(
    grp TEXT PRIMARY KEY,
    opened INTEGER NOT NULL,
    mode TEXT NOT NULL,
    state TEXT NOT NULL,
    committed INTEGER, committed_at INTEGER,
    aborted INTEGER, aborted_at INTEGER,
    commit_digest TEXT, commit_receipt TEXT, abort_receipt TEXT
);
CREATE TABLE IF NOT EXISTS group_legs(
    grp TEXT NOT NULL REFERENCES event_groups(grp),
    leg INTEGER NOT NULL,
    subscription TEXT NOT NULL,
    version INTEGER NOT NULL,
    endpoint TEXT NOT NULL,
    generation INTEGER NOT NULL,
    prepared INTEGER NOT NULL,
    prepare_digest TEXT NOT NULL,
    published INTEGER,
    publish_receipt TEXT,
    PRIMARY KEY(grp,leg),
    UNIQUE(grp,endpoint),
    UNIQUE(grp,subscription)
);
CREATE TABLE IF NOT EXISTS group_members(
    grp TEXT NOT NULL,
    leg INTEGER NOT NULL,
    subscription TEXT NOT NULL,
    event TEXT NOT NULL,
    delivery TEXT NOT NULL REFERENCES items(delivery),
    PRIMARY KEY(grp,leg,event),
    FOREIGN KEY(grp,leg) REFERENCES group_legs(grp,leg)
);
"""

# Items the group may still stage, and the fence that keeps them out of ordinary batches.
_STAGEABLE_ITEM_STATES = ("ready", "retry")
_HELD_ITEM_STATE = "grouped"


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


def _group(db, grp):
    return row(db,"SELECT * FROM event_groups WHERE grp=?",grp)


def receipt_used(db, receipt):
    """Group receipts share one namespace across decisions and final publication."""
    return bool(row(db,"""SELECT 1 FROM event_groups WHERE commit_receipt=? OR abort_receipt=?
                           UNION ALL SELECT 1 FROM group_legs WHERE publish_receipt=? LIMIT 1""",
                    receipt,receipt,receipt))


def group_legs(db, grp):
    return db.execute("SELECT * FROM group_legs WHERE grp=? ORDER BY leg",(grp,)).fetchall()


def leg_members(db, grp, leg):
    return db.execute("""SELECT m.event,m.delivery,i.state FROM group_members m
        JOIN items i USING(delivery) WHERE m.grp=? AND m.leg=? ORDER BY m.delivery""",(grp,leg)).fetchall()


def leg_digest(grp, leg, membership):
    """Fingerprint one prepared leg: its identity plus every pinned member delivery."""
    return hashlib.sha256(encode([grp,leg,sorted(membership)]).encode("utf-8")).hexdigest()[:32]


def prepare_digest(grp, legs):
    """The joint commit token binds every leg's generation and prepare summary."""
    summary = [[view["leg"],view["endpoint"],view["generation"],view["prepare_digest"]] for view in legs]
    return hashlib.sha256(encode([grp,summary]).encode("utf-8")).hexdigest()[:32]


def group_prepare(db, grp, at, mode, legs):
    """Durably prepare one leg per receiver; nothing becomes business-visible merely by preparing."""
    identity(grp)
    integer(at,"at")
    pick(mode,"mode",("coordinated_read","split_read"))
    legs = object_list(legs,"legs",2)
    if len(legs) != 2:
        raise Invalid("a group binds exactly two receivers")
    if _group(db,grp):
        raise Invalid("group ID already used")
    prepared = []
    seen_endpoints, seen_subscriptions = set(), set()
    for leg in legs:
        if set(leg) != {"subscription","version","events"}:
            raise Invalid("leg requires subscription, version and events")
        subscription = identity(leg["subscription"])
        version = integer(leg["version"],"version",1)
        if not isinstance(leg["events"],list) or not 1 <= len(leg["events"]) <= 128:
            raise Invalid("events must be a list of 1–128 identifiers")
        events = [identity(e) for e in leg["events"]]
        if len(set(events)) != len(events):
            raise Invalid("duplicate group member event")
        if subscription in seen_subscriptions:
            raise Invalid("a group binds two distinct receivers")
        seen_subscriptions.add(subscription)
        basis = row(db,"SELECT * FROM subscriptions WHERE subscription=? AND version=?",subscription,version)
        if basis is None or basis["effective"] > at:
            return result("group_basis_unavailable",group=grp,subscription=subscription)
        if basis["endpoint"] in seen_endpoints:
            return result("group_basis_unavailable",group=grp,subscription=subscription)
        seen_endpoints.add(basis["endpoint"])
        exact = contracts.exact_endpoint(db,basis["endpoint"],basis["generation"])
        if not contracts.active(exact,at) or not contracts.advance(db,basis["endpoint"],at):
            return result("group_basis_revoked",group=grp,subscription=subscription)
        found = db.execute(f"""SELECT * FROM items WHERE subscription=? AND version=? AND event IN
            ({','.join('?'*len(events))})""",(subscription,version,*events)).fetchall()
        by_event = {item["event"]: item for item in found}
        # The whole group must already be durably staged by the synthetic fixtures.
        if set(by_event) != set(events):
            return result("group_member_unavailable",group=grp,subscription=subscription)
        for item in by_event.values():
            if item["generation"] != exact["generation"] or item["state"] not in _STAGEABLE_ITEM_STATES:
                return result("group_member_unavailable",group=grp,subscription=subscription)
        prepared.append({"subscription":subscription,"version":version,"endpoint":basis["endpoint"],
                         "generation":exact["generation"],"members":by_event,"events":sorted(events)})
    # Only after every leg validates do we persist the prepare; digests are computed before writes.
    db.execute("""INSERT INTO event_groups VALUES(?,?,?,'prepared',
                  NULL,NULL,NULL,NULL,NULL,NULL,NULL)""",(grp,at,mode))
    legs_out = []
    for number, entry in enumerate(prepared, 1):
        membership = [entry["members"][event]["delivery"] for event in entry["events"]]
        digest = leg_digest(grp,number,membership)
        db.execute("INSERT INTO group_legs VALUES(?,?,?,?,?,?,?,?,NULL,NULL)",
                   (grp,number,entry["subscription"],entry["version"],entry["endpoint"],
                    entry["generation"],at,digest))
        db.executemany("INSERT INTO group_members VALUES(?,?,?,?,?)",
                       [(grp,number,entry["subscription"],event,entry["members"][event]["delivery"])
                        for event in entry["events"]])
        # Holding members out of ordinary batches is what makes prepare distinct from delivery.
        db.executemany("UPDATE items SET state=? WHERE delivery=?",
                       [(_HELD_ITEM_STATE,entry["members"][event]["delivery"]) for event in entry["events"]])
        legs_out.append({"leg":number,"subscription":entry["subscription"],"endpoint":entry["endpoint"],
                         "generation":entry["generation"],"prepare_digest":digest,
                         "members":[entry["members"][event]["delivery"] for event in entry["events"]]})
    digest = prepare_digest(grp,legs_out)
    return result("group_prepared",group=grp,mode=mode,digest=digest,legs=legs_out)


def group_commit(db, grp, digest, receipt, at):
    """Establish the one irrevocable commit point bound to both legs' digests and generations."""
    identity(grp)
    identity(digest)
    identity(receipt)
    integer(at,"at")
    work = _group(db,grp)
    if work is None:
        return result("group_unknown",group=grp)
    if work["state"] == "committed":
        # Late or duplicate commit: only the standing decision can be reaffirmed.
        return result("group_commit_reaffirmed",group=grp,state="committed",
                      commit_digest=work["commit_digest"],committed_at=work["committed_at"])
    if work["state"] == "aborted":
        return result("group_aborted",group=grp,state="aborted",abort_receipt=work["abort_receipt"])
    if receipt_used(db,receipt) or row(db,"SELECT 1 FROM acknowledgements WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    legs = group_legs(db,grp)
    # A prepare cannot be cashed in if any member left its held state before the decision.
    for leg in legs:
        for member in leg_members(db,grp,leg["leg"]):
            if member["state"] != _HELD_ITEM_STATE:
                return group_abort(db,grp,receipt,at)
    if not all(contracts.advance(db,leg["endpoint"],at) for leg in legs):
        return result("group_commit_fenced",group=grp)
    if not all(contracts.active(contracts.exact_endpoint(db,leg["endpoint"],leg["generation"]),at)
               for leg in legs):
        # Revocation took effect before any decision: the prepare is released, never committed.
        return group_abort(db,grp,receipt,at)
    seen = []
    for leg in legs:
        membership = [m["delivery"] for m in leg_members(db,grp,leg["leg"])]
        if leg_digest(grp,leg["leg"],membership) != leg["prepare_digest"]:
            return result("group_prepare_released",group=grp,leg=leg["leg"])
        seen.append({"leg":leg["leg"],"subscription":leg["subscription"],"endpoint":leg["endpoint"],
                     "generation":leg["generation"],"prepare_digest":leg["prepare_digest"]})
    expected = prepare_digest(grp,seen)
    if digest != expected:
        return result("group_prepare_unverified",group=grp,digest=expected)
    db.execute("""UPDATE event_groups SET state='committed',committed=1,committed_at=?,
                  commit_digest=?,commit_receipt=? WHERE grp=?""",(at,expected,receipt,grp))
    return result("group_committed",group=grp,mode=work["mode"],commit_digest=expected,
                  committed_at=at,legs=seen)


def group_abort(db, grp, receipt, at):
    """Release a still-prepared group; an established commit is never overturned."""
    identity(grp)
    identity(receipt)
    integer(at,"at")
    work = _group(db,grp)
    if work is None:
        return result("group_unknown",group=grp)
    if work["state"] == "committed":
        return result("group_commit_reaffirmed",group=grp,state="committed",
                      commit_digest=work["commit_digest"])
    if work["state"] == "aborted":
        return result("group_aborted",group=grp,state="aborted",abort_receipt=work["abort_receipt"])
    if receipt_used(db,receipt) or row(db,"SELECT 1 FROM acknowledgements WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    _release(db,grp,receipt,at)
    return result("group_aborted",group=grp,state="aborted",aborted_at=at)


def _release(db, grp, receipt, at):
    db.execute("UPDATE event_groups SET state='aborted',aborted=1,aborted_at=?,abort_receipt=? WHERE grp=?",
               (at,receipt,grp))
    # Prepared-only content is released back to ordinary delivery, never published as delivered.
    db.execute("""UPDATE items SET state='ready' WHERE state=? AND delivery IN (
        SELECT delivery FROM group_members WHERE grp=?)""",(_HELD_ITEM_STATE,grp))


def group_revoke(db, endpoint, generation, at):
    """Fence prepares still undecided in one generation; leave committed groups untouched."""
    pending = db.execute("""SELECT DISTINCT g.grp FROM event_groups g JOIN group_legs l ON l.grp=g.grp
        WHERE l.endpoint=? AND l.generation=? AND g.state='prepared' ORDER BY g.grp""",
        (endpoint,generation)).fetchall()
    released = []
    for work in pending:
        receipt = f"revocation:{work['grp']}"
        _release(db,work["grp"],receipt,at)
        released.append(work["grp"])
    return released
