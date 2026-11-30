"""Event obligations, semantic wire negotiation, and deterministic batch packing.

An event body distinguishes three field intents: an absent field is left
untouched, an unset field becomes present-null, and a deleted field is removed.
A wire representation must preserve all three.  The legacy ``json_merge``
format maps JSON null to deletion, so it cannot carry "unset"; a patch format
with explicit per-field markers can, and full-object replacement can only do so
from a receiver-certified baseline.
"""
import hashlib
import json

from . import contracts
from .domain import Invalid, identity, integer, plain_list, result, row, scalar_map
from .store import encode, sha256

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(
    event TEXT PRIMARY KEY, topic TEXT NOT NULL, kind TEXT NOT NULL,
    occurred INTEGER NOT NULL, captured INTEGER NOT NULL, payload TEXT NOT NULL,
    wire TEXT, intent TEXT
);
CREATE TABLE IF NOT EXISTS items(
    delivery TEXT PRIMARY KEY, subscription TEXT NOT NULL,
    version INTEGER NOT NULL, event TEXT NOT NULL REFERENCES events(event),
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, state TEXT NOT NULL,
    available INTEGER NOT NULL, attempts INTEGER NOT NULL, run INTEGER NOT NULL,
    wire TEXT, wire_state TEXT NOT NULL DEFAULT 'unproduced',
    UNIQUE(subscription,event)
);
CREATE INDEX IF NOT EXISTS item_ready ON items(subscription,version,state,available,delivery);
CREATE TABLE IF NOT EXISTS batches(
    batch TEXT PRIMARY KEY, subscription TEXT NOT NULL, version INTEGER NOT NULL,
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, ack TEXT NOT NULL,
    sent INTEGER NOT NULL, expires INTEGER NOT NULL, state TEXT NOT NULL,
    wire TEXT, intent TEXT
);
CREATE TABLE IF NOT EXISTS batch_items(
    batch TEXT NOT NULL REFERENCES batches(batch), delivery TEXT NOT NULL REFERENCES items(delivery),
    try INTEGER NOT NULL, run INTEGER NOT NULL, disposition TEXT,
    wire TEXT, intent TEXT,
    PRIMARY KEY(batch,delivery)
);
"""

# Ordered preference for automatic selection.  Explicit markers cover the whole
# tri-state; the legacy merge can only cover set/delete; replacement needs a
# receiver baseline and then also covers the whole tri-state.
PREFERENCE = ("json_patch", "json_merge", "object_replace")
BODY_KEYS = {"origin", "keep", "set", "unset", "delete"}


def event_body(body):
    """Validate and canonicalise the logical intent of a small object event."""
    if body is None:
        return None, None
    if not isinstance(body, dict) or set(body) - BODY_KEYS:
        raise Invalid("body requires only origin, keep, set, unset and delete")
    origin = body.get("origin")
    if origin is not None:
        identity(origin)
    assigned = scalar_map(body.get("set", {}), "set", contracts.FIELD_LIMIT)
    if any(value is None for value in assigned.values()):
        # Explicit null belongs to unset; allowing it here would reintroduce
        # the old "null means delete" ambiguity inside the new event body.
        raise Invalid("set fields must not be null; use unset")
    unset = plain_list(body.get("unset", []), "unset", contracts.FIELD_LIMIT)
    delete = plain_list(body.get("delete", []), "delete", contracts.FIELD_LIMIT)
    keep = plain_list(body.get("keep", []), "keep", contracts.FIELD_LIMIT)
    groups = (set(assigned), set(unset), set(delete), set(keep))
    if any(groups[i] & groups[j] for i in range(len(groups)) for j in range(i + 1, len(groups))):
        raise Invalid("keep, set, unset and delete must name disjoint fields")
    if len(set().union(*groups)) > contracts.FIELD_LIMIT:
        raise Invalid("body touches more than the negotiated field limit")
    logical = {"origin": origin,
               "set": {k: assigned[k] for k in sorted(assigned)},
               "unset": sorted(unset), "delete": sorted(delete), "keep": sorted(keep)}
    return logical, sha256(encode(logical))


def publish(db, event, topic, kind, occurred, captured, payload, body=None):
    identity(event)
    identity(topic)
    identity(kind)
    identity(payload)
    integer(occurred,"occurred")
    integer(captured,"captured",occurred)
    logical, intent = event_body(body)
    if row(db,"SELECT 1 FROM events WHERE event=?",event):
        raise Invalid("event identity already recorded")
    db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?)",
               (event,topic,kind,occurred,captured,payload,
                None if logical is None else encode(logical),
                intent if logical is not None else payload_intent(payload)))
    return result("event_recorded",event=event,
                  intent=intent if logical is not None else payload_intent(payload))


def payload_intent(payload):
    """Intent digest of an identifier-only payload, bound to the original text."""
    return sha256(encode(["payload",payload]))


def delivery_key(subscription, event):
    return hashlib.sha256(encode([subscription,event]).encode("utf-8")).hexdigest()[:32]


def create_item(db, basis, event, at):
    key = delivery_key(basis["subscription"],event["event"])
    inserted = db.execute("""INSERT INTO items VALUES(?,?,?,?,?,?,'ready',?,0,1,NULL,'unproduced')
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


def event_intent(event):
    if event["wire"] is not None:
        logical = json.loads(event["wire"])
        return event["intent"] if event["intent"] is not None else sha256(encode(logical))
    return payload_intent(event["payload"])


def _out_of_scope(logical, capability):
    touched = set(logical["set"]) | set(logical["unset"]) | set(logical["delete"])
    return sorted(touched - set(capability["fields"]))


def represent(event, capability, wire, baseline=None):
    """Build one wire representation, or explain why it cannot carry the intent.

    The returned representation is the entire payload a receiver would apply;
    it is never a renamed field or a JSON-valid guess.
    """
    intent = event_intent(event)
    if event["wire"] is None:                      # legacy identifier-only event
        return ({"format": "payload_echo", "intent": intent,
                 "body": {"payload": event["payload"]}}, None)
    logical = json.loads(event["wire"])
    if wire == "payload_echo":
        return None, "format_conflict"
    out = _out_of_scope(logical, capability)
    if out:
        return None, "field_out_of_contract:" + ",".join(out)
    if wire == "json_patch":
        markers = []
        for field in sorted(logical["set"]):
            markers.append({"field": field, "op": "set", "value": logical["set"][field]})
        for field in logical["unset"]:
            markers.append({"field": field, "op": "unset"})
        for field in logical["delete"]:
            markers.append({"field": field, "op": "delete"})
        body = {"markers": markers}
    elif wire == "json_merge":
        if logical["unset"]:
            # null here would mean delete, turning a deliberate clearing into
            # a removal.  No literal substitution can preserve the intent.
            return None, "unset_inexpressible"
        merge = dict(logical["set"])
        merge.update({field: None for field in logical["delete"]})
        body = {"merge": merge}
    elif wire == "object_replace":
        if baseline is None:
            return None, "baseline_required"
        # Start from the certified object; never invent absent fields as empty.
        replacement = dict(baseline)
        for field, value in logical["set"].items():
            replacement[field] = value
        for field in logical["unset"]:
            replacement[field] = None
        for field in logical["delete"]:
            replacement.pop(field, None)
        body = {"object": replacement}
    else:
        raise Invalid("unknown wire format")
    return {"format": wire, "intent": intent, "body": body}, None


def _capability_of(db, basis):
    return contracts.capability(basis)


def _build(db, capability, event, candidate):
    baseline = None
    if candidate == "object_replace":
        baseline = contracts.baseline_of(db,capability,event)
    return represent(event,capability,candidate,baseline)


def batch(db, batch, subscription, version, at, limit, wire=None):
    identity(batch)
    identity(subscription)
    integer(version,"version",1)
    integer(at,"at")
    integer(limit,"limit",1,128)
    if wire is not None:
        wire = contracts.pick(wire,"wire",contracts.WIRE_FORMATS)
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
    capability = _capability_of(db,basis)
    if wire is not None and wire not in capability["formats"]:
        return result("wire_unavailable",batch=batch,reason="format_not_offered")
    selected = db.execute("""SELECT i.* FROM items i JOIN events e ON e.event=i.event
        WHERE i.subscription=? AND i.version=? AND i.generation=? AND i.state IN ('ready','retry')
        AND i.available<=? ORDER BY i.available,e.occurred,e.event,i.delivery LIMIT ?""",
        (subscription,version,basis["generation"],at,min(limit,basis["batch_limit"]))).fetchall()
    if not selected:
        return result("batch_empty",batch=batch)
    if wire is None:
        # One batch carries one representation.  Structured events use the
        # first offered format able to express at least one selected intent in
        # batch order; identifier-only events only have their payload echo.
        candidates = [c for c in PREFERENCE if c in capability["formats"]]
        if any(row(db,"SELECT * FROM events WHERE event=?",item["event"])["wire"] is None
               for item in selected):
            candidates.append("payload_echo")
    else:
        candidates = [wire]
    prepared, deferred, chosen = [], [], None
    for candidate in candidates:
        feasible, refused = [], []
        for item in selected:
            event = row(db,"SELECT * FROM events WHERE event=?",item["event"])
            built, error = _build(db,capability,event,candidate)
            if built is None:
                refused.append((item,event,built,error))
            elif built["format"] != candidate:
                # A batch commits to one representation; an event only
                # expressible as its legacy payload echo cannot ride along.
                refused.append((item,event,built,"format_mismatch"))
            else:
                feasible.append((item,event,built,None))
        if feasible:
            chosen = candidate
            prepared = [(item,built) for item,_,built,_ in feasible]
        deferred = [{"delivery":item["delivery"],"event":event["event"],
                     "reason":error or "format_conflict"}
                    for item,event,_,error in refused]
        if feasible:
            break
    if not prepared:
        # Report why each candidate failed; when several formats were tried,
        # the batch names them so the caller can record a baseline or widen
        # the contract rather than substitute a literal value.
        reasons = sorted({entry["reason"] for entry in deferred if entry["reason"]})
        detail = reasons[0] if reasons else ("format_unavailable" if deferred else "no_event")
        return result("wire_unavailable",batch=batch,reason=detail,
                      deferred=deferred,formats=_offered(candidates))
    intent_digest = sha256(encode(sorted((item["delivery"],built["intent"]) for item,built in prepared)))
    expires = at + basis["ack_ms"]
    db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,'open',?,?)",
               (batch,subscription,version,endpoint,basis["generation"],basis["ack"],at,expires,
                chosen,intent_digest))
    members = []
    for item,built in prepared:
        key = item["delivery"]
        attempt = item["attempts"] + 1
        encoded = encode(built)
        db.execute("INSERT INTO batch_items VALUES(?,?,?,?,NULL,?,?)",
                   (batch,key,attempt,item["run"],encoded,built["intent"]))
        db.execute("""UPDATE items SET state='in_flight',attempts=?,wire=?,wire_state='awaiting_ack'
                      WHERE delivery=?""",(attempt,encoded,key))
        members.append({"delivery":key,"event":item["event"],"attempt":attempt,"run":item["run"],
                        "wire":chosen,"intent":built["intent"],"representation":built})
    outcome = result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                     ack=basis["ack"],expires=expires,wire=chosen,intent=intent_digest,members=members)
    if deferred:
        outcome["deferred"] = deferred
    return outcome


def _offered(candidates):
    return [c for c in candidates if c != "payload_echo"]


def reset_representation(db, delivery):
    """Forget a produced representation; the next batch must renegotiate and
    the next ACK must be fresh."""
    db.execute("UPDATE items SET wire=NULL,wire_state='unproduced' WHERE delivery=?",(delivery,))


def described_object(wire_text, baseline):
    """The object a receiver would hold after applying a recorded representation.

    Used by ACK to check that the committed representation really delivers the
    event's logical intent; JSON validity alone is never proof of that.
    """
    if wire_text is None:
        return None
    built = json.loads(wire_text)
    format = built["format"]
    body = built["body"]
    if format == "object_replace":
        return dict(body["object"])
    if wire_text and baseline is not None:
        current = dict(baseline)
    else:
        current = {}
    if format == "json_merge":
        for field, value in body["merge"].items():
            if value is None:
                current.pop(field, None)
            else:
                current[field] = value
        return current
    if format == "json_patch":
        for marker in body["markers"]:
            if marker["op"] == "set":
                current[marker["field"]] = marker["value"]
            elif marker["op"] == "unset":
                current[marker["field"]] = None
            else:
                current.pop(marker["field"], None)
        return current
    if format == "payload_echo":
        return {"payload": body["payload"]}
    raise Invalid("unknown wire format in recorded representation")

