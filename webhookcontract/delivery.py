"""Event obligations, stable delivery identities, and deterministic batch packing.

Batch member manifests travel in two wire forms.  A self-contained ("full")
manifest repeats every member's delivery, event label, try and run; its label
subfield is budgeted in actual UTF-8 bytes and an over-budget batch is deferred
so the caller can split it.  Once the receiver explicitly reports a persisted
member dictionary (bound to its receiver generation), a referenced ("refs")
manifest may replace each exactly-matched member identity with its short
dictionary reference.  Dictionary knowledge is never inferred from successful
sends.  A receiver reset voids that knowledge for new batches, while batches
already sent with references stay the sender's decoding responsibility: they
must be re-delivered self-contained before any acknowledgement can settle them.
"""
import hashlib
import json

from . import contracts
from .domain import Invalid, identity, integer, object_list, result, row
from .store import encode

MANIFEST_LABEL_BUDGET = 64
DICTIONARY_ENTRY_LIMIT = 8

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
CREATE TABLE IF NOT EXISTS dictionaries(
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL,
    receipt TEXT UNIQUE NOT NULL, entries TEXT NOT NULL,
    installed INTEGER NOT NULL, state TEXT NOT NULL,
    PRIMARY KEY(endpoint,generation)
);
CREATE TABLE IF NOT EXISTS dictionary_resets(
    endpoint TEXT NOT NULL, notice TEXT NOT NULL, at INTEGER NOT NULL,
    PRIMARY KEY(endpoint,notice)
);
CREATE TABLE IF NOT EXISTS batch_manifests(
    batch TEXT PRIMARY KEY REFERENCES batches(batch),
    form TEXT NOT NULL, dict_generation INTEGER, digest TEXT NOT NULL,
    needs_digest INTEGER NOT NULL, decodable INTEGER NOT NULL, sends INTEGER NOT NULL
);
"""


def member_digest(members):
    """Digest over frozen member identities in canonical (delivery) order."""
    canonical = [[m["delivery"], m["event"], m["try"], m["run"]]
                 for m in sorted(members, key=lambda m: m["delivery"])]
    return hashlib.sha256(encode(canonical).encode("utf-8")).hexdigest()


def encode_manifest(members, dictionary=None, generation=None):
    """Wire form of a batch member manifest.

    members carry delivery/event/try/run.  With a dictionary of
    {(delivery, event, run): ref} that covers every member exactly — a display
    label or a stale run alone never qualifies — the manifest degrades to short
    references; otherwise it stays self-contained.
    """
    full = {"form": "full", "members": [
        {"delivery": m["delivery"], "event": m["event"], "try": m["try"], "run": m["run"]}
        for m in members]}
    if dictionary is None:
        return full
    refs = []
    for m in members:
        ref = dictionary.get((m["delivery"], m["event"], m["run"]))
        if ref is None:
            return full
        refs.append({"ref": ref, "try": m["try"]})
    return {"form": "refs", "generation": generation, "members": refs}


def decode_manifest(manifest, entries=None):
    """Expand a wire manifest back to delivery/event/try/run members.

    entries maps ref -> (delivery, event, run) from the receiver's persisted
    dictionary.  Unknown references or forms are rejected here instead of
    being admitted towards a business acknowledgement.
    """
    if not isinstance(manifest, dict):
        raise Invalid("manifest must be an object")
    form = manifest.get("form")
    if form == "full":
        members = manifest.get("members")
        if not isinstance(members, list):
            raise Invalid("full manifest requires a member list")
        expanded = []
        for m in members:
            if not isinstance(m, dict) or not {"delivery", "event", "try", "run"} <= set(m):
                raise Invalid("full manifest member requires delivery, event, try and run")
            expanded.append({"delivery": m["delivery"], "event": m["event"],
                             "try": m["try"], "run": m["run"]})
        return expanded
    if form == "refs":
        members = manifest.get("members")
        if not isinstance(members, list):
            raise Invalid("referenced manifest requires a member list")
        known = entries or {}
        expanded = []
        for m in members:
            if not isinstance(m, dict) or "ref" not in m or "try" not in m:
                raise Invalid("referenced manifest member requires ref and try")
            if m["ref"] not in known:
                raise Invalid(f"unknown dictionary reference: {m['ref']!r}")
            delivery, event, run = known[m["ref"]]
            expanded.append({"delivery": delivery, "event": event, "try": m["try"], "run": run})
        return expanded
    raise Invalid(f"unknown manifest form: {form!r}")


def label_subfield_bytes(manifest):
    """Actual UTF-8 size of the manifest label subfield (labels or references)."""
    if manifest["form"] == "refs":
        return sum(len(str(m["ref"]).encode("utf-8")) for m in manifest["members"])
    return sum(len(m["event"].encode("utf-8")) for m in manifest["members"])


def dictionary_index(entries):
    """Sender-side lookup: only an exact (delivery, event, run) match earns a reference."""
    return {(e["delivery"], e["event"], e["run"]): e["ref"] for e in entries}


def active_dictionary(db, endpoint):
    return row(db, """SELECT * FROM dictionaries WHERE endpoint=? AND state='active'
                      ORDER BY generation DESC LIMIT 1""", endpoint)


def negotiated(db, endpoint):
    """An endpoint speaks manifest compression once any dictionary evidence exists."""
    if row(db, "SELECT 1 FROM dictionaries WHERE endpoint=?", endpoint):
        return True
    return bool(row(db, "SELECT 1 FROM dictionary_resets WHERE endpoint=?", endpoint))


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


def dictionary_install(db, endpoint, generation, receipt, entries, at):
    """Record the receiver's explicit receipt for a persisted member dictionary.

    This receipt — never an ordinary send success — is the only source of
    cross-batch dictionary knowledge, and it is bound to the receiver
    generation the receiver persisted it under.
    """
    contracts.endpoint_label(endpoint)
    integer(generation,"generation",1)
    identity(receipt)
    integer(at,"at")
    refs, keys, normalized = set(), set(), []
    for entry in object_list(entries,"entries",DICTIONARY_ENTRY_LIMIT):
        if set(entry) != {"ref","delivery","event","run"}:
            raise Invalid("dictionary entry requires exactly ref, delivery, event and run")
        ref = integer(entry["ref"],"ref",0,DICTIONARY_ENTRY_LIMIT-1)
        delivery = identity(entry["delivery"])
        event = identity(entry["event"])
        run = integer(entry["run"],"run",1)
        if ref in refs:
            raise Invalid("duplicate dictionary reference")
        if (delivery,event,run) in keys:
            raise Invalid("duplicate dictionary entry")
        refs.add(ref)
        keys.add((delivery,event,run))
        normalized.append({"ref":ref,"delivery":delivery,"event":event,"run":run})
    if not row(db,"SELECT 1 FROM endpoints WHERE endpoint=?",endpoint):
        return result("dictionary_endpoint_unknown",endpoint=endpoint)
    latest = row(db,"SELECT MAX(generation) AS latest FROM dictionaries WHERE endpoint=?",endpoint)
    if latest["latest"] is not None and generation <= latest["latest"]:
        return result("dictionary_generation_stale",endpoint=endpoint,generation=generation)
    if row(db,"SELECT 1 FROM dictionaries WHERE receipt=?",receipt):
        raise Invalid("receipt ID already used")
    if not contracts.advance(db,endpoint,at):
        return result("dictionary_stale",endpoint=endpoint)
    db.execute("INSERT INTO dictionaries VALUES(?,?,?,?,?,'active')",
               (endpoint,generation,receipt,encode(normalized),at))
    return result("dictionary_installed",endpoint=endpoint,generation=generation,
                  entries=len(normalized))


def dictionary_reset(db, endpoint, notice, at):
    """The receiver restarted and voided its persisted dictionaries.

    New batches must not use old-generation references afterwards.  Batches
    already sent with references turn undecodable and stay the sender's
    decoding responsibility until re-delivered self-contained (the alternative
    is the receiver retaining its old dictionary, in which case it simply
    never resets).
    """
    contracts.endpoint_label(endpoint)
    identity(notice)
    integer(at,"at")
    if not row(db,"SELECT 1 FROM endpoints WHERE endpoint=?",endpoint):
        return result("dictionary_endpoint_unknown",endpoint=endpoint)
    if row(db,"SELECT 1 FROM dictionary_resets WHERE notice=?",notice):
        raise Invalid("notice ID already used")
    if not contracts.advance(db,endpoint,at):
        return result("dictionary_stale",endpoint=endpoint)
    voided = db.execute("UPDATE dictionaries SET state='void' WHERE endpoint=? AND state='active'",
                        (endpoint,)).rowcount
    db.execute("INSERT INTO dictionary_resets VALUES(?,?,?)",(endpoint,notice,at))
    waiting = db.execute("""UPDATE batch_manifests SET decodable=0
        WHERE form='refs' AND decodable=1 AND batch IN (
            SELECT batch FROM batches WHERE endpoint=? AND state='open')""",(endpoint,)).rowcount
    return result("dictionary_reset",endpoint=endpoint,voided=voided,waiting=waiting)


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
    members = [{"delivery":item["delivery"],"event":item["event"],
                "attempt":item["attempts"]+1,"run":item["run"]} for item in selected]
    manifest = digest = dict_generation = None
    if negotiated(db,endpoint):
        frozen = [{"delivery":m["delivery"],"event":m["event"],"try":m["attempt"],"run":m["run"]}
                  for m in members]
        digest = member_digest(frozen)
        dictionary = active_dictionary(db,endpoint)
        if dictionary is None:
            manifest = encode_manifest(frozen)
        else:
            manifest = encode_manifest(frozen,dictionary_index(json.loads(dictionary["entries"])),
                                       dictionary["generation"])
            if manifest["form"] == "refs":
                dict_generation = dictionary["generation"]
        needed = label_subfield_bytes(manifest)
        if needed > MANIFEST_LABEL_BUDGET:
            # A self-contained manifest cannot ship over budget: defer without
            # consuming the batch ID so the caller can split or wait for a
            # usable dictionary.  References already fit by construction.
            return result("batch_manifest_over_budget",batch=batch,needed=needed,
                          budget=MANIFEST_LABEL_BUDGET)
    db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,?,'open')",
               (batch,subscription,version,endpoint,basis["generation"],basis["ack"],at,expires))
    for member in members:
        db.execute("INSERT INTO batch_items VALUES(?,?,?,?,NULL)",
                   (batch,member["delivery"],member["attempt"],member["run"]))
        db.execute("UPDATE items SET state='in_flight',attempts=? WHERE delivery=?",
                   (member["attempt"],member["delivery"]))
    if manifest is None:
        # Un-negotiated endpoint: the original full member list, no manifest state.
        return result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                      ack=basis["ack"],expires=expires,members=members)
    db.execute("INSERT INTO batch_manifests VALUES(?,?,?,?,?,?,1)",
               (batch,manifest["form"],dict_generation,digest,
                1 if manifest["form"]=="refs" else 0,1))
    return result("batch_prepared",batch=batch,generation=basis["generation"],version=version,
                  ack=basis["ack"],expires=expires,members=members,manifest=manifest,digest=digest)


def manifest_redeliver(db, batch, at):
    """Re-deliver an in-flight referenced manifest in self-contained form.

    Recovery only re-reads the frozen batch members: business attempts, tries
    and runs are not reopened and no member is re-executed.  The send-time
    label budget does not gate recovery — a decodable manifest is owed to the
    receiver regardless of its size.
    """
    identity(batch)
    integer(at,"at")
    work = row(db,"SELECT * FROM batches WHERE batch=?",batch)
    if not work or work["state"] != "open" or not work["sent"] <= at < work["expires"]:
        return result("manifest_redelivery_fenced",batch=batch)
    basis = contracts.exact_endpoint(db,work["endpoint"],work["generation"])
    if not contracts.active(basis,at) or not contracts.advance(db,work["endpoint"],at):
        return result("manifest_redelivery_fenced",batch=batch)
    manifest = row(db,"SELECT * FROM batch_manifests WHERE batch=?",batch)
    if not manifest or not manifest["needs_digest"]:
        return result("manifest_redelivery_fenced",batch=batch)
    if manifest["decodable"]:
        return result("manifest_still_decodable",batch=batch)
    frozen = [dict(r) for r in db.execute("""SELECT b.delivery,i.event,b.try,b.run
        FROM batch_items b JOIN items i USING(delivery) WHERE b.batch=? ORDER BY b.delivery""",
        (batch,))]
    wire = encode_manifest(frozen)
    if member_digest(frozen) != manifest["digest"]:
        raise RuntimeError("frozen members drifted from the batch digest")
    db.execute("UPDATE batch_manifests SET form='full',decodable=1,sends=sends+1 WHERE batch=?",
               (batch,))
    return result("manifest_redelivered",batch=batch,manifest=wire,
                  digest=manifest["digest"],sends=manifest["sends"]+1)
