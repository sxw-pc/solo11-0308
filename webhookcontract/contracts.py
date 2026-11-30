"""Endpoint capabilities and version-exact event subscriptions."""
import json
import re

from .domain import Invalid, identity, integer, pick, plain_list, result, row, scalar_map
from .store import encode, sha256

# Wire representations.  "json_merge" is the legacy archive endpoint: an
# explicit JSON null means "remove this field".  "json_patch" carries an
# explicit operation per field plus the original logical intent.
# "object_replace" has no null at all; a full object replaces the old one and
# therefore can only be produced from a receiver-certified baseline.
WIRE_FORMATS = ("json_patch", "json_merge", "object_replace")
FORMAT_SEMANTICS = {
    "json_patch": "explicit set/unset/delete markers; carries the full tri-state",
    "json_merge": "legacy null-means-delete merge; cannot express a present-null unset",
    "object_replace": "whole-object replacement; requires a receiver-certified baseline",
}
FIELD_MODES = ("explicit", "replace")
FIELD_LIMIT = 8
FORMAT_LIMIT = 2

SCHEMA = """
CREATE TABLE IF NOT EXISTS endpoints(
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, effective INTEGER NOT NULL,
    ack TEXT NOT NULL, batch_limit INTEGER NOT NULL, ack_ms INTEGER NOT NULL,
    retry_limit INTEGER NOT NULL, retry_ms INTEGER NOT NULL, revoked INTEGER,
    wire TEXT NOT NULL, field_mode TEXT NOT NULL, formats TEXT NOT NULL, fields TEXT NOT NULL,
    replace_mode TEXT,
    PRIMARY KEY(endpoint,generation), UNIQUE(endpoint,effective)
);
CREATE TABLE IF NOT EXISTS subscriptions(
    subscription TEXT NOT NULL, version INTEGER NOT NULL, endpoint TEXT NOT NULL,
    generation INTEGER NOT NULL, effective INTEGER NOT NULL, topic TEXT NOT NULL,
    kinds TEXT NOT NULL, PRIMARY KEY(subscription,version), UNIQUE(subscription,effective),
    FOREIGN KEY(endpoint,generation) REFERENCES endpoints(endpoint,generation)
);
CREATE TABLE IF NOT EXISTS endpoint_clocks(endpoint TEXT PRIMARY KEY, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS object_baselines(
    endpoint TEXT NOT NULL, replacement TEXT NOT NULL, at INTEGER NOT NULL, version INTEGER NOT NULL,
    fields TEXT NOT NULL, sha256 TEXT NOT NULL,
    PRIMARY KEY(endpoint,replacement),
    FOREIGN KEY(endpoint,version) REFERENCES endpoints(endpoint,generation)
);
"""


def endpoint_label(value):
    if not isinstance(value,str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,79}",value):
        raise Invalid("endpoint must be a synthetic label")
    return value


def advance(db, endpoint, at):
    current = row(db,"SELECT at FROM endpoint_clocks WHERE endpoint=?",endpoint)
    if current and at < current["at"]:
        return False
    db.execute("INSERT OR REPLACE INTO endpoint_clocks VALUES(?,?)",(endpoint,at))
    return True


def endpoint_at(db, endpoint, at):
    return row(db,"""SELECT * FROM endpoints WHERE endpoint=? AND effective<=?
                      ORDER BY effective DESC LIMIT 1""",endpoint,at)


def exact_endpoint(db, endpoint, generation):
    return row(db,"SELECT * FROM endpoints WHERE endpoint=? AND generation=?",endpoint,generation)


def active(basis, at):
    return basis and basis["effective"] <= at and (basis["revoked"] is None or at < basis["revoked"])


def _fields(value):
    names = plain_list(value,"fields",FIELD_LIMIT)
    if not names or len(set(names)) != len(names):
        raise Invalid("fields must be unique field names")
    return sorted(names)


def _formats(wire, field_mode, formats):
    if formats is None:
        if wire == "object_replace":
            # A replace-only endpoint cannot use explicit markers at all.
            default = ["object_replace"]
        elif wire == "json_merge":
            default = ["json_patch","json_merge"]
        else:
            default = ["json_patch"]
    else:
        default = plain_list(formats,"formats",FORMAT_LIMIT)
        default = [pick(f,"wire",WIRE_FORMATS) for f in default]
    if not default or len(set(default)) != len(default):
        raise Invalid("formats must be unique wire formats")
    if wire not in default:
        default.append(wire)
    if len(default) > FORMAT_LIMIT:
        raise Invalid(f"at most {FORMAT_LIMIT} wire formats may be negotiated")
    for candidate in default:
        if candidate in ("json_patch","json_merge") and field_mode != "explicit":
            raise Invalid(f"{candidate} requires explicit field mode")
    return default


def _replace_mode(offered, replace_mode):
    if "object_replace" in offered:
        if replace_mode not in ("object","hybrid"):
            raise Invalid("object_replace requires object or hybrid replace_mode")
        return replace_mode
    if replace_mode is not None:
        raise Invalid("replace_mode requires an negotiated object_replace format")
    return None


def register(db, endpoint, generation, effective, ack, batch_limit, ack_ms, retry_limit, retry_ms,
             wire="json_patch", field_mode="explicit", fields=None, replace_mode=None, formats=None):
    endpoint_label(endpoint)
    integer(generation,"generation",1)
    integer(effective,"effective")
    pick(ack,"ack",("atomic", "per_item"))
    integer(batch_limit,"batch_limit",1,128)
    integer(ack_ms,"ack_ms",1)
    integer(retry_limit,"retry_limit",1,12)
    integer(retry_ms,"retry_ms",1)
    wire = pick(wire,"wire",WIRE_FORMATS)
    field_mode = pick(field_mode,"field_mode",FIELD_MODES)
    if field_mode == "replace" and wire != "object_replace":
        raise Invalid("replace semantics require object_replace wire")
    fields = _fields(fields if fields is not None else ["a","b","c"])
    offered = _formats(wire,field_mode,formats)
    replace_mode = _replace_mode(offered,replace_mode)
    previous = row(db,"SELECT * FROM endpoints WHERE endpoint=? ORDER BY generation DESC",endpoint)
    if generation != (previous["generation"] + 1 if previous else 1) or (
        previous and previous["effective"] >= effective
    ):
        return result("endpoint_version_conflict",endpoint=endpoint)
    clock = row(db,"SELECT at FROM endpoint_clocks WHERE endpoint=?",endpoint)
    if clock and effective <= clock["at"]:
        return result("retroactive_generation",endpoint=endpoint)
    db.execute("INSERT INTO endpoints VALUES(?,?,?,?,?,?,?,?,NULL,?,?,?,?,?)",
               (endpoint,generation,effective,ack,batch_limit,ack_ms,retry_limit,retry_ms,
                wire,field_mode,encode(offered),encode(fields),replace_mode))
    return result("endpoint_registered",endpoint=endpoint,generation=generation,ack=ack,
                  wire=wire,formats=offered)


def capability(basis):
    """Capabilities that govern an already frozen batch, read from its exact generation."""
    if basis is None:
        return None
    return {"endpoint":basis["endpoint"],"generation":basis["generation"],
            "wire":basis["wire"],"field_mode":basis["field_mode"],
            "formats":json.loads(basis["formats"]), "fields":json.loads(basis["fields"]),
            "replace_mode":basis["replace_mode"],"effective":basis["effective"],
            "revoked":basis["revoked"]}


def subscribe(db, subscription, version, endpoint, generation, effective, topic, kinds):
    identity(subscription)
    endpoint_label(endpoint)
    identity(topic)
    integer(version,"version",1)
    integer(generation,"generation",1)
    integer(effective,"effective")
    if not isinstance(kinds,list) or not 1 <= len(kinds) <= 128:
        raise Invalid("kinds must be a list of 1–128 identifiers")
    kinds = [identity(k) for k in kinds]
    if len(set(kinds)) != len(kinds):
        raise Invalid("duplicate kind")
    basis = endpoint_at(db,endpoint,effective)
    if not active(basis,effective) or basis["generation"] != generation:
        return result("subscription_basis_unavailable",subscription=subscription)
    previous = row(db,"SELECT * FROM subscriptions WHERE subscription=? ORDER BY version DESC",subscription)
    if version != (previous["version"] + 1 if previous else 1) or (previous and (
        previous["effective"] >= effective or previous["endpoint"] != endpoint
    )):
        return result("subscription_version_conflict",subscription=subscription)
    clock = row(db,"SELECT at FROM endpoint_clocks WHERE endpoint=?",endpoint)
    if clock and effective <= clock["at"]:
        return result("retroactive_subscription",subscription=subscription)
    db.execute("INSERT INTO subscriptions VALUES(?,?,?,?,?,?,?)",
               (subscription,version,endpoint,generation,effective,topic,encode(sorted(kinds))))
    return result("subscription_pinned",subscription=subscription,version=version,generation=generation)


def subscription_at(db, subscription, at):
    return row(db,"""SELECT * FROM subscriptions WHERE subscription=? AND effective<=?
                      ORDER BY effective DESC LIMIT 1""",subscription,at)


def matches(subscription, event):
    return subscription["topic"] == event["topic"] and event["kind"] in json.loads(subscription["kinds"])


def live_basis(db, subscription, at):
    pinned = subscription_at(db,subscription,at)
    if pinned:
        endpoint = endpoint_at(db,pinned["endpoint"],at)
        if active(endpoint,at) and endpoint["generation"] == pinned["generation"]:
            return pinned
    return None


def content_key(event):
    """Stable identity of a replaceable object: event ID, or its declared origin."""
    if event["wire"] is None:
        return event["event"]
    return json.loads(event["wire"])["origin"] or event["event"]


def baseline_of(db, capability, event):
    if not capability or capability["replace_mode"] is None:
        return None
    entry = row(db,"SELECT * FROM object_baselines WHERE endpoint=? AND replacement=?",
                capability["endpoint"],content_key(event))
    # A baseline certified after this generation took effect is not the state
    # that generation was promised; replacement under it would be unsound.
    if entry is None or entry["at"] < capability["effective"]:
        return None
    return json.loads(entry["fields"])


def baseline_record(db, endpoint, replacement, at, version, fields):
    """Record the object the receiver certifies it holds for `replacement`.

    This is evidence, not a default: an empty baseline is only writable when
    the caller says the receiver really holds an empty object.
    """
    endpoint_label(endpoint)
    identity(replacement)
    integer(at,"at")
    integer(version,"version",1)
    fields = scalar_map(fields,"fields",FIELD_LIMIT)
    basis = exact_endpoint(db,endpoint,version)
    if not active(basis,at):
        return result("baseline_basis_unavailable",endpoint=endpoint)
    if not advance(db,endpoint,at):
        return result("baseline_stale",endpoint=endpoint)
    previous = row(db,"SELECT * FROM object_baselines WHERE endpoint=? AND replacement=?",
                   endpoint,replacement)
    if previous:
        if (previous["version"],previous["fields"]) == (version,encode(fields)):
            return result("baseline_exists",endpoint=endpoint,replacement=replacement,
                          version=version,sha256=previous["sha256"])
        return result("baseline_conflict",endpoint=endpoint,replacement=replacement)
    db.execute("INSERT INTO object_baselines VALUES(?,?,?,?,?,?)",
               (endpoint,replacement,at,version,encode(fields),sha256(encode(fields))))
    return result("baseline_recorded",endpoint=endpoint,replacement=replacement,version=version,
                  sha256=sha256(encode(fields)))


def revoke(db, endpoint, generation, at):
    endpoint_label(endpoint)
    integer(generation,"generation",1)
    integer(at,"at")
    basis = exact_endpoint(db,endpoint,generation)
    if not active(basis,at) or not advance(db,endpoint,at):
        return result("revocation_fenced",endpoint=endpoint,generation=generation)
    db.execute("UPDATE endpoints SET revoked=? WHERE endpoint=? AND generation=?",(at,endpoint,generation))
    # Acknowledged obligations retain their receipt. Revocation fences both retry and in-flight ACK.
    changed = db.execute("""UPDATE items SET state='revoked' WHERE endpoint=? AND generation=?
                            AND state IN ('ready','retry','in_flight','dead')""",(endpoint,generation)).rowcount
    db.execute("""UPDATE batch_items SET disposition='revoked' WHERE disposition IS NULL AND batch IN (
        SELECT batch FROM batches WHERE endpoint=? AND generation=? AND state='open'
    )""", (endpoint,generation))
    db.execute("UPDATE batches SET state='revoked' WHERE endpoint=? AND generation=? AND state='open'",
               (endpoint,generation))
    return result("endpoint_revoked",endpoint=endpoint,generation=generation,items=changed)
