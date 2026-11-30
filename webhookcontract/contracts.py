"""Endpoint capabilities and version-exact event subscriptions."""
import json
import re

from .domain import Invalid, identity, integer, pick, result, row
from .store import encode

SCHEMA = """
CREATE TABLE IF NOT EXISTS endpoints(
    endpoint TEXT NOT NULL, generation INTEGER NOT NULL, effective INTEGER NOT NULL,
    ack TEXT NOT NULL, batch_limit INTEGER NOT NULL, ack_ms INTEGER NOT NULL,
    retry_limit INTEGER NOT NULL, retry_ms INTEGER NOT NULL, revoked INTEGER,
    attempt_credit INTEGER, durable_quota INTEGER,
    PRIMARY KEY(endpoint,generation), UNIQUE(endpoint,effective)
);
CREATE TABLE IF NOT EXISTS subscriptions(
    subscription TEXT NOT NULL, version INTEGER NOT NULL, endpoint TEXT NOT NULL,
    generation INTEGER NOT NULL, effective INTEGER NOT NULL, topic TEXT NOT NULL,
    kinds TEXT NOT NULL, PRIMARY KEY(subscription,version), UNIQUE(subscription,effective),
    FOREIGN KEY(endpoint,generation) REFERENCES endpoints(endpoint,generation)
);
CREATE TABLE IF NOT EXISTS endpoint_clocks(endpoint TEXT PRIMARY KEY, at INTEGER NOT NULL);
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


def register(db, endpoint, generation, effective, ack, batch_limit, ack_ms, retry_limit, retry_ms,
             attempt_credit=None, durable_quota=None):
    endpoint_label(endpoint)
    integer(generation,"generation",1)
    integer(effective,"effective")
    pick(ack,"ack",("atomic", "per_item"))
    integer(batch_limit,"batch_limit",1,128)
    integer(ack_ms,"ack_ms",1)
    integer(retry_limit,"retry_limit",1,12)
    integer(retry_ms,"retry_ms",1)
    # Absence of attempt_credit keeps the legacy unbounded, purely logical contract.
    if attempt_credit is None:
        if durable_quota is not None:
            raise Invalid("durable_quota requires an attempt_credit contract")
    else:
        integer(attempt_credit,"attempt_credit",1,4)
        if durable_quota is None:
            durable_quota = 0
        else:
            integer(durable_quota,"durable_quota",0,4)
    previous = row(db,"SELECT * FROM endpoints WHERE endpoint=? ORDER BY generation DESC",endpoint)
    if generation != (previous["generation"] + 1 if previous else 1) or (
        previous and previous["effective"] >= effective
    ):
        return result("endpoint_version_conflict",endpoint=endpoint)
    clock = row(db,"SELECT at FROM endpoint_clocks WHERE endpoint=?",endpoint)
    if clock and effective <= clock["at"]:
        return result("retroactive_generation",endpoint=endpoint)
    db.execute("""INSERT INTO endpoints(endpoint,generation,effective,ack,batch_limit,ack_ms,
                 retry_limit,retry_ms,revoked,attempt_credit,durable_quota)
                 VALUES(?,?,?,?,?,?,?,?,NULL,?,?)""",
               (endpoint,generation,effective,ack,batch_limit,ack_ms,retry_limit,retry_ms,
                attempt_credit,durable_quota))
    details = {} if attempt_credit is None else {"attempt_credit":attempt_credit,
                                                 "durable_quota":durable_quota,
                                                 "credit_model":"durable" if durable_quota else "hold"}
    return result("endpoint_registered",endpoint=endpoint,generation=generation,ack=ack,**details)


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
