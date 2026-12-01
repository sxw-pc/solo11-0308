"""Event obligations, stable delivery identities, and deterministic batch packing."""
import hashlib
import re

from . import contracts
from .domain import Invalid, identity, integer, pick, result, row
from .store import digest, encode

MAX_ARCHIVE_BLOCK = 65_536
ARCHIVE_LAYOUTS = ("coded", "replica")
HEX_BYTES = re.compile(r"(?:[0-9a-fA-F]{2})*")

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
CREATE TABLE IF NOT EXISTS coded_archives(
    archive TEXT PRIMARY KEY, event TEXT NOT NULL REFERENCES events(event),
    layout TEXT NOT NULL, node0 TEXT NOT NULL, node1 TEXT NOT NULL, node2 TEXT NOT NULL,
    block_x BLOB NOT NULL, block_y BLOB NOT NULL, parity BLOB NOT NULL,
    digest_x TEXT NOT NULL, digest_y TEXT NOT NULL, digest_p TEXT NOT NULL,
    source_digest TEXT NOT NULL, opened INTEGER NOT NULL, state TEXT NOT NULL, infeasible INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS archive_contract_lines(
    archive TEXT NOT NULL REFERENCES coded_archives(archive), line INTEGER NOT NULL,
    node TEXT NOT NULL, shard_digest TEXT NOT NULL,
    PRIMARY KEY(archive,line)
);
CREATE TABLE IF NOT EXISTS archive_repairs(
    repair TEXT PRIMARY KEY, archive TEXT NOT NULL REFERENCES coded_archives(archive),
    line INTEGER NOT NULL, opened INTEGER NOT NULL, state TEXT NOT NULL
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


# --- Coded byte archives: one event, two equal-length blocks, one durability/repair cycle ---

def _hex_block(value, name):
    if not isinstance(value, str) or not HEX_BYTES.fullmatch(value):
        raise Invalid(f"{name} must be even-length hexadecimal bytes")
    raw = bytes.fromhex(value)
    if not 1 <= len(raw) <= MAX_ARCHIVE_BLOCK:
        raise Invalid(f"{name} must contain between 1 and {MAX_ARCHIVE_BLOCK} bytes")
    return raw


def xor_bytes(left, right):
    """Standard-library-only XOR over equal-length blocks."""
    return bytes(a ^ b for a, b in zip(left, right))


def rebuild_pair(shards):
    """Given two distinct coded lines, rebuild the two data blocks by XOR.

    Lines 0/1 hold x and y; line 2 holds parity p = x XOR y. Any two lines
    determine the missing third and therefore both original blocks.
    """
    (line_a, bytes_a), (line_b, bytes_b) = sorted(shards.items())
    missing = ({0, 1, 2} - {line_a, line_b}).pop()
    rebuilt = xor_bytes(bytes_a, bytes_b)
    available = {line_a: bytes_a, line_b: bytes_b, missing: rebuilt}
    return available[0], available[1]


def _archive_row(db, archive):
    return row(db, "SELECT * FROM coded_archives WHERE archive=?", archive)


def _rebuild_holds(db, archive_row):
    """Prove single-node failure tolerance by actually rebuilding for each lost node."""
    shards = {0: bytes.fromhex(archive_row["block_x"]),
              1: bytes.fromhex(archive_row["block_y"]),
              2: bytes.fromhex(archive_row["parity"])}
    expected = {0: archive_row["digest_x"], 1: archive_row["digest_y"], 2: archive_row["digest_p"]}
    for lost in (0, 1, 2):
        surviving = {line: shards[line] for line in shards if line != lost}
        if digest(xor_bytes(*surviving.values())) != expected[lost]:
            return False
        block_x, block_y = rebuild_pair(surviving)
        if (digest(block_x), digest(block_y)) != (archive_row["digest_x"], archive_row["digest_y"]):
            return False
        if digest(block_x + block_y) != archive_row["source_digest"]:
            return False
    return True


def _valid_lines(db, archive):
    """Distinct contract lines holding a verified fragment on their bound node."""
    return db.execute("""SELECT line FROM archive_placements
                         WHERE archive=? AND valid=1 ORDER BY line""", (archive,)).fetchall()


def evaluate_durability(db, archive_row):
    """Rank is the number of distinct verified lines; duplicate receipts never raise it.

    Durability at this three-node capacity means every contract line is held, and
    the held bytes must actually rebuild the original under every single-node loss.
    """
    if archive_row["infeasible"]:
        return False
    lines = {r["line"] for r in _valid_lines(db, archive_row["archive"])}
    if lines != {0, 1, 2}:
        return False
    return _rebuild_holds(db, archive_row)


def archive_open(db, archive, event, at, layout, nodes, block_x, block_y):
    identity(archive)
    identity(event)
    integer(at, "at")
    pick(layout, "layout", ARCHIVE_LAYOUTS)
    if not isinstance(nodes, list) or len(nodes) != 3 or len(set(nodes)) != 3:
        raise Invalid("nodes must name three distinct contract nodes")
    nodes = [identity(node) for node in nodes]
    raw_x = _hex_block(block_x, "block_x")
    raw_y = _hex_block(block_y, "block_y")
    if len(raw_x) != len(raw_y):
        raise Invalid("the two archive blocks must have equal length")
    if row(db, "SELECT 1 FROM coded_archives WHERE archive=?", archive):
        raise Invalid("archive identity already recorded")
    evidence = row(db, "SELECT 1 FROM events WHERE event=?", event)
    if evidence is None:
        return result("archive_event_unknown", archive=archive)
    parity = xor_bytes(raw_x, raw_y)
    digest_x, digest_y = digest(raw_x), digest(raw_y)
    digest_p, source_digest = digest(parity), digest(raw_x + raw_y)
    # The full double-replica layout would need four placements to survive a node
    # loss with one block per node. It can be chosen, but never promised complete.
    infeasible = layout == "replica"
    db.execute("""INSERT INTO coded_archives
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'open',?)""",
               (archive, event, layout, nodes[0], nodes[1], nodes[2],
                raw_x.hex(), raw_y.hex(), parity.hex(),
                digest_x, digest_y, digest_p, source_digest, at, 1 if infeasible else 0))
    if not infeasible:
        lines = (
            (0, nodes[0], digest_x),
            (1, nodes[1], digest_y),
            (2, nodes[2], digest_p),
        )
        db.executemany("INSERT INTO archive_contract_lines VALUES(?,?,?,?)",
                       [(archive, line, node, shard_digest) for line, node, shard_digest in lines])
    return result("archive_opened", archive=archive, event=event, layout=layout, nodes=nodes,
                  block_bytes=len(raw_x), source_digest=source_digest,
                  shard_digests={0: digest_x, 1: digest_y, 2: digest_p},
                  state="infeasible" if infeasible else "open",
                  infeasible=infeasible)


def archive_verify(db, archive):
    identity(archive)
    archive_row = _archive_row(db, archive)
    if archive_row is None:
        return result("archive_unknown", archive=archive)
    if archive_row["infeasible"]:
        return result("archive_layout_infeasible", archive=archive, layout=archive_row["layout"],
                      state=archive_row["state"], rank=0, durable=False)
    lines = [r["line"] for r in _valid_lines(db, archive)]
    durable = evaluate_durability(db, archive_row)
    details = {"archive": archive, "state": archive_row["state"], "rank": len(lines),
               "verified_lines": lines, "durable": durable,
               "source_digest": archive_row["source_digest"]}
    if not durable and len(lines) >= 2:
        # Independently perform reconstruction from the surviving fragments.
        contract_shards = {0: bytes.fromhex(archive_row["block_x"]),
                           1: bytes.fromhex(archive_row["block_y"]),
                           2: bytes.fromhex(archive_row["parity"])}
        surviving = {r["line"]: contract_shards[r["line"]]
                     for r in db.execute("SELECT line FROM archive_placements WHERE archive=? AND valid=1",
                                         (archive,))}
        block_x, block_y = rebuild_pair(surviving)
        details["reconstructed_digest_x"] = digest(block_x)
        details["reconstructed_digest_y"] = digest(block_y)
        details["reconstruction_matches_contract"] = (
            digest(block_x) == archive_row["digest_x"]
            and digest(block_y) == archive_row["digest_y"]
        )
    return result(("archive_durable" if durable else "archive_rank_deficient"), **details)


def archive_lose(db, archive, at, node):
    identity(archive)
    identity(node)
    integer(at, "at")
    archive_row = _archive_row(db, archive)
    if archive_row is None:
        return result("archive_unknown", archive=archive)
    if archive_row["infeasible"]:
        return result("archive_layout_infeasible", archive=archive)
    if archive_row["state"] != "sealed":
        return result("repair_fenced", archive=archive, state=archive_row["state"])
    missing = row(
        db, """SELECT l.line AS line FROM archive_contract_lines l JOIN archive_placements p
               ON p.archive=l.archive AND p.line=l.line AND p.valid=1
               WHERE l.archive=? AND l.node=?""", archive, node)
    if missing is None:
        return result("repair_fenced", archive=archive, state=archive_row["state"], reason="no_valid_line")
    missing = missing["line"]
    # Open a repair obligation against the missing data. The original event is never
    # republished: its byte blocks already live inside this frozen archive.
    prior = row(db, "SELECT COUNT(*) AS n FROM archive_repairs WHERE archive=?", archive)["n"]
    repair_id = f"repair-{archive}-{missing}-{prior + 1}"
    db.execute("UPDATE coded_archives SET state='repairing' WHERE archive=?", (archive,))
    db.execute("UPDATE archive_placements SET valid=0 WHERE archive=? AND line=?", (archive, missing))
    db.execute("INSERT INTO archive_repairs VALUES(?,?,?,?,'open')",
               (repair_id, archive, missing, at))
    return result("repair_opened", repair=repair_id, archive=archive, line=missing, node=node,
                  event=archive_row["event"], state="repairing")
