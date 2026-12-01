"""Synthetic endpoint contracts, delivery, and recovery."""
from . import acknowledgements, contracts, delivery, recovery
from .store import Ledger

GROUPS = ("contract", "delivery", "recovery")
SCHEMA = contracts.SCHEMA + delivery.SCHEMA + acknowledgements.SCHEMA + recovery.SCHEMA
OPERATIONS = {
    "register": ("contract", contracts.register), "subscribe": ("contract", contracts.subscribe),
    "revoke": ("contract", contracts.revoke), "publish": ("delivery", delivery.publish),
    "produce": ("delivery", delivery.produce),
    "seal_source": ("delivery", delivery.seal_source),
    "handoff_source": ("delivery", delivery.handoff_source),
    "enqueue": ("delivery", delivery.enqueue), "batch": ("delivery", delivery.batch),
    "ack": ("delivery", acknowledgements.ack), "expire": ("delivery", acknowledgements.expire),
    "backfill_open": ("recovery", recovery.backfill_open), "backfill_run": ("recovery", recovery.backfill_run),
    "historical_open": ("recovery", recovery.historical_open),
    "window_check": ("recovery", recovery.window_check),
    "window_close": ("recovery", recovery.window_close),
    "resolve_breach": ("recovery", recovery.resolve_breach),
    "redrive_open": ("recovery", recovery.redrive_open), "redrive_approve": ("recovery", recovery.redrive_approve),
}


def open_ledger(path):
    return Ledger(path, SCHEMA, OPERATIONS)
