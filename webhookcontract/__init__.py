"""Synthetic endpoint contracts, delivery, and recovery."""
from . import acknowledgements, contracts, delivery, recovery
from .store import Ledger

GROUPS = ("contract", "delivery", "recovery")
SCHEMA = contracts.SCHEMA + delivery.SCHEMA + acknowledgements.SCHEMA + recovery.SCHEMA
OPERATIONS = {
    "register": ("contract", contracts.register), "subscribe": ("contract", contracts.subscribe),
    "revoke": ("contract", contracts.revoke), "publish": ("delivery", delivery.publish),
    "enqueue": ("delivery", delivery.enqueue), "batch": ("delivery", delivery.batch),
    "causal_bind": ("delivery", delivery.causal_bind),
    "ack": ("delivery", acknowledgements.ack), "expire": ("delivery", acknowledgements.expire),
    "backfill_open": ("recovery", recovery.backfill_open), "backfill_run": ("recovery", recovery.backfill_run),
    "redrive_open": ("recovery", recovery.redrive_open), "redrive_approve": ("recovery", recovery.redrive_approve),
    "branch_open": ("recovery", recovery.branch_open), "branch_confirm": ("recovery", recovery.branch_confirm),
    "stop_write": ("recovery", recovery.stop_write), "snapshot_install": ("recovery", recovery.snapshot_install),
}


def open_ledger(path):
    return Ledger(path, SCHEMA, OPERATIONS)
