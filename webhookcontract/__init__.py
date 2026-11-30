"""Synthetic endpoint contracts, delivery, and recovery."""
from . import acknowledgements, contracts, delivery, recovery
from .store import Ledger

GROUPS = ("contract", "delivery", "recovery")
SCHEMA = contracts.SCHEMA + delivery.SCHEMA + acknowledgements.SCHEMA + recovery.SCHEMA
OPERATIONS = {
    "register": ("contract", contracts.register), "subscribe": ("contract", contracts.subscribe),
    "revoke": ("contract", contracts.revoke), "publish": ("delivery", delivery.publish),
    "enqueue": ("delivery", delivery.enqueue), "batch": ("delivery", delivery.batch),
    "ack": ("delivery", acknowledgements.ack), "expire": ("delivery", acknowledgements.expire),
    "group_prepare": ("delivery", delivery.group_prepare),
    "group_commit": ("delivery", delivery.group_commit),
    "group_abort": ("delivery", delivery.group_abort),
    "group_publish": ("delivery", acknowledgements.group_publish),
    "group_read": ("delivery", acknowledgements.group_read),
    "backfill_open": ("recovery", recovery.backfill_open), "backfill_run": ("recovery", recovery.backfill_run),
    "redrive_open": ("recovery", recovery.redrive_open), "redrive_approve": ("recovery", recovery.redrive_approve),
}


def open_ledger(path):
    return Ledger(path, SCHEMA, OPERATIONS)
