#!/usr/bin/env python3
"""
KitchenConnect Executable Proof of Concept (POC)
Aligned with Sections 9 and 15.4 of the KitchenConnect Master Architecture Design Document.

Zero-dependency Python 3 Standard Library + SQLite 3 backend running on http://localhost:8000.
Modules map 1:1 to target production microservices:
  1. normalize_platform_payload() -> Integration Layer (Edge Adapters A/B/C + RA 10173 PII Stripper)
  2. ingest_order()               -> Order Aggregation + Station Routing Services
  3. update_task_status()         -> Station Routing Service (Queue & UTC Timers)
  4. verify_handoff()             -> Order Workflow Service (Digital Handoff Gate BR-04)
  5. process_outbound_queue()     -> Outbound Sync Worker + Exponential Backoff + DLQ
  6. GET /api/v1/state            -> Kong JWT Claims + PostgreSQL RLS Isolation (BR-13)
  7. run_poc_test_case()          -> Automated Verification Runner (TC-01 through TC-11)
"""

from __future__ import annotations

import copy
import json
import math
import mimetypes
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
SPECS_DIR = BASE_DIR / "specs"
DB_PATH = BASE_DIR / "kitchenconnect_poc.db"
HOST = "0.0.0.0"
PORT = 8000

# Thread synchronization for DB writes, idempotency edge cache, and runtime toggles
_STATE_LOCK = threading.RLock()
_EDGE_IDEMPOTENCY_CACHE: set[tuple[str, str]] = set()
_RUNTIME_STATE: dict[str, Any] = {
    "partner_outage": False,
    "kds_online": True,
}

# RA 10173 (Data Privacy Act of 2012) customer PII keys stripped at edge adapter (BR-14)
PII_FIELD_NAMES = {
    "customer",
    "buyer",
    "recipient",
    "fullname",
    "full_name",
    "customername",
    "customer_name",
    "name",
    "phonenumber",
    "phone_number",
    "phone",
    "recipient_phone",
    "recipient_name",
    "contact",
    "deliveryaddress",
    "delivery_address",
    "dropoff_address",
    "streetaddress",
    "street_address",
    "address",
    "email",
}

CHANNEL_ALIASES = {
    "platforma": "PlatformA",
    "platform_a": "PlatformA",
    "platform-a": "PlatformA",
    "platformb": "PlatformB",
    "platform_b": "PlatformB",
    "platform-b": "PlatformB",
    "platformc": "PlatformC",
    "platform_c": "PlatformC",
    "platform-c": "PlatformC",
}


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with Z suffix (BR-06)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def get_db() -> sqlite3.Connection:
    """Create a SQLite connection with foreign keys enabled."""
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(reset_all: bool = False) -> None:
    """Create the normalized SQLite schema, reporting view, and seed master data."""
    with _STATE_LOCK:
        if reset_all and DB_PATH.exists():
            # Clear transactional data cleanly without removing DB file if open
            pass

        conn = get_db()
        try:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.executescript(
                """
                -- 1. Virtual Brands
                CREATE TABLE IF NOT EXISTS brand (
                    brand_id TEXT PRIMARY KEY,
                    brand_code TEXT NOT NULL UNIQUE,
                    brand_name TEXT NOT NULL,
                    cuisine_type TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    created_at TEXT NOT NULL
                );

                -- 2. Delivery Channels
                CREATE TABLE IF NOT EXISTS delivery_channel (
                    channel_id TEXT PRIMARY KEY,
                    channel_code TEXT NOT NULL UNIQUE,
                    channel_name TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 1
                );

                -- 3. Brand-to-Channel Store Mapping
                CREATE TABLE IF NOT EXISTS brand_channel (
                    brand_channel_id TEXT PRIMARY KEY,
                    brand_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    external_store_id TEXT NOT NULL UNIQUE,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    FOREIGN KEY (brand_id) REFERENCES brand(brand_id),
                    FOREIGN KEY (channel_id) REFERENCES delivery_channel(channel_id)
                );

                -- 4. Kitchen Stations
                CREATE TABLE IF NOT EXISTS station (
                    station_id TEXT PRIMARY KEY,
                    station_name TEXT NOT NULL UNIQUE,
                    display_order INTEGER NOT NULL
                );

                -- 5. Structured Menu Catalog
                CREATE TABLE IF NOT EXISTS menu_item (
                    menu_item_id TEXT PRIMARY KEY,
                    brand_id TEXT NOT NULL,
                    station_id TEXT NOT NULL,
                    sku TEXT NOT NULL UNIQUE,
                    item_name TEXT NOT NULL,
                    price REAL NOT NULL,
                    modifiers_json TEXT NOT NULL DEFAULT '[]',
                    allergens_json TEXT NOT NULL DEFAULT '[]',
                    is_available INTEGER NOT NULL DEFAULT 1,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (brand_id) REFERENCES brand(brand_id),
                    FOREIGN KEY (station_id) REFERENCES station(station_id)
                );

                -- 6. Customer Orders (System of Record — ZERO Customer PII columns per BR-14)
                CREATE TABLE IF NOT EXISTS customer_order (
                    order_id TEXT PRIMARY KEY,
                    brand_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    external_order_ref TEXT NOT NULL,
                    pickup_code TEXT NOT NULL,
                    status TEXT NOT NULL,
                    priority TEXT NOT NULL DEFAULT 'NORMAL',
                    total_amount REAL NOT NULL,
                    schema_version TEXT NOT NULL DEFAULT '1.0.0',
                    received_at TEXT NOT NULL,
                    ready_at TEXT,
                    cancelled_at TEXT,
                    FOREIGN KEY (brand_id) REFERENCES brand(brand_id),
                    FOREIGN KEY (channel_id) REFERENCES delivery_channel(channel_id),
                    UNIQUE (channel_id, external_order_ref)
                );

                -- 7. Station Prep Queue Tasks
                CREATE TABLE IF NOT EXISTS station_task (
                    task_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    station_id TEXT NOT NULL,
                    station_name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    priority TEXT NOT NULL DEFAULT 'NORMAL',
                    received_at TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    FOREIGN KEY (order_id) REFERENCES customer_order(order_id) ON DELETE CASCADE,
                    FOREIGN KEY (station_id) REFERENCES station(station_id)
                );

                -- 8. Order Line Items (Structured catalog references, modifiers & allergens)
                CREATE TABLE IF NOT EXISTS order_item (
                    order_item_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    menu_item_id TEXT NOT NULL,
                    station_task_id TEXT NOT NULL,
                    sku TEXT NOT NULL,
                    item_name TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    unit_price REAL NOT NULL,
                    modifiers_json TEXT NOT NULL DEFAULT '[]',
                    allergens_json TEXT NOT NULL DEFAULT '[]',
                    FOREIGN KEY (order_id) REFERENCES customer_order(order_id) ON DELETE CASCADE,
                    FOREIGN KEY (menu_item_id) REFERENCES menu_item(menu_item_id),
                    FOREIGN KEY (station_task_id) REFERENCES station_task(task_id) ON DELETE CASCADE
                );

                -- 9. Immutable Order Status Audit Trail (BR-04, BR-15)
                CREATE TABLE IF NOT EXISTS order_status_event (
                    event_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    actor_user_id TEXT NOT NULL,
                    actor_role TEXT NOT NULL,
                    status TEXT NOT NULL,
                    details TEXT,
                    occurred_at TEXT NOT NULL,
                    FOREIGN KEY (order_id) REFERENCES customer_order(order_id) ON DELETE CASCADE
                );

                -- 10. Dispatcher Exception Queue (Unmapped Store IDs / Unknown SKUs - BR-03, BR-08)
                CREATE TABLE IF NOT EXISTS exception_queue (
                    exception_id TEXT PRIMARY KEY,
                    channel_code TEXT NOT NULL,
                    external_order_ref TEXT,
                    reason_code TEXT NOT NULL,
                    error_message TEXT NOT NULL,
                    sanitized_payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'OPEN',
                    created_at TEXT NOT NULL
                );

                -- Operational Outbound Sync Queue + Dead-Letter Queue + Wastage Log (H5, BR-07)
                CREATE TABLE IF NOT EXISTS outbound_queue (
                    outbound_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    channel_code TEXT NOT NULL,
                    external_order_ref TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 3,
                    last_error TEXT,
                    backoff_trace_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    delivered_at TEXT,
                    FOREIGN KEY (order_id) REFERENCES customer_order(order_id) ON DELETE CASCADE,
                    FOREIGN KEY (channel_id) REFERENCES delivery_channel(channel_id)
                );

                CREATE TABLE IF NOT EXISTS dead_letter_queue (
                    dlq_id TEXT PRIMARY KEY,
                    outbound_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    channel_code TEXT NOT NULL,
                    external_order_ref TEXT NOT NULL,
                    severity TEXT NOT NULL DEFAULT 'CRITICAL',
                    attempts INTEGER NOT NULL,
                    error_message TEXT NOT NULL,
                    backoff_trace_json TEXT NOT NULL DEFAULT '[]',
                    resolved INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (order_id) REFERENCES customer_order(order_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS wastage_log (
                    wastage_id TEXT PRIMARY KEY,
                    station_id TEXT NOT NULL,
                    station_name TEXT NOT NULL,
                    brand_id TEXT,
                    logged_by TEXT NOT NULL,
                    ingredient TEXT NOT NULL,
                    quantity REAL NOT NULL,
                    unit TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    logged_at TEXT NOT NULL,
                    FOREIGN KEY (station_id) REFERENCES station(station_id),
                    FOREIGN KEY (brand_id) REFERENCES brand(brand_id)
                );

                -- Computed Reporting View (daily_brand_sales)
                CREATE VIEW IF NOT EXISTS daily_brand_sales AS
                SELECT
                    b.brand_id,
                    b.brand_name,
                    substr(COALESCE(o.received_at, ''), 1, 10) AS sales_date,
                    COUNT(o.order_id) AS total_orders,
                    ROUND(COALESCE(SUM(CASE WHEN o.status NOT IN ('CANCELLED', 'REFUNDED') THEN o.total_amount ELSE 0 END), 0), 2) AS gross_sales_php,
                    SUM(CASE WHEN o.status = 'READY' THEN 1 ELSE 0 END) AS ready_orders,
                    SUM(CASE WHEN o.status IN ('CANCELLED', 'REFUNDED') THEN 1 ELSE 0 END) AS cancelled_refunded_count
                FROM brand b
                LEFT JOIN customer_order o ON o.brand_id = b.brand_id
                GROUP BY b.brand_id, b.brand_name, substr(COALESCE(o.received_at, ''), 1, 10);
                """
            )
            seed_master_data(conn)
            conn.commit()
        finally:
            conn.close()


def seed_master_data(conn: sqlite3.Connection) -> None:
    """Seed 2 virtual brands, 3 delivery channels, 4 stations, and 5 structured catalog items."""
    now = utc_now_iso()

    brands = [
        ("brand-a", "BRAND_A", "Brand A — Flame & Grill", "Burgers & American Grill", "ACTIVE", now),
        ("brand-b", "BRAND_B", "Brand B — Crisp & Bowl", "Peri Chicken & Rice Bowls", "ACTIVE", now),
    ]
    conn.executemany(
        """
        INSERT OR IGNORE INTO brand (brand_id, brand_code, brand_name, cuisine_type, status, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        brands,
    )

    channels = [
        ("ch-platform-a", "PlatformA", "Platform A (GrabFood-Style)", 1),
        ("ch-platform-b", "PlatformB", "Platform B (Foodpanda-Style)", 1),
        ("ch-platform-c", "PlatformC", "Platform C (Direct/Lalamove-Style)", 1),
    ]
    conn.executemany(
        """
        INSERT OR IGNORE INTO delivery_channel (channel_id, channel_code, channel_name, is_active)
        VALUES (?, ?, ?, ?)
        """,
        channels,
    )

    brand_channels = [
        ("bc-a-pa", "brand-a", "ch-platform-a", "STORE_A_PA", 1),
        ("bc-a-pb", "brand-a", "ch-platform-b", "STORE_A_PB", 1),
        ("bc-a-pc", "brand-a", "ch-platform-c", "STORE_A_PC", 1),
        ("bc-b-pa", "brand-b", "ch-platform-a", "STORE_B_PA", 1),
        ("bc-b-pb", "brand-b", "ch-platform-b", "STORE_B_PB", 1),
        ("bc-b-pc", "brand-b", "ch-platform-c", "STORE_B_PC", 1),
    ]
    conn.executemany(
        """
        INSERT OR IGNORE INTO brand_channel (brand_channel_id, brand_id, channel_id, external_store_id, is_active)
        VALUES (?, ?, ?, ?, ?)
        """,
        brand_channels,
    )

    stations = [
        ("st-grill", "GRILL", 1),
        ("st-fryer", "FRYER", 2),
        ("st-assembly", "ASSEMBLY", 3),
        ("st-packaging", "PACKAGING", 4),
    ]
    conn.executemany(
        """
        INSERT OR IGNORE INTO station (station_id, station_name, display_order)
        VALUES (?, ?, ?)
        """,
        stations,
    )

    menu_items = [
        (
            "mi-a-grill",
            "brand-a",
            "st-grill",
            "SKU-A-GRILL",
            "Charred Beef Burger",
            250.00,
            json.dumps(["EXTRA_CHEESE", "NO_ONIONS", "WELL_DONE"]),
            json.dumps(["DAIRY", "GLUTEN"]),
            1,
            now,
        ),
        (
            "mi-a-fryer",
            "brand-a",
            "st-fryer",
            "SKU-A-FRYER",
            "Golden Crispy Fries",
            120.00,
            json.dumps(["EXTRA_SALT", "TRUFFLE_DUST", "NO_SALT"]),
            json.dumps(["SOY"]),
            1,
            now,
        ),
        (
            "mi-a-assembly",
            "brand-a",
            "st-assembly",
            "SKU-A-ASSEMBLY",
            "Garden Slaw Wrap",
            160.00,
            json.dumps(["SAUCE_ON_SIDE", "NO_MAYO"]),
            json.dumps(["EGG", "SESAME"]),
            1,
            now,
        ),
        (
            "mi-b-grill",
            "brand-b",
            "st-grill",
            "SKU-B-GRILL",
            "Spicy Peri Chicken",
            280.00,
            json.dumps(["EXTRA_SPICY", "CHARRED"]),
            json.dumps(["GARLIC"]),
            1,
            now,
        ),
        (
            "mi-b-pack",
            "brand-b",
            "st-packaging",
            "SKU-B-PACK",
            "Combo Bento Seal Pack",
            95.00,
            json.dumps(["NO_CUTLERY", "ECO_BAG"]),
            json.dumps(["PEANUTS"]),
            1,
            now,
        ),
    ]
    conn.executemany(
        """
        INSERT OR IGNORE INTO menu_item (
            menu_item_id, brand_id, station_id, sku, item_name, price,
            modifiers_json, allergens_json, is_available, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        menu_items,
    )


def reset_transactional_db() -> dict[str, Any]:
    """Clear all transactional/queue tables while preserving seeded master catalog."""
    with _STATE_LOCK:
        _EDGE_IDEMPOTENCY_CACHE.clear()
        _RUNTIME_STATE["partner_outage"] = False
        _RUNTIME_STATE["kds_online"] = True
        conn = get_db()
        try:
            conn.executescript(
                """
                DELETE FROM order_item;
                DELETE FROM order_status_event;
                DELETE FROM dead_letter_queue;
                DELETE FROM outbound_queue;
                DELETE FROM station_task;
                DELETE FROM customer_order;
                DELETE FROM exception_queue;
                DELETE FROM wastage_log;
                """
            )
            seed_master_data(conn)
            conn.commit()
            counts = get_db_counts(conn)
        finally:
            conn.close()
    return {"status": "reset_complete", "counts": counts}


def get_db_counts(conn: sqlite3.Connection) -> dict[str, int]:
    """Return row counts across core tables."""
    tables = [
        "brand",
        "delivery_channel",
        "brand_channel",
        "station",
        "menu_item",
        "customer_order",
        "order_item",
        "station_task",
        "order_status_event",
        "exception_queue",
        "outbound_queue",
        "dead_letter_queue",
        "wastage_log",
    ]
    counts: dict[str, int] = {}
    for tbl in tables:
        row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {tbl}").fetchone()
        counts[tbl] = int(row["cnt"]) if row else 0
    return counts


def resolve_channel_code(raw_code: str) -> str:
    """Normalize partner channel code aliases to canonical channel codes."""
    key = (raw_code or "").strip().lower()
    if key in CHANNEL_ALIASES:
        return CHANNEL_ALIASES[key]
    if raw_code in ("PlatformA", "PlatformB", "PlatformC"):
        return raw_code
    raise ValueError(f"Unsupported delivery channel code: {raw_code}")


def strip_customer_pii(data: Any, prefix: str = "") -> tuple[Any, list[str]]:
    """
    Recursively remove customer PII fields at the edge in compliance with RA 10173 (BR-14).
    Returns (sanitized_copy, stripped_field_paths).
    """
    stripped: list[str] = []
    if isinstance(data, dict):
        cleaned: dict[str, Any] = {}
        for k, v in data.items():
            path = f"{prefix}.{k}" if prefix else str(k)
            if str(k).lower() in PII_FIELD_NAMES:
                if isinstance(v, dict):
                    for sub_k in v.keys():
                        stripped.append(f"{path}.{sub_k}")
                    if not v:
                        stripped.append(path)
                else:
                    stripped.append(path)
                continue
            sub_clean, sub_stripped = strip_customer_pii(v, path)
            cleaned[k] = sub_clean
            stripped.extend(sub_stripped)
        return cleaned, stripped
    if isinstance(data, list):
        cleaned_list = []
        for idx, item in enumerate(data):
            sub_clean, sub_stripped = strip_customer_pii(item, f"{prefix}[{idx}]")
            cleaned_list.append(sub_clean)
            stripped.extend(sub_stripped)
        return cleaned_list, stripped
    return copy.deepcopy(data), stripped


# ==============================================================================
# MODULE 1: normalize_platform_payload() — Edge Adapters A/B/C + PII Stripper
# ==============================================================================
def normalize_platform_payload(channel_code: str, raw_payload: dict[str, Any]) -> dict[str, Any]:
    """
    Translate distinct Platform A, Platform B, and Platform C JSON schemas into one
    CanonicalOrder (schemaVersion 1.0.0) while stripping customer name, phone, and
    address at the edge (BR-01, BR-03, BR-14).
    """
    canonical_channel = resolve_channel_code(channel_code)
    sanitized_payload, stripped_fields = strip_customer_pii(raw_payload)

    normalized_items: list[dict[str, Any]] = []

    if canonical_channel == "PlatformA":
        ext_ref = str(sanitized_payload.get("orderId") or "").strip()
        ext_store = str(sanitized_payload.get("merchantStoreId") or "").strip()
        pickup_code = str(sanitized_payload.get("shortCode") or "").strip()
        raw_priority = str(sanitized_payload.get("priority") or "NORMAL").upper()
        priority = "RUSH" if raw_priority == "RUSH" else "NORMAL"
        for line in sanitized_payload.get("cartItems", []):
            normalized_items.append(
                {
                    "sku": str(line.get("skuCode") or "").strip(),
                    "quantity": max(1, int(line.get("qty", 1))),
                    "modifiers": sorted([str(m).strip().upper() for m in (line.get("modifiers") or []) if str(m).strip()]),
                    "allergens": sorted([str(a).strip().upper() for a in (line.get("allergenFlags") or []) if str(a).strip()]),
                }
            )

    elif canonical_channel == "PlatformB":
        ext_ref = str(sanitized_payload.get("external_ref") or "").strip()
        ext_store = str(sanitized_payload.get("vendor_code") or "").strip()
        pickup_code = str(sanitized_payload.get("pickup_pin") or "").strip()
        priority = "RUSH" if bool(sanitized_payload.get("rush")) else "NORMAL"
        for line in sanitized_payload.get("line_items", []):
            normalized_items.append(
                {
                    "sku": str(line.get("product_sku") or "").strip(),
                    "quantity": max(1, int(line.get("count", 1))),
                    "modifiers": sorted([str(m).strip().upper() for m in (line.get("options") or []) if str(m).strip()]),
                    "allergens": sorted([str(a).strip().upper() for a in (line.get("allergens") or []) if str(a).strip()]),
                }
            )

    elif canonical_channel == "PlatformC":
        meta = sanitized_payload.get("meta") if isinstance(sanitized_payload.get("meta"), dict) else {}
        ext_ref = str(meta.get("reference") or sanitized_payload.get("reference") or "").strip()
        ext_store = str(meta.get("outletCode") or sanitized_payload.get("outletCode") or "").strip()
        pickup_code = str(meta.get("token") or sanitized_payload.get("token") or "").strip()
        priority = "RUSH" if bool(meta.get("isRush", sanitized_payload.get("isRush", False))) else "NORMAL"
        for line in sanitized_payload.get("orderLines", []):
            normalized_items.append(
                {
                    "sku": str(line.get("itemId") or "").strip(),
                    "quantity": max(1, int(line.get("quantity", 1))),
                    "modifiers": sorted([str(m).strip().upper() for m in (line.get("selectedModifiers") or []) if str(m).strip()]),
                    "allergens": sorted([str(a).strip().upper() for a in (line.get("dietaryAllergens") or []) if str(a).strip()]),
                }
            )
    else:
        raise ValueError(f"Unsupported channel: {canonical_channel}")

    if not ext_ref:
        raise ValueError("Missing external order reference after edge normalization.")
    if not pickup_code:
        pickup_code = f"KC-{uuid.uuid4().hex[:4].upper()}"

    return {
        "schemaVersion": "1.0.0",
        "channelCode": canonical_channel,
        "externalOrderRef": ext_ref,
        "externalStoreId": ext_store,
        "pickupCode": pickup_code,
        "priority": priority,
        "receivedAt": utc_now_iso(),
        "items": normalized_items,
        "_edgeTelemetry": {
            "piiStripped": True,
            "strippedFields": stripped_fields,
            "sanitizedPayload": sanitized_payload,
        },
    }


def _public_canonical_order(canonical: dict[str, Any]) -> dict[str, Any]:
    """Return CanonicalOrder without internal telemetry wrapper."""
    return {k: v for k, v in canonical.items() if not k.startswith("_")}


# ==============================================================================
# MODULE 2: ingest_order() — Deduplication, Exception Quarantine & Task Routing
# ==============================================================================
def ingest_order(
    channel_code: str,
    raw_payload: dict[str, Any],
    actor_user_id: str = "system-webhook",
) -> tuple[int, dict[str, Any]]:
    """
    Enforce two-layer deduplication (BR-02), quarantine unknown stores/SKUs (BR-03),
    persist valid orders with zero customer PII (BR-14), and split into station_task rows
    with UTC timestamps (BR-05, BR-06).
    """
    canonical = normalize_platform_payload(channel_code, raw_payload)
    edge_info = canonical.get("_edgeTelemetry", {})
    clean_canonical = _public_canonical_order(canonical)
    canonical_channel = canonical["channelCode"]
    ext_ref = canonical["externalOrderRef"]
    ext_store = canonical["externalStoreId"]

    with _STATE_LOCK:
        conn = get_db()
        try:
            ch_row = conn.execute(
                "SELECT channel_id, channel_code FROM delivery_channel WHERE channel_code = ? AND is_active = 1",
                (canonical_channel,),
            ).fetchone()
            if not ch_row:
                return HTTPStatus.BAD_REQUEST, {"error": "UNKNOWN_CHANNEL", "channelCode": canonical_channel}
            channel_id = ch_row["channel_id"]

            # Layer 1: In-memory edge cache deduplication (BR-02, ADR-07)
            dedup_key = (channel_id, ext_ref)
            if dedup_key in _EDGE_IDEMPOTENCY_CACHE:
                return HTTPStatus.OK, {
                    "status": "duplicate_ignored",
                    "dedupLayer": "L1_EDGE_CACHE",
                    "channelCode": canonical_channel,
                    "externalOrderRef": ext_ref,
                    "piiStripped": True,
                    "strippedFields": edge_info.get("strippedFields", []),
                }

            # Store ID lookup (BR-01, BR-03)
            bc_row = conn.execute(
                """
                SELECT bc.brand_id, b.brand_name
                FROM brand_channel bc
                JOIN brand b ON b.brand_id = bc.brand_id
                WHERE bc.external_store_id = ? AND bc.channel_id = ? AND bc.is_active = 1
                """,
                (ext_store, channel_id),
            ).fetchone()

            if not bc_row:
                exc_id = f"exc-{uuid.uuid4().hex[:12]}"
                now = utc_now_iso()
                conn.execute(
                    """
                    INSERT INTO exception_queue (
                        exception_id, channel_code, external_order_ref, reason_code,
                        error_message, sanitized_payload_json, status, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, 'OPEN', ?)
                    """,
                    (
                        exc_id,
                        canonical_channel,
                        ext_ref,
                        "UNKNOWN_STORE_ID",
                        f"Unmapped external_store_id '{ext_store}' on {canonical_channel} quarantined (BR-03).",
                        json.dumps(clean_canonical),
                        now,
                    ),
                )
                conn.commit()
                return HTTPStatus.ACCEPTED, {
                    "status": "quarantined",
                    "exceptionId": exc_id,
                    "reasonCode": "UNKNOWN_STORE_ID",
                    "externalStoreId": ext_store,
                    "channelCode": canonical_channel,
                    "externalOrderRef": ext_ref,
                    "piiStripped": True,
                    "strippedFields": edge_info.get("strippedFields", []),
                }

            brand_id = bc_row["brand_id"]

            # Catalog SKU validation (BR-03: structured catalog fields only, never free text)
            items = canonical["items"]
            if not items:
                exc_id = f"exc-{uuid.uuid4().hex[:12]}"
                conn.execute(
                    """
                    INSERT INTO exception_queue (
                        exception_id, channel_code, external_order_ref, reason_code,
                        error_message, sanitized_payload_json, status, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, 'OPEN', ?)
                    """,
                    (
                        exc_id,
                        canonical_channel,
                        ext_ref,
                        "EMPTY_ORDER_ITEMS",
                        "Order contained zero line items and was quarantined.",
                        json.dumps(clean_canonical),
                        utc_now_iso(),
                    ),
                )
                conn.commit()
                return HTTPStatus.ACCEPTED, {
                    "status": "quarantined",
                    "exceptionId": exc_id,
                    "reasonCode": "EMPTY_ORDER_ITEMS",
                }

            resolved_lines: list[dict[str, Any]] = []
            unknown_skus: list[str] = []
            for item in items:
                mi_row = conn.execute(
                    """
                    SELECT m.menu_item_id, m.brand_id, m.station_id, s.station_name,
                           m.sku, m.item_name, m.price, m.is_available
                    FROM menu_item m
                    JOIN station s ON s.station_id = m.station_id
                    WHERE m.sku = ? AND m.brand_id = ?
                    """,
                    (item["sku"], brand_id),
                ).fetchone()
                if not mi_row or not mi_row["is_available"]:
                    unknown_skus.append(item["sku"])
                else:
                    resolved_lines.append(
                        {
                            "menu_item_id": mi_row["menu_item_id"],
                            "station_id": mi_row["station_id"],
                            "station_name": mi_row["station_name"],
                            "sku": mi_row["sku"],
                            "item_name": mi_row["item_name"],
                            "unit_price": float(mi_row["price"]),
                            "quantity": item["quantity"],
                            "modifiers": item["modifiers"],
                            "allergens": item["allergens"],
                        }
                    )

            if unknown_skus:
                exc_id = f"exc-{uuid.uuid4().hex[:12]}"
                conn.execute(
                    """
                    INSERT INTO exception_queue (
                        exception_id, channel_code, external_order_ref, reason_code,
                        error_message, sanitized_payload_json, status, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, 'OPEN', ?)
                    """,
                    (
                        exc_id,
                        canonical_channel,
                        ext_ref,
                        "UNKNOWN_SKU",
                        f"Unmapped or unavailable SKU(s) {unknown_skus} for {brand_id} quarantined (BR-03).",
                        json.dumps(clean_canonical),
                        utc_now_iso(),
                    ),
                )
                conn.commit()
                return HTTPStatus.ACCEPTED, {
                    "status": "quarantined",
                    "exceptionId": exc_id,
                    "reasonCode": "UNKNOWN_SKU",
                    "unknownSkus": unknown_skus,
                    "channelCode": canonical_channel,
                    "externalOrderRef": ext_ref,
                    "piiStripped": True,
                    "strippedFields": edge_info.get("strippedFields", []),
                }

            # Layer 2: ACID SQLite UNIQUE (channel_id, external_order_ref) deduplication (BR-02)
            order_id = f"ord-{uuid.uuid4().hex[:12]}"
            now = canonical["receivedAt"]
            total_amount = round(sum(line["unit_price"] * line["quantity"] for line in resolved_lines), 2)

            try:
                conn.execute(
                    """
                    INSERT INTO customer_order (
                        order_id, brand_id, channel_id, external_order_ref, pickup_code,
                        status, priority, total_amount, schema_version, received_at
                    )
                    VALUES (?, ?, ?, ?, ?, 'ROUTED', ?, ?, ?, ?)
                    """,
                    (
                        order_id,
                        brand_id,
                        channel_id,
                        ext_ref,
                        canonical["pickupCode"],
                        canonical["priority"],
                        total_amount,
                        canonical["schemaVersion"],
                        now,
                    ),
                )
            except sqlite3.IntegrityError:
                conn.rollback()
                _EDGE_IDEMPOTENCY_CACHE.add(dedup_key)
                return HTTPStatus.OK, {
                    "status": "duplicate_ignored",
                    "dedupLayer": "L2_DB_UNIQUE_CONSTRAINT",
                    "channelCode": canonical_channel,
                    "externalOrderRef": ext_ref,
                    "piiStripped": True,
                    "strippedFields": edge_info.get("strippedFields", []),
                }

            # Split items into station_task rows (1 task per station needed by the order)
            station_tasks_map: dict[str, dict[str, Any]] = {}
            for line in resolved_lines:
                st_id = line["station_id"]
                if st_id not in station_tasks_map:
                    task_id = f"tsk-{uuid.uuid4().hex[:12]}"
                    task_ts = utc_now_iso()
                    conn.execute(
                        """
                        INSERT INTO station_task (
                            task_id, order_id, station_id, station_name, status, priority, received_at
                        )
                        VALUES (?, ?, ?, ?, 'PENDING', ?, ?)
                        """,
                        (task_id, order_id, st_id, line["station_name"], canonical["priority"], task_ts),
                    )
                    station_tasks_map[st_id] = {
                        "taskId": task_id,
                        "stationId": st_id,
                        "stationName": line["station_name"],
                        "status": "PENDING",
                        "receivedAt": task_ts,
                    }

                conn.execute(
                    """
                    INSERT INTO order_item (
                        order_item_id, order_id, menu_item_id, station_task_id,
                        sku, item_name, quantity, unit_price, modifiers_json, allergens_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"itm-{uuid.uuid4().hex[:12]}",
                        order_id,
                        line["menu_item_id"],
                        station_tasks_map[st_id]["taskId"],
                        line["sku"],
                        line["item_name"],
                        line["quantity"],
                        line["unit_price"],
                        json.dumps(line["modifiers"]),
                        json.dumps(line["allergens"]),
                    ),
                )

            # Immutable audit trail events (RECEIVED -> ROUTED)
            conn.execute(
                """
                INSERT INTO order_status_event (event_id, order_id, actor_user_id, actor_role, status, details, occurred_at)
                VALUES (?, ?, ?, 'SYSTEM', 'RECEIVED', ?, ?)
                """,
                (
                    f"evt-{uuid.uuid4().hex[:12]}",
                    order_id,
                    actor_user_id,
                    f"Ingested from {canonical_channel} ({ext_ref}); customer PII stripped at edge.",
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO order_status_event (event_id, order_id, actor_user_id, actor_role, status, details, occurred_at)
                VALUES (?, ?, ?, 'SYSTEM', 'ROUTED', ?, ?)
                """,
                (
                    f"evt-{uuid.uuid4().hex[:12]}",
                    order_id,
                    actor_user_id,
                    f"Routed across {len(station_tasks_map)} station(s): {[t['stationName'] for t in station_tasks_map.values()]}",
                    utc_now_iso(),
                ),
            )

            conn.commit()
            _EDGE_IDEMPOTENCY_CACHE.add(dedup_key)

            return HTTPStatus.CREATED, {
                "status": "ROUTED",
                "orderId": order_id,
                "brandId": brand_id,
                "channelCode": canonical_channel,
                "externalOrderRef": ext_ref,
                "pickupCode": canonical["pickupCode"],
                "totalAmount": total_amount,
                "tasksCreated": list(station_tasks_map.values()),
                "canonicalOrder": clean_canonical,
                "piiStripped": True,
                "strippedFields": edge_info.get("strippedFields", []),
            }
        finally:
            conn.close()


# ==============================================================================
# MODULE 3: update_task_status() — Station Prep Queue & UTC Timestamps
# ==============================================================================
def update_task_status(
    task_id: str,
    new_status: str,
    actor_user_id: str = "line-cook",
    actor_role: str = "LINE_COOK",
) -> tuple[int, dict[str, Any]]:
    """
    Transition a station task PENDING -> IN_PROGRESS -> DONE while logging UTC
    started_at and completed_at timestamps (BR-05, BR-06).
    """
    target_status = (new_status or "").strip().upper()
    if target_status not in ("IN_PROGRESS", "DONE"):
        return HTTPStatus.BAD_REQUEST, {
            "error": "INVALID_TARGET_STATUS",
            "message": "Allowed transitions: PENDING -> IN_PROGRESS -> DONE.",
        }

    with _STATE_LOCK:
        conn = get_db()
        try:
            task = conn.execute(
                "SELECT * FROM station_task WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if not task:
                return HTTPStatus.NOT_FOUND, {"error": "TASK_NOT_FOUND", "taskId": task_id}

            current_status = task["status"]
            order_id = task["order_id"]
            now = utc_now_iso()

            if target_status == "IN_PROGRESS":
                if current_status != "PENDING":
                    return HTTPStatus.CONFLICT, {
                        "error": "INVALID_TASK_TRANSITION",
                        "message": f"Cannot transition task from {current_status} to IN_PROGRESS.",
                    }
                conn.execute(
                    "UPDATE station_task SET status = 'IN_PROGRESS', started_at = ? WHERE task_id = ?",
                    (now, task_id),
                )
                order_row = conn.execute("SELECT status FROM customer_order WHERE order_id = ?", (order_id,)).fetchone()
                if order_row and order_row["status"] in ("RECEIVED", "ROUTED"):
                    conn.execute(
                        "UPDATE customer_order SET status = 'IN_PREPARATION' WHERE order_id = ?",
                        (order_id,),
                    )
                    conn.execute(
                        """
                        INSERT INTO order_status_event (event_id, order_id, actor_user_id, actor_role, status, details, occurred_at)
                        VALUES (?, ?, ?, ?, 'IN_PREPARATION', ?, ?)
                        """,
                        (
                            f"evt-{uuid.uuid4().hex[:12]}",
                            order_id,
                            actor_user_id,
                            actor_role,
                            f"Station {task['station_name']} started prep.",
                            now,
                        ),
                    )

            elif target_status == "DONE":
                if current_status != "IN_PROGRESS":
                    return HTTPStatus.CONFLICT, {
                        "error": "INVALID_TASK_TRANSITION",
                        "message": f"Task must be IN_PROGRESS before DONE (current: {current_status}).",
                    }
                conn.execute(
                    "UPDATE station_task SET status = 'DONE', completed_at = ? WHERE task_id = ?",
                    (now, task_id),
                )
                remaining = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM station_task WHERE order_id = ? AND status != 'DONE'",
                    (order_id,),
                ).fetchone()
                if remaining and int(remaining["cnt"]) == 0:
                    conn.execute(
                        "UPDATE customer_order SET status = 'PACKED' WHERE order_id = ? AND status NOT IN ('READY', 'PICKED_UP')",
                        (order_id,),
                    )
                    conn.execute(
                        """
                        INSERT INTO order_status_event (event_id, order_id, actor_user_id, actor_role, status, details, occurred_at)
                        VALUES (?, ?, ?, ?, 'PACKED', ?, ?)
                        """,
                        (
                            f"evt-{uuid.uuid4().hex[:12]}",
                            order_id,
                            actor_user_id,
                            actor_role,
                            "All station tasks completed; ready for Digital Handoff Gate (BR-04).",
                            now,
                        ),
                    )

            conn.commit()
            updated_task = conn.execute("SELECT * FROM station_task WHERE task_id = ?", (task_id,)).fetchone()
            updated_order = conn.execute("SELECT status FROM customer_order WHERE order_id = ?", (order_id,)).fetchone()

            return HTTPStatus.OK, {
                "taskId": updated_task["task_id"],
                "orderId": updated_task["order_id"],
                "stationName": updated_task["station_name"],
                "status": updated_task["status"],
                "receivedAt": updated_task["received_at"],
                "startedAt": updated_task["started_at"],
                "completedAt": updated_task["completed_at"],
                "orderStatus": updated_order["status"] if updated_order else None,
            }
        finally:
            conn.close()


# ==============================================================================
# MODULE 4: verify_handoff() — Digital Handoff Gate (BR-04, BR-15)
# ==============================================================================
def verify_handoff(
    order_id: str,
    actor_user_id: str = "dispatcher",
    actor_role: str = "DISPATCHER",
) -> tuple[int, dict[str, Any]]:
    """
    Enforce Digital Handoff Verification Gate:
      - Returns HTTP 409 Conflict if any station_task is not DONE (BR-04).
      - Otherwise sets order status to READY, logs immutable order_status_event,
        and enqueues outbound partner sync.
    """
    with _STATE_LOCK:
        conn = get_db()
        try:
            order = conn.execute(
                """
                SELECT o.*, dc.channel_code
                FROM customer_order o
                JOIN delivery_channel dc ON dc.channel_id = o.channel_id
                WHERE o.order_id = ?
                """,
                (order_id,),
            ).fetchone()
            if not order:
                return HTTPStatus.NOT_FOUND, {"error": "ORDER_NOT_FOUND", "orderId": order_id}

            tasks = conn.execute(
                "SELECT task_id, station_name, status FROM station_task WHERE order_id = ? ORDER BY station_name",
                (order_id,),
            ).fetchall()

            incomplete = [
                {"taskId": t["task_id"], "stationName": t["station_name"], "status": t["status"]}
                for t in tasks
                if t["status"] != "DONE"
            ]

            if not tasks or incomplete:
                return HTTPStatus.CONFLICT, {
                    "error": "DIGITAL_HANDOFF_GATE_BLOCKED",
                    "code": 409,
                    "rule": "BR-04",
                    "orderId": order_id,
                    "pickupCode": order["pickup_code"],
                    "currentStatus": order["status"],
                    "message": (
                        f"HTTP 409 Conflict (BR-04): Cannot mark {order['pickup_code']} READY. "
                        f"{len(incomplete)} station task(s) not DONE."
                    ),
                    "incompleteTasks": incomplete,
                }

            if order["status"] == "READY":
                return HTTPStatus.OK, {
                    "orderId": order_id,
                    "pickupCode": order["pickup_code"],
                    "status": "READY",
                    "readyAt": order["ready_at"],
                    "message": "Order already marked READY.",
                }

            now = utc_now_iso()
            conn.execute(
                "UPDATE customer_order SET status = 'READY', ready_at = ? WHERE order_id = ?",
                (now, order_id),
            )
            conn.execute(
                """
                INSERT INTO order_status_event (event_id, order_id, actor_user_id, actor_role, status, details, occurred_at)
                VALUES (?, ?, ?, ?, 'READY', ?, ?)
                """,
                (
                    f"evt-{uuid.uuid4().hex[:12]}",
                    order_id,
                    actor_user_id,
                    actor_role,
                    "Passed Digital Handoff Gate (all station tasks DONE); outbound READY queued.",
                    now,
                ),
            )

            outbound_id = f"out-{uuid.uuid4().hex[:12]}"
            outbound_payload = {
                "externalOrderRef": order["external_order_ref"],
                "pickupCode": order["pickup_code"],
                "status": "READY",
                "readyAt": now,
            }
            conn.execute(
                """
                INSERT INTO outbound_queue (
                    outbound_id, order_id, channel_id, channel_code, external_order_ref,
                    payload_json, status, attempts, max_attempts, backoff_trace_json,
                    created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, 'PENDING', 0, 3, '[]', ?, ?)
                """,
                (
                    outbound_id,
                    order_id,
                    order["channel_id"],
                    order["channel_code"],
                    order["external_order_ref"],
                    json.dumps(outbound_payload),
                    now,
                    now,
                ),
            )
            conn.commit()
        finally:
            conn.close()

    # Trigger outbound delivery attempt immediately
    sync_summary = process_outbound_queue(target_order_id=order_id, exhaust=False)
    return HTTPStatus.OK, {
        "orderId": order_id,
        "pickupCode": order["pickup_code"],
        "status": "READY",
        "readyAt": now,
        "outboundSync": sync_summary,
    }


# ==============================================================================
# MODULE 5: process_outbound_queue() — Exponential Backoff & DLQ (H5)
# ==============================================================================
def process_outbound_queue(
    target_order_id: str | None = None,
    exhaust: bool = False,
    simulate_sleep: bool = False,
) -> dict[str, Any]:
    """
    Deliver queued READY updates with exponential backoff retries (100ms, 200ms, 400ms).
    When partner_outage is ON (HTTP 503):
      - exhaust=False performs one attempt (or advances one cycle) and keeps item RETRY_QUEUED
        until max_attempts (3) is reached.
      - exhaust=True drives retries through max_attempts and moves the record to dead_letter_queue
        with a CRITICAL alert.
    When partner_outage is OFF, drains all PENDING/RETRY_QUEUED items to DELIVERED.
    """
    with _STATE_LOCK:
        outage_active = bool(_RUNTIME_STATE["partner_outage"])
        conn = get_db()
        delivered: list[str] = []
        retried: list[str] = []
        dlq_moved: list[str] = []

        try:
            query = "SELECT * FROM outbound_queue WHERE status IN ('PENDING', 'RETRY_QUEUED')"
            params: list[Any] = []
            if target_order_id:
                query += " AND order_id = ?"
                params.append(target_order_id)
            query += " ORDER BY created_at ASC"

            rows = conn.execute(query, params).fetchall()
            for row in rows:
                outbound_id = row["outbound_id"]
                attempts = int(row["attempts"])
                max_attempts = int(row["max_attempts"])
                trace = json.loads(row["backoff_trace_json"] or "[]")

                if not outage_active:
                    now = utc_now_iso()
                    attempts += 1
                    trace.append(
                        {
                            "attempt": attempts,
                            "httpStatus": 200,
                            "result": "DELIVERED",
                            "timestamp": now,
                        }
                    )
                    conn.execute(
                        """
                        UPDATE outbound_queue
                        SET status = 'DELIVERED', attempts = ?, last_error = NULL,
                            backoff_trace_json = ?, updated_at = ?, delivered_at = ?
                        WHERE outbound_id = ?
                        """,
                        (attempts, json.dumps(trace), now, now, outbound_id),
                    )
                    delivered.append(row["order_id"])
                    continue

                # Outage is ACTIVE -> simulate HTTP 503 with exponential backoff
                while attempts < max_attempts:
                    attempts += 1
                    delay_ms = 100 * (2 ** (attempts - 1))
                    if simulate_sleep:
                        time.sleep(delay_ms / 1000.0)
                    now = utc_now_iso()
                    trace.append(
                        {
                            "attempt": attempts,
                            "httpStatus": 503,
                            "backoffMs": delay_ms,
                            "result": "SERVICE_UNAVAILABLE",
                            "timestamp": now,
                        }
                    )
                    if attempts >= max_attempts:
                        err_msg = (
                            f"CRITICAL: Partner API HTTP 503 exhausted {max_attempts} exponential "
                            f"backoff retries for {row['channel_code']} ({row['external_order_ref']})."
                        )
                        conn.execute(
                            """
                            UPDATE outbound_queue
                            SET status = 'DLQ', attempts = ?, last_error = ?,
                                backoff_trace_json = ?, updated_at = ?
                            WHERE outbound_id = ?
                            """,
                            (attempts, err_msg, json.dumps(trace), now, outbound_id),
                        )
                        conn.execute(
                            """
                            INSERT INTO dead_letter_queue (
                                dlq_id, outbound_id, order_id, channel_code, external_order_ref,
                                severity, attempts, error_message, backoff_trace_json, resolved, created_at
                            )
                            VALUES (?, ?, ?, ?, ?, 'CRITICAL', ?, ?, ?, 0, ?)
                            """,
                            (
                                f"dlq-{uuid.uuid4().hex[:12]}",
                                outbound_id,
                                row["order_id"],
                                row["channel_code"],
                                row["external_order_ref"],
                                attempts,
                                err_msg,
                                json.dumps(trace),
                                now,
                            ),
                        )
                        dlq_moved.append(row["order_id"])
                        break
                    else:
                        conn.execute(
                            """
                            UPDATE outbound_queue
                            SET status = 'RETRY_QUEUED', attempts = ?,
                                last_error = 'HTTP 503 Service Unavailable (simulated outage)',
                                backoff_trace_json = ?, updated_at = ?
                            WHERE outbound_id = ?
                            """,
                            (attempts, json.dumps(trace), now, outbound_id),
                        )
                        if not exhaust:
                            retried.append(row["order_id"])
                            break

            conn.commit()
        finally:
            conn.close()

        return {
            "partnerOutage": outage_active,
            "deliveredCount": len(delivered),
            "deliveredOrderIds": delivered,
            "retryQueuedCount": len(retried),
            "retryQueuedOrderIds": retried,
            "dlqCount": len(dlq_moved),
            "dlqOrderIds": dlq_moved,
        }


# ==============================================================================
# MODULE 6: GET /api/v1/state — Role / Brand / Station Scoping (BR-13, H6)
# ==============================================================================
def get_scoped_state(
    role: str = "DISPATCHER",
    brand_id: str | None = None,
    station_name: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """
    Enforce Row-Level Security (RLS) style isolation across roles (BR-13, H6):
      - DISPATCHER: sees all orders, tasks, exceptions, DLQ, outbound queue, and brand analytics.
      - BRAND_MANAGER: sees ONLY records belonging to their X-Brand-Id.
      - LINE_COOK: sees ONLY station tasks/items belonging to their X-Station-Name.
    """
    norm_role = (role or "DISPATCHER").strip().upper()
    norm_brand = (brand_id or "").strip()
    norm_station = (station_name or "").strip().upper()

    if norm_role not in ("DISPATCHER", "BRAND_MANAGER", "LINE_COOK"):
        return HTTPStatus.BAD_REQUEST, {"error": "INVALID_ROLE", "role": norm_role}
    if norm_role == "BRAND_MANAGER" and not norm_brand:
        return HTTPStatus.BAD_REQUEST, {"error": "MISSING_BRAND_HEADER", "message": "X-Brand-Id required for BRAND_MANAGER."}
    if norm_role == "LINE_COOK" and not norm_station:
        return HTTPStatus.BAD_REQUEST, {"error": "MISSING_STATION_HEADER", "message": "X-Station-Name required for LINE_COOK."}

    with _STATE_LOCK:
        conn = get_db()
        try:
            order_where = ""
            order_params: list[Any] = []

            if norm_role == "BRAND_MANAGER":
                order_where = "WHERE o.brand_id = ?"
                order_params.append(norm_brand)
            elif norm_role == "LINE_COOK":
                order_where = """
                    WHERE EXISTS (
                        SELECT 1 FROM station_task st
                        WHERE st.order_id = o.order_id AND st.station_name = ?
                    )
                """
                order_params.append(norm_station)

            orders_raw = conn.execute(
                f"""
                SELECT o.*, b.brand_name, dc.channel_code
                FROM customer_order o
                JOIN brand b ON b.brand_id = o.brand_id
                JOIN delivery_channel dc ON dc.channel_id = o.channel_id
                {order_where}
                ORDER BY
                    CASE WHEN o.priority = 'RUSH' THEN 0 ELSE 1 END,
                    o.received_at DESC
                """,
                order_params,
            ).fetchall()

            orders_out: list[dict[str, Any]] = []
            scoped_tasks_flat: list[dict[str, Any]] = []

            for o in orders_raw:
                oid = o["order_id"]
                if norm_role == "LINE_COOK":
                    t_rows = conn.execute(
                        "SELECT * FROM station_task WHERE order_id = ? AND station_name = ? ORDER BY received_at ASC",
                        (oid, norm_station),
                    ).fetchall()
                else:
                    t_rows = conn.execute(
                        """
                        SELECT st.* FROM station_task st
                        JOIN station s ON s.station_id = st.station_id
                        WHERE st.order_id = ?
                        ORDER BY s.display_order ASC
                        """,
                        (oid,),
                    ).fetchall()

                task_ids = [t["task_id"] for t in t_rows]
                items_out: list[dict[str, Any]] = []
                if task_ids:
                    placeholders = ",".join("?" for _ in task_ids)
                    i_rows = conn.execute(
                        f"SELECT * FROM order_item WHERE order_id = ? AND station_task_id IN ({placeholders})",
                        [oid, *task_ids],
                    ).fetchall()
                    for ir in i_rows:
                        items_out.append(
                            {
                                "orderItemId": ir["order_item_id"],
                                "stationTaskId": ir["station_task_id"],
                                "sku": ir["sku"],
                                "itemName": ir["item_name"],
                                "quantity": ir["quantity"],
                                "unitPrice": ir["unit_price"],
                                "modifiers": json.loads(ir["modifiers_json"]),
                                "allergens": json.loads(ir["allergens_json"]),
                            }
                        )

                tasks_out = []
                for tr in t_rows:
                    t_obj = {
                        "taskId": tr["task_id"],
                        "orderId": tr["order_id"],
                        "brandId": o["brand_id"],
                        "pickupCode": o["pickup_code"],
                        "stationName": tr["station_name"],
                        "status": tr["status"],
                        "priority": tr["priority"],
                        "receivedAt": tr["received_at"],
                        "startedAt": tr["started_at"],
                        "completedAt": tr["completed_at"],
                    }
                    tasks_out.append(t_obj)
                    scoped_tasks_flat.append(t_obj)

                events_rows = []
                if norm_role != "LINE_COOK":
                    ev_q = conn.execute(
                        "SELECT * FROM order_status_event WHERE order_id = ? ORDER BY occurred_at ASC",
                        (oid,),
                    ).fetchall()
                    events_rows = [
                        {
                            "eventId": e["event_id"],
                            "status": e["status"],
                            "actorUserId": e["actor_user_id"],
                            "actorRole": e["actor_role"],
                            "details": e["details"],
                            "occurredAt": e["occurred_at"],
                        }
                        for e in ev_q
                    ]

                order_obj: dict[str, Any] = {
                    "orderId": oid,
                    "brandId": o["brand_id"],
                    "brandName": o["brand_name"],
                    "channelCode": o["channel_code"],
                    "externalOrderRef": o["external_order_ref"],
                    "pickupCode": o["pickup_code"],
                    "status": o["status"],
                    "priority": o["priority"],
                    "receivedAt": o["received_at"],
                    "readyAt": o["ready_at"],
                    "items": items_out,
                    "tasks": tasks_out,
                }
                if norm_role != "LINE_COOK":
                    order_obj["totalAmount"] = o["total_amount"]
                    order_obj["statusEvents"] = events_rows
                orders_out.append(order_obj)

            # Scoped Exception Queue & DLQ & Outbound Queue
            exceptions_out: list[dict[str, Any]] = []
            dlq_out: list[dict[str, Any]] = []
            outbound_out: list[dict[str, Any]] = []

            if norm_role == "DISPATCHER":
                exc_rows = conn.execute(
                    "SELECT * FROM exception_queue ORDER BY created_at DESC"
                ).fetchall()
                exceptions_out = [
                    {
                        "exceptionId": e["exception_id"],
                        "channelCode": e["channel_code"],
                        "externalOrderRef": e["external_order_ref"],
                        "reasonCode": e["reason_code"],
                        "errorMessage": e["error_message"],
                        "status": e["status"],
                        "createdAt": e["created_at"],
                    }
                    for e in exc_rows
                ]
                dlq_rows = conn.execute(
                    "SELECT * FROM dead_letter_queue ORDER BY created_at DESC"
                ).fetchall()
                dlq_out = [
                    {
                        "dlqId": d["dlq_id"],
                        "orderId": d["order_id"],
                        "channelCode": d["channel_code"],
                        "externalOrderRef": d["external_order_ref"],
                        "severity": d["severity"],
                        "attempts": d["attempts"],
                        "errorMessage": d["error_message"],
                        "backoffTrace": json.loads(d["backoff_trace_json"]),
                        "createdAt": d["created_at"],
                    }
                    for d in dlq_rows
                ]
                out_rows = conn.execute(
                    "SELECT * FROM outbound_queue ORDER BY created_at DESC"
                ).fetchall()
                outbound_out = [
                    {
                        "outboundId": r["outbound_id"],
                        "orderId": r["order_id"],
                        "channelCode": r["channel_code"],
                        "externalOrderRef": r["external_order_ref"],
                        "status": r["status"],
                        "attempts": r["attempts"],
                        "maxAttempts": r["max_attempts"],
                        "lastError": r["last_error"],
                        "backoffTrace": json.loads(r["backoff_trace_json"]),
                        "deliveredAt": r["delivered_at"],
                    }
                    for r in out_rows
                ]
            elif norm_role == "BRAND_MANAGER":
                dlq_rows = conn.execute(
                    """
                    SELECT d.* FROM dead_letter_queue d
                    JOIN customer_order o ON o.order_id = d.order_id
                    WHERE o.brand_id = ?
                    ORDER BY d.created_at DESC
                    """,
                    (norm_brand,),
                ).fetchall()
                dlq_out = [
                    {
                        "dlqId": d["dlq_id"],
                        "orderId": d["order_id"],
                        "channelCode": d["channel_code"],
                        "externalOrderRef": d["external_order_ref"],
                        "severity": d["severity"],
                        "attempts": d["attempts"],
                        "errorMessage": d["error_message"],
                        "createdAt": d["created_at"],
                    }
                    for d in dlq_rows
                ]

            # Scoped Menu Catalog
            if norm_role == "BRAND_MANAGER":
                menu_rows = conn.execute(
                    """
                    SELECT m.*, s.station_name FROM menu_item m
                    JOIN station s ON s.station_id = m.station_id
                    WHERE m.brand_id = ?
                    ORDER BY m.sku
                    """,
                    (norm_brand,),
                ).fetchall()
            elif norm_role == "LINE_COOK":
                menu_rows = conn.execute(
                    """
                    SELECT m.*, s.station_name FROM menu_item m
                    JOIN station s ON s.station_id = m.station_id
                    WHERE s.station_name = ?
                    ORDER BY m.sku
                    """,
                    (norm_station,),
                ).fetchall()
            else:
                menu_rows = conn.execute(
                    """
                    SELECT m.*, s.station_name FROM menu_item m
                    JOIN station s ON s.station_id = m.station_id
                    ORDER BY m.brand_id, m.sku
                    """
                ).fetchall()

            menu_out = [
                {
                    "menuItemId": m["menu_item_id"],
                    "brandId": m["brand_id"],
                    "stationName": m["station_name"],
                    "sku": m["sku"],
                    "itemName": m["item_name"],
                    "price": m["price"] if norm_role != "LINE_COOK" else None,
                    "modifiers": json.loads(m["modifiers_json"]),
                    "allergens": json.loads(m["allergens_json"]),
                    "isAvailable": bool(m["is_available"]),
                }
                for m in menu_rows
            ]

            # Scoped Analytics (daily_brand_sales view)
            sales_out: list[dict[str, Any]] = []
            if norm_role == "DISPATCHER":
                s_rows = conn.execute("SELECT * FROM daily_brand_sales ORDER BY brand_id").fetchall()
                sales_out = [dict(r) for r in s_rows]
            elif norm_role == "BRAND_MANAGER":
                s_rows = conn.execute(
                    "SELECT * FROM daily_brand_sales WHERE brand_id = ? ORDER BY brand_id",
                    (norm_brand,),
                ).fetchall()
                sales_out = [dict(r) for r in s_rows]

            counts = get_db_counts(conn)

            return HTTPStatus.OK, {
                "meta": {
                    "role": norm_role,
                    "brandId": norm_brand or None,
                    "stationName": norm_station or None,
                    "hydratedAt": utc_now_iso(),
                    "partnerOutage": bool(_RUNTIME_STATE["partner_outage"]),
                    "kdsOnline": bool(_RUNTIME_STATE["kds_online"]),
                },
                "orders": orders_out,
                "tasks": scoped_tasks_flat,
                "exceptions": exceptions_out,
                "deadLetterQueue": dlq_out,
                "outboundQueue": outbound_out,
                "menuItems": menu_out,
                "dailyBrandSales": sales_out,
                "dbCounts": counts,
            }
        finally:
            conn.close()


# ==============================================================================
# Supporting Section 6.3 Endpoints (Wastage, Menu Sync, Brand Analytics)
# ==============================================================================
def log_wastage(payload: dict[str, Any], role: str, actor_user_id: str) -> tuple[int, dict[str, Any]]:
    """POST /api/v1/wastage — Digital station wastage log (BR-07)."""
    station_name = str(payload.get("stationName") or payload.get("stationId") or "").strip().upper()
    ingredient = str(payload.get("ingredient") or "").strip()
    reason = str(payload.get("reason") or "").strip()
    unit = str(payload.get("unit") or "g").strip()
    brand_id = payload.get("brandId")
    try:
        quantity = float(payload.get("quantity", 0))
    except (TypeError, ValueError):
        return HTTPStatus.BAD_REQUEST, {"error": "INVALID_QUANTITY"}

    if not station_name or not ingredient or quantity <= 0:
        return HTTPStatus.BAD_REQUEST, {"error": "MISSING_REQUIRED_FIELDS"}

    with _STATE_LOCK:
        conn = get_db()
        try:
            st = conn.execute("SELECT station_id, station_name FROM station WHERE station_name = ? OR station_id = ?", (station_name, station_name)).fetchone()
            if not st:
                return HTTPStatus.NOT_FOUND, {"error": "STATION_NOT_FOUND"}
            wastage_id = f"wst-{uuid.uuid4().hex[:12]}"
            now = utc_now_iso()
            conn.execute(
                """
                INSERT INTO wastage_log (
                    wastage_id, station_id, station_name, brand_id, logged_by,
                    ingredient, quantity, unit, reason, logged_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (wastage_id, st["station_id"], st["station_name"], brand_id, actor_user_id, ingredient, quantity, unit, reason or "PREP_WASTE", now),
            )
            conn.commit()
            return HTTPStatus.CREATED, {
                "wastageId": wastage_id,
                "stationName": st["station_name"],
                "brandId": brand_id,
                "ingredient": ingredient,
                "quantity": quantity,
                "unit": unit,
                "reason": reason or "PREP_WASTE",
                "loggedAt": now,
            }
        finally:
            conn.close()


def update_menu_item(
    brand_id: str,
    item_id: str,
    payload: dict[str, Any],
    role: str,
    header_brand_id: str | None,
) -> tuple[int, dict[str, Any]]:
    """PATCH /api/v1/brands/{brandId}/menu-items/{itemId} — Enforce BR-09 ownership."""
    norm_role = (role or "").strip().upper()
    if norm_role == "LINE_COOK":
        return HTTPStatus.FORBIDDEN, {"error": "FORBIDDEN_ROLE", "rule": "BR-09"}
    if norm_role == "BRAND_MANAGER" and header_brand_id != brand_id:
        return HTTPStatus.FORBIDDEN, {"error": "CROSS_BRAND_EDIT_BLOCKED", "rule": "BR-09"}

    with _STATE_LOCK:
        conn = get_db()
        try:
            row = conn.execute(
                "SELECT * FROM menu_item WHERE (menu_item_id = ? OR sku = ?) AND brand_id = ?",
                (item_id, item_id, brand_id),
            ).fetchone()
            if not row:
                return HTTPStatus.NOT_FOUND, {"error": "MENU_ITEM_NOT_FOUND"}
            new_price = float(payload["price"]) if "price" in payload else float(row["price"])
            new_avail = int(bool(payload["isAvailable"])) if "isAvailable" in payload else int(row["is_available"])
            now = utc_now_iso()
            conn.execute(
                "UPDATE menu_item SET price = ?, is_available = ?, updated_at = ? WHERE menu_item_id = ?",
                (new_price, new_avail, now, row["menu_item_id"]),
            )
            conn.commit()
            return HTTPStatus.OK, {
                "menuItemId": row["menu_item_id"],
                "brandId": brand_id,
                "sku": row["sku"],
                "price": new_price,
                "isAvailable": bool(new_avail),
                "channelSyncSla": "<5m",
                "updatedAt": now,
            }
        finally:
            conn.close()


# ==============================================================================
# MODULE 7: run_poc_test_case() — 11 Deterministic Verification Tests (TC-01..11)
# ==============================================================================
def _build_platform_payload(
    channel_code: str,
    ext_ref: str,
    ext_store: str,
    pickup_code: str,
    items: list[dict[str, Any]],
    priority: str = "NORMAL",
    include_pii: bool = True,
) -> dict[str, Any]:
    """Helper to build authentic partner-specific payloads for Platforms A, B, and C."""
    if channel_code == "PlatformA":
        payload: dict[str, Any] = {
            "orderId": ext_ref,
            "merchantStoreId": ext_store,
            "shortCode": pickup_code,
            "priority": priority,
            "cartItems": [
                {
                    "skuCode": it["sku"],
                    "qty": it.get("qty", 1),
                    "modifiers": it.get("modifiers", []),
                    "allergenFlags": it.get("allergens", []),
                }
                for it in items
            ],
            "placedAt": utc_now_iso(),
        }
        if include_pii:
            payload["customer"] = {
                "fullName": "Juan Dela Cruz",
                "phoneNumber": "+639171234567",
                "deliveryAddress": "123 Taft Ave, Manila",
            }
        return payload

    if channel_code == "PlatformB":
        payload = {
            "external_ref": ext_ref,
            "vendor_code": ext_store,
            "pickup_pin": pickup_code,
            "rush": priority == "RUSH",
            "line_items": [
                {
                    "product_sku": it["sku"],
                    "count": it.get("qty", 1),
                    "options": it.get("modifiers", []),
                    "allergens": it.get("allergens", []),
                }
                for it in items
            ],
            "created_utc": utc_now_iso(),
        }
        if include_pii:
            payload["recipient_name"] = "Maria Clara"
            payload["recipient_phone"] = "+639189876543"
            payload["dropoff_address"] = "456 Ayala Ave, Makati"
        return payload

    # PlatformC
    payload = {
        "meta": {
            "reference": ext_ref,
            "outletCode": ext_store,
            "token": pickup_code,
            "isRush": priority == "RUSH",
            "timestamp": utc_now_iso(),
        },
        "orderLines": [
            {
                "itemId": it["sku"],
                "quantity": it.get("qty", 1),
                "selectedModifiers": it.get("modifiers", []),
                "dietaryAllergens": it.get("allergens", []),
            }
            for it in items
        ],
    }
    if include_pii:
        payload["buyer"] = {
            "name": "Jose Rizal",
            "contact": "+639195550199",
            "streetAddress": "789 Roxas Blvd, Pasay",
        }
    return payload


def _percentile(sorted_vals: list[float], pct: float) -> float:
    """Compute percentile (0..100) from a non-empty sorted list of floats."""
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def _db_contains_pii(conn: sqlite3.Connection, pii_tokens: list[str]) -> bool:
    """Scan all transactional tables to verify 0 PII strings leaked into SQLite."""
    tables = ["customer_order", "order_item", "station_task", "order_status_event", "exception_queue"]
    for tbl in tables:
        rows = conn.execute(f"SELECT * FROM {tbl}").fetchall()
        for row in rows:
            serialized = json.dumps(dict(row)).lower()
            for tok in pii_tokens:
                if tok.lower() in serialized:
                    return True
    return False


ALL_TEST_IDS = [
    "TC-01",
    "TC-02",
    "TC-03",
    "TC-04",
    "TC-06A",
    "TC-06B",
    "TC-07",
    "TC-08",
    "TC-09",
    "TC-10",
    "TC-11",
]


def _execute_single_test(test_id: str) -> dict[str, Any]:
    """Execute one deterministic POC verification test case in a clean DB state."""
    reset_transactional_db()
    t0 = time.perf_counter()

    if test_id == "TC-01":
        payload = _build_platform_payload(
            "PlatformA",
            "PA-TC01-001",
            "STORE_A_PA",
            "KC-1001",
            [
                {"sku": "SKU-A-GRILL", "qty": 1, "modifiers": ["EXTRA_CHEESE"], "allergens": ["DAIRY", "GLUTEN"]},
                {"sku": "SKU-A-FRYER", "qty": 1, "modifiers": ["EXTRA_SALT"], "allergens": ["SOY"]},
                {"sku": "SKU-A-ASSEMBLY", "qty": 1, "modifiers": ["SAUCE_ON_SIDE"], "allergens": ["EGG", "SESAME"]},
            ],
            include_pii=True,
        )
        code, res = ingest_order("PlatformA", payload)
        conn = get_db()
        try:
            pii_leaked = _db_contains_pii(conn, ["Juan Dela Cruz", "+639171234567", "123 Taft Ave"])
            counts = get_db_counts(conn)
        finally:
            conn.close()
        stations = sorted([t["stationName"] for t in res.get("tasksCreated", [])])
        passed = (
            code == 201
            and stations == ["ASSEMBLY", "FRYER", "GRILL"]
            and not pii_leaked
            and len(res.get("strippedFields", [])) >= 3
        )
        return {
            "testId": "TC-01",
            "hypothesis": "H1",
            "title": "Multi-Station Routing & Edge PII Strip",
            "passed": passed,
            "httpStatus": code,
            "stationsRouted": stations,
            "piiStrippedFields": res.get("strippedFields", []),
            "piiStoredInDb": pii_leaked,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-02":
        items = [{"sku": "SKU-A-GRILL", "qty": 2, "modifiers": ["EXTRA_CHEESE", "NO_ONIONS"], "allergens": ["DAIRY", "GLUTEN"]}]
        p_a = _build_platform_payload("PlatformA", "PA-TC02", "STORE_A_PA", "KC-2001", items)
        p_b = _build_platform_payload("PlatformB", "PB-TC02", "STORE_A_PB", "KC-2002", items)
        p_c = _build_platform_payload("PlatformC", "PC-TC02", "STORE_A_PC", "KC-2003", items)

        c_a, r_a = ingest_order("PlatformA", p_a)
        c_b, r_b = ingest_order("PlatformB", p_b)
        c_c, r_c = ingest_order("PlatformC", p_c)

        norm_a = r_a.get("canonicalOrder", {}).get("items")
        norm_b = r_b.get("canonicalOrder", {}).get("items")
        norm_c = r_c.get("canonicalOrder", {}).get("items")

        conn = get_db()
        try:
            counts = get_db_counts(conn)
            pii_leaked = _db_contains_pii(conn, ["Juan Dela Cruz", "Maria Clara", "Jose Rizal"])
        finally:
            conn.close()

        passed = (
            c_a == 201
            and c_b == 201
            and c_c == 201
            and norm_a == norm_b == norm_c
            and not pii_leaked
        )
        return {
            "testId": "TC-02",
            "hypothesis": "H1",
            "title": "Cross-Platform Canonical Normalization (A/B/C)",
            "passed": passed,
            "httpStatuses": [c_a, c_b, c_c],
            "identicalCanonicalItems": norm_a == norm_b == norm_c,
            "canonicalItemsSample": norm_a,
            "piiStoredInDb": pii_leaked,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-03":
        payload = _build_platform_payload(
            "PlatformA",
            "PA-REPLAY-99",
            "STORE_A_PA",
            "KC-3001",
            [{"sku": "SKU-A-GRILL", "qty": 1, "modifiers": ["EXTRA_CHEESE"], "allergens": ["DAIRY"]}],
        )
        c1, r1 = ingest_order("PlatformA", payload)
        c2, r2 = ingest_order("PlatformA", payload)
        # Clear L1 cache to also exercise L2 SQLite UNIQUE constraint on attempt 3
        _EDGE_IDEMPOTENCY_CACHE.clear()
        c3, r3 = ingest_order("PlatformA", payload)

        conn = get_db()
        try:
            counts = get_db_counts(conn)
        finally:
            conn.close()

        passed = (
            c1 == 201
            and c2 == 200
            and r2.get("status") == "duplicate_ignored"
            and c3 == 200
            and r3.get("status") == "duplicate_ignored"
            and counts["customer_order"] == 1
        )
        return {
            "testId": "TC-03",
            "hypothesis": "H2",
            "title": "Two-Layer Webhook Deduplication (BR-02)",
            "passed": passed,
            "attemptStatuses": [
                {"attempt": 1, "httpStatus": c1, "status": r1.get("status")},
                {"attempt": 2, "httpStatus": c2, "status": r2.get("status"), "layer": r2.get("dedupLayer")},
                {"attempt": 3, "httpStatus": c3, "status": r3.get("status"), "layer": r3.get("dedupLayer")},
            ],
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-04":
        bad_store = _build_platform_payload(
            "PlatformA",
            "PA-BAD-STORE",
            "UNKNOWN_STORE_999",
            "KC-4001",
            [{"sku": "SKU-A-GRILL", "qty": 1, "modifiers": [], "allergens": []}],
        )
        bad_sku = _build_platform_payload(
            "PlatformB",
            "PB-BAD-SKU",
            "STORE_A_PB",
            "KC-4002",
            [{"sku": "SKU-NONEXISTENT", "qty": 1, "modifiers": [], "allergens": []}],
        )
        c1, r1 = ingest_order("PlatformA", bad_store)
        c2, r2 = ingest_order("PlatformB", bad_sku)

        conn = get_db()
        try:
            counts = get_db_counts(conn)
            pii_leaked = _db_contains_pii(conn, ["Juan Dela Cruz", "Maria Clara", "+639171234567", "+639189876543"])
        finally:
            conn.close()

        passed = (
            c1 == 202
            and c2 == 202
            and r1.get("reasonCode") == "UNKNOWN_STORE_ID"
            and r2.get("reasonCode") == "UNKNOWN_SKU"
            and counts["exception_queue"] == 2
            and counts["customer_order"] == 0
            and not pii_leaked
        )
        return {
            "testId": "TC-04",
            "hypothesis": "H2",
            "title": "Exception Quarantine (UNKNOWN_STORE_999 & SKU-NONEXISTENT)",
            "passed": passed,
            "httpStatuses": [c1, c2],
            "quarantinedReasons": [r1.get("reasonCode"), r2.get("reasonCode")],
            "piiStoredInDb": pii_leaked,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id in ("TC-06A", "TC-06B"):
        unique_target = 17 if test_id == "TC-06A" else 85
        dup_target = 4 if test_id == "TC-06A" else 17
        channels = [
            ("PlatformA", "STORE_A_PA"),
            ("PlatformB", "STORE_A_PB"),
            ("PlatformC", "STORE_A_PC"),
        ]
        latencies_ms: list[float] = []
        unique_payloads: list[tuple[str, dict[str, Any]]] = []
        for idx in range(unique_target):
            ch, store = channels[idx % 3]
            p = _build_platform_payload(
                ch,
                f"{test_id}-REF-{idx + 1:03d}",
                store,
                f"KC-{6000 + idx + 1}",
                [{"sku": "SKU-A-GRILL", "qty": 1, "modifiers": ["EXTRA_CHEESE"], "allergens": ["DAIRY"]}],
                priority="RUSH" if idx % 7 == 0 else "NORMAL",
            )
            unique_payloads.append((ch, p))

        # Build interleaved request stream with duplicate injections
        request_stream: list[tuple[str, dict[str, Any]]] = []
        dups_injected = 0
        for idx, entry in enumerate(unique_payloads, start=1):
            request_stream.append(entry)
            if dups_injected < dup_target and idx % 4 == 0:
                request_stream.append(entry)
                dups_injected += 1
        while dups_injected < dup_target:
            request_stream.append(unique_payloads[dups_injected])
            dups_injected += 1

        created_count = 0
        dup_count = 0
        for ch, payload in request_stream:
            req_t0 = time.perf_counter()
            code, res = ingest_order(ch, payload)
            latencies_ms.append((time.perf_counter() - req_t0) * 1000.0)
            if code == 201:
                created_count += 1
            elif code == 200 and res.get("status") == "duplicate_ignored":
                dup_count += 1

        latencies_sorted = sorted(latencies_ms)
        p95_ms = round(_percentile(latencies_sorted, 95.0), 3)
        max_ms = round(max(latencies_sorted), 3)
        conn = get_db()
        try:
            counts = get_db_counts(conn)
        finally:
            conn.close()

        lost_orders = unique_target - counts["customer_order"]
        passed = (
            created_count == unique_target
            and dup_count == dup_target
            and counts["customer_order"] == unique_target
            and lost_orders == 0
            and p95_ms < 3000.0
        )
        return {
            "testId": test_id,
            "hypothesis": "H3",
            "title": "Peak Rush Simulation (17 orders)" if test_id == "TC-06A" else "5x Stress Burst Simulation (85 orders)",
            "passed": passed,
            "uniquePersisted": counts["customer_order"],
            "expectedUnique": unique_target,
            "duplicatesDropped": dup_count,
            "expectedDuplicates": dup_target,
            "lostOrders": lost_orders,
            "p95LatencyMs": p95_ms,
            "maxLatencyMs": max_ms,
            "slaThresholdMs": 3000.0,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-07":
        payload = _build_platform_payload(
            "PlatformA",
            "PA-TC07-GATE",
            "STORE_A_PA",
            "KC-7001",
            [
                {"sku": "SKU-A-GRILL", "qty": 1, "modifiers": [], "allergens": ["DAIRY"]},
                {"sku": "SKU-A-FRYER", "qty": 1, "modifiers": [], "allergens": ["SOY"]},
            ],
        )
        c_in, r_in = ingest_order("PlatformA", payload)
        order_id = r_in["orderId"]
        c_gate, r_gate = verify_handoff(order_id)

        conn = get_db()
        try:
            order_row = conn.execute("SELECT status FROM customer_order WHERE order_id = ?", (order_id,)).fetchone()
            counts = get_db_counts(conn)
        finally:
            conn.close()

        passed = (
            c_in == 201
            and c_gate == 409
            and r_gate.get("error") == "DIGITAL_HANDOFF_GATE_BLOCKED"
            and order_row is not None
            and order_row["status"] == "ROUTED"
        )
        return {
            "testId": "TC-07",
            "hypothesis": "H4",
            "title": "Digital Handoff Gate Premature READY Block (HTTP 409)",
            "passed": passed,
            "httpStatus": c_gate,
            "orderStatusAfterBlock": order_row["status"] if order_row else None,
            "incompleteTasks": r_gate.get("incompleteTasks", []),
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-08":
        payload = _build_platform_payload(
            "PlatformA",
            "PA-TC08-READY",
            "STORE_A_PA",
            "KC-8001",
            [
                {"sku": "SKU-A-GRILL", "qty": 1, "modifiers": ["EXTRA_CHEESE"], "allergens": ["DAIRY"]},
                {"sku": "SKU-A-FRYER", "qty": 1, "modifiers": ["EXTRA_SALT"], "allergens": ["SOY"]},
            ],
        )
        _, r_in = ingest_order("PlatformA", payload)
        order_id = r_in["orderId"]
        task_timestamps = []
        for t in r_in["tasksCreated"]:
            tid = t["taskId"]
            c1, _ = update_task_status(tid, "IN_PROGRESS")
            c2, r2 = update_task_status(tid, "DONE")
            if c1 == 200 and c2 == 200:
                task_timestamps.append(
                    {
                        "taskId": tid,
                        "stationName": r2["stationName"],
                        "receivedAt": r2["receivedAt"],
                        "startedAt": r2["startedAt"],
                        "completedAt": r2["completedAt"],
                    }
                )

        c_handoff, r_handoff = verify_handoff(order_id)
        conn = get_db()
        try:
            order_row = conn.execute("SELECT status, ready_at FROM customer_order WHERE order_id = ?", (order_id,)).fetchone()
            out_row = conn.execute("SELECT status FROM outbound_queue WHERE order_id = ?", (order_id,)).fetchone()
            counts = get_db_counts(conn)
        finally:
            conn.close()

        all_utc_logged = len(task_timestamps) == 2 and all(
            t["receivedAt"] and t["startedAt"] and t["completedAt"] for t in task_timestamps
        )
        passed = (
            c_handoff == 200
            and order_row is not None
            and order_row["status"] == "READY"
            and bool(order_row["ready_at"])
            and out_row is not None
            and out_row["status"] == "DELIVERED"
            and all_utc_logged
        )
        return {
            "testId": "TC-08",
            "hypothesis": "H4",
            "title": "Complete Station Lifecycle + Handoff Verification + UTC Audit",
            "passed": passed,
            "httpStatus": c_handoff,
            "orderStatus": order_row["status"] if order_row else None,
            "readyAt": order_row["ready_at"] if order_row else None,
            "outboundStatus": out_row["status"] if out_row else None,
            "taskTimestamps": task_timestamps,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-09":
        # Enable simulated partner outage (HTTP 503)
        _RUNTIME_STATE["partner_outage"] = True

        # Prepare Order 1 and Order 2
        def _create_and_finish(ref: str, pickup: str) -> str:
            p = _build_platform_payload(
                "PlatformA",
                ref,
                "STORE_A_PA",
                pickup,
                [{"sku": "SKU-A-GRILL", "qty": 1, "modifiers": [], "allergens": ["DAIRY"]}],
            )
            _, r = ingest_order("PlatformA", p)
            oid = r["orderId"]
            for t in r["tasksCreated"]:
                update_task_status(t["taskId"], "IN_PROGRESS")
                update_task_status(t["taskId"], "DONE")
            return oid

        order1_id = _create_and_finish("PA-TC09-ORD1", "KC-9001")
        order2_id = _create_and_finish("PA-TC09-ORD2", "KC-9002")

        # Mark Order 1 READY (attempt 1 fails 503), then exhaust remaining retries -> DLQ
        c_h1, _ = verify_handoff(order1_id)
        dlq_res = process_outbound_queue(target_order_id=order1_id, exhaust=True)

        # Mark Order 2 READY (queued in RETRY_QUEUED while outage is ON)
        c_h2, _ = verify_handoff(order2_id)

        # Recover partner API -> drains Order 2
        _RUNTIME_STATE["partner_outage"] = False
        drain_res = process_outbound_queue()

        conn = get_db()
        try:
            dlq_row = conn.execute(
                "SELECT severity, attempts, error_message FROM dead_letter_queue WHERE order_id = ?",
                (order1_id,),
            ).fetchone()
            out2_row = conn.execute(
                "SELECT status, delivered_at FROM outbound_queue WHERE order_id = ?",
                (order2_id,),
            ).fetchone()
            counts = get_db_counts(conn)
        finally:
            conn.close()

        passed = (
            c_h1 == 200
            and c_h2 == 200
            and dlq_res["dlqCount"] == 1
            and dlq_row is not None
            and dlq_row["severity"] == "CRITICAL"
            and out2_row is not None
            and out2_row["status"] == "DELIVERED"
            and drain_res["deliveredCount"] == 1
        )
        return {
            "testId": "TC-09",
            "hypothesis": "H5",
            "title": "Partner Outage (HTTP 503), Exponential Backoff DLQ & Recovery Drain",
            "passed": passed,
            "httpStatuses": [c_h1, c_h2],
            "order1Dlq": dict(dlq_row) if dlq_row else None,
            "order2OutboundStatus": out2_row["status"] if out2_row else None,
            "recoveryDrain": drain_res,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-10":
        p_brand_a = _build_platform_payload(
            "PlatformA",
            "PA-TC10-A",
            "STORE_A_PA",
            "KC-1010",
            [
                {"sku": "SKU-A-GRILL", "qty": 1, "modifiers": [], "allergens": ["DAIRY"]},
                {"sku": "SKU-A-FRYER", "qty": 1, "modifiers": [], "allergens": ["SOY"]},
            ],
        )
        p_brand_b = _build_platform_payload(
            "PlatformB",
            "PB-TC10-B",
            "STORE_B_PB",
            "KC-1020",
            [
                {"sku": "SKU-B-GRILL", "qty": 1, "modifiers": [], "allergens": ["GARLIC"]},
                {"sku": "SKU-B-PACK", "qty": 1, "modifiers": [], "allergens": ["PEANUTS"]},
            ],
        )
        ingest_order("PlatformA", p_brand_a)
        ingest_order("PlatformB", p_brand_b)

        _, state_a = get_scoped_state("BRAND_MANAGER", brand_id="brand-a")
        _, state_b = get_scoped_state("BRAND_MANAGER", brand_id="brand-b")
        _, state_grill = get_scoped_state("LINE_COOK", station_name="GRILL")

        a_brands = {o["brandId"] for o in state_a["orders"]}
        b_brands = {o["brandId"] for o in state_b["orders"]}
        grill_stations = {t["stationName"] for t in state_grill["tasks"]}

        a_leaks = len([o for o in state_a["orders"] if o["brandId"] != "brand-a"])
        b_leaks = len([o for o in state_b["orders"] if o["brandId"] != "brand-b"])
        station_leaks = len([t for t in state_grill["tasks"] if t["stationName"] != "GRILL"])

        conn = get_db()
        try:
            counts = get_db_counts(conn)
        finally:
            conn.close()

        passed = (
            a_brands == {"brand-a"}
            and b_brands == {"brand-b"}
            and grill_stations == {"GRILL"}
            and len(state_grill["tasks"]) == 2
            and a_leaks == 0
            and b_leaks == 0
            and station_leaks == 0
        )
        return {
            "testId": "TC-10",
            "hypothesis": "H6",
            "title": "Role / Brand / Station Isolation (BR-13)",
            "passed": passed,
            "brandAOrdersCount": len(state_a["orders"]),
            "brandBOrdersCount": len(state_b["orders"]),
            "grillTasksCount": len(state_grill["tasks"]),
            "crossBrandLeaks": a_leaks + b_leaks,
            "crossStationLeaks": station_leaks,
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    if test_id == "TC-11":
        # 5 active GRILL orders while KDS is ONLINE
        _RUNTIME_STATE["kds_online"] = True
        for i in range(1, 6):
            p = _build_platform_payload(
                "PlatformA",
                f"PA-TC11-PRE-{i}",
                "STORE_A_PA",
                f"KC-110{i}",
                [{"sku": "SKU-A-GRILL", "qty": 1, "modifiers": [], "allergens": ["DAIRY"]}],
            )
            ingest_order("PlatformA", p)

        # Cut KDS screen connection while 3 more orders arrive
        _RUNTIME_STATE["kds_online"] = False
        for i in range(6, 9):
            p = _build_platform_payload(
                "PlatformB",
                f"PB-TC11-OFF-{i}",
                "STORE_A_PB",
                f"KC-110{i}",
                [{"sku": "SKU-A-GRILL", "qty": 1, "modifiers": [], "allergens": ["DAIRY"]}],
            )
            ingest_order("PlatformB", p)

        # Reconnect and rehydrate GRILL state
        _RUNTIME_STATE["kds_online"] = True
        code_hyd, hydrated = get_scoped_state("LINE_COOK", station_name="GRILL")
        grill_tasks = hydrated.get("tasks", [])
        unique_task_ids = {t["taskId"] for t in grill_tasks}

        conn = get_db()
        try:
            counts = get_db_counts(conn)
        finally:
            conn.close()

        passed = (
            code_hyd == 200
            and len(grill_tasks) == 8
            and len(unique_task_ids) == 8
        )
        return {
            "testId": "TC-11",
            "hypothesis": "H5",
            "title": "KDS Screen Disconnect & Reconnect State Hydration",
            "passed": passed,
            "httpStatus": code_hyd,
            "hydratedGrillTickets": len(grill_tasks),
            "uniqueGrillTickets": len(unique_task_ids),
            "missingTickets": 8 - len(unique_task_ids),
            "duplicateTickets": len(grill_tasks) - len(unique_task_ids),
            "dbCounts": counts,
            "durationMs": round((time.perf_counter() - t0) * 1000, 3),
        }

    return {"testId": test_id, "passed": False, "error": f"Unknown testId: {test_id}"}


def run_poc_test_case(test_id: str) -> tuple[int, dict[str, Any]]:
    """Automated Verification Runner executing TC-01..TC-11 or ALL."""
    norm_id = (test_id or "").strip().upper()
    with _STATE_LOCK:
        if norm_id == "ALL":
            t_start = time.perf_counter()
            results = [_execute_single_test(tid) for tid in ALL_TEST_IDS]
            passed_count = sum(1 for r in results if r.get("passed"))
            return HTTPStatus.OK, {
                "mode": "ALL",
                "totalTests": len(results),
                "passedCount": passed_count,
                "failedCount": len(results) - passed_count,
                "allPassed": passed_count == len(results),
                "totalDurationMs": round((time.perf_counter() - t_start) * 1000, 3),
                "results": results,
            }

        if norm_id in ALL_TEST_IDS:
            res = _execute_single_test(norm_id)
            return HTTPStatus.OK, {
                "mode": "SINGLE",
                "totalTests": 1,
                "passedCount": 1 if res.get("passed") else 0,
                "failedCount": 0 if res.get("passed") else 1,
                "allPassed": bool(res.get("passed")),
                "results": [res],
            }

        return HTTPStatus.BAD_REQUEST, {
            "error": "UNKNOWN_TEST_ID",
            "allowedTestIds": [*ALL_TEST_IDS, "ALL"],
        }


# ==============================================================================
# HTTP Server & Routing
# ==============================================================================
class KitchenConnectHandler(BaseHTTPRequestHandler):
    """HTTP Request Handler serving static console, specs, and REST API endpoints."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
        print(f"[{ts}] {self.address_string()} - {format % args}")

    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, file_path: Path) -> None:
        if not file_path.exists() or not file_path.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "FILE_NOT_FOUND"})
            return
        content = file_path.read_bytes()
        ctype, _ = mimetypes.guess_type(str(file_path))
        if file_path.suffix == ".yaml":
            ctype = "application/yaml; charset=utf-8"
        elif file_path.suffix == ".css":
            ctype = "text/css; charset=utf-8"
        elif file_path.suffix == ".html":
            ctype = "text/html; charset=utf-8"
        elif not ctype:
            ctype = "application/octet-stream"
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def _role_headers(self) -> tuple[str, str | None, str | None]:
        role = self.headers.get("X-Role", "DISPATCHER")
        brand_id = self.headers.get("X-Brand-Id")
        station_name = self.headers.get("X-Station-Name")
        return role, brand_id, station_name

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        # Static Console & API Contracts
        if path in ("/", "/index.html", "/static/index.html"):
            self._send_file(STATIC_DIR / "index.html")
            return
        if path in ("/styles.css", "/static/styles.css"):
            self._send_file(STATIC_DIR / "styles.css")
            return
        if path == "/specs/openapi.yaml":
            self._send_file(SPECS_DIR / "openapi.yaml")
            return
        if path == "/specs/asyncapi.yaml":
            self._send_file(SPECS_DIR / "asyncapi.yaml")
            return
        if path == "/health":
            self._send_json(HTTPStatus.OK, {"status": "ok", "utc": utc_now_iso()})
            return

        # Role-Scoped State Endpoint (BR-13)
        if path == "/api/v1/state":
            role, brand_id, station_name = self._role_headers()
            qs = parse_qs(parsed.query)
            if not brand_id and "brandId" in qs:
                brand_id = qs["brandId"][0]
            if not station_name and "stationName" in qs:
                station_name = qs["stationName"][0]
            code, data = get_scoped_state(role=role, brand_id=brand_id, station_name=station_name)
            self._send_json(code, data)
            return

        # GET /api/v1/orders
        if path == "/api/v1/orders":
            role, brand_id, station_name = self._role_headers()
            code, data = get_scoped_state(role=role, brand_id=brand_id, station_name=station_name)
            if code != 200:
                self._send_json(code, data)
            else:
                self._send_json(HTTPStatus.OK, {"orders": data["orders"], "meta": data["meta"]})
            return

        # GET /api/v1/stations/{stationId}/tasks (KDS state hydration)
        if path.startswith("/api/v1/stations/") and path.endswith("/tasks"):
            parts = path.strip("/").split("/")
            if len(parts) == 5:
                station_token = parts[3].upper()
                code, data = get_scoped_state(role="LINE_COOK", station_name=station_token)
                if code != 200:
                    self._send_json(code, data)
                else:
                    self._send_json(HTTPStatus.OK, {"station": station_token, "tasks": data["tasks"], "orders": data["orders"]})
                return

        # GET /api/v1/analytics/brands/{brandId}/summary
        if path.startswith("/api/v1/analytics/brands/") and path.endswith("/summary"):
            parts = path.strip("/").split("/")
            if len(parts) == 6:
                target_brand = parts[4]
                role, hdr_brand, _ = self._role_headers()
                if role.upper() == "BRAND_MANAGER" and hdr_brand != target_brand:
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "CROSS_BRAND_ANALYTICS_BLOCKED", "rule": "BR-13"})
                    return
                if role.upper() == "LINE_COOK":
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "FORBIDDEN_ROLE", "rule": "BR-13"})
                    return
                conn = get_db()
                try:
                    rows = conn.execute("SELECT * FROM daily_brand_sales WHERE brand_id = ?", (target_brand,)).fetchall()
                    self._send_json(HTTPStatus.OK, {"brandId": target_brand, "summary": [dict(r) for r in rows]})
                finally:
                    conn.close()
                return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "message": str(exc)})
            return

        # POST /api/v1/webhooks/orders/{channelCode}
        if path.startswith("/api/v1/webhooks/orders/"):
            channel_code = path.split("/api/v1/webhooks/orders/", 1)[1].strip("/")
            try:
                code, res = ingest_order(channel_code, body)
                self._send_json(code, res)
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "NORMALIZATION_ERROR", "message": str(exc)})
            return

        # POST /api/v1/orders/{orderId}/handoff
        if path.startswith("/api/v1/orders/") and path.endswith("/handoff"):
            parts = path.strip("/").split("/")
            if len(parts) == 5:
                order_id = parts[3]
                role, _, _ = self._role_headers()
                code, res = verify_handoff(order_id, actor_user_id=role.lower(), actor_role=role)
                self._send_json(code, res)
                return

        # POST /api/v1/wastage
        if path == "/api/v1/wastage":
            role, _, _ = self._role_headers()
            code, res = log_wastage(body, role=role, actor_user_id=role.lower())
            self._send_json(code, res)
            return

        # POC Harness Endpoints
        if path == "/api/v1/poc/run-test":
            test_id = str(body.get("testId") or "")
            code, res = run_poc_test_case(test_id)
            self._send_json(code, res)
            return

        if path == "/api/v1/poc/reset":
            res = reset_transactional_db()
            self._send_json(HTTPStatus.OK, res)
            return

        if path == "/api/v1/poc/outage":
            enabled = bool(body.get("enabled", False))
            with _STATE_LOCK:
                _RUNTIME_STATE["partner_outage"] = enabled
            drain_res = None
            if not enabled:
                drain_res = process_outbound_queue()
            self._send_json(
                HTTPStatus.OK,
                {"partnerOutage": enabled, "drainResult": drain_res},
            )
            return

        if path == "/api/v1/poc/kds-status":
            online = bool(body.get("online", True))
            with _STATE_LOCK:
                _RUNTIME_STATE["kds_online"] = online
            self._send_json(HTTPStatus.OK, {"kdsOnline": online})
            return

        if path == "/api/v1/outbound/process":
            exhaust = bool(body.get("exhaust", False))
            target_order_id = body.get("orderId")
            res = process_outbound_queue(target_order_id=target_order_id, exhaust=exhaust)
            self._send_json(HTTPStatus.OK, res)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_PATCH(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "message": str(exc)})
            return

        # PATCH /api/v1/tasks/{taskId}/status
        if path.startswith("/api/v1/tasks/") and path.endswith("/status"):
            parts = path.strip("/").split("/")
            if len(parts) == 5:
                task_id = parts[3]
                role, _, _ = self._role_headers()
                new_status = str(body.get("status") or "")
                code, res = update_task_status(task_id, new_status, actor_user_id=role.lower(), actor_role=role)
                self._send_json(code, res)
                return

        # PATCH /api/v1/brands/{brandId}/menu-items/{itemId}
        if path.startswith("/api/v1/brands/") and "/menu-items/" in path:
            parts = path.strip("/").split("/")
            if len(parts) == 6 and parts[4] == "menu-items":
                brand_id = parts[3]
                item_id = parts[5]
                role, hdr_brand, _ = self._role_headers()
                code, res = update_menu_item(brand_id, item_id, body, role=role, header_brand_id=hdr_brand)
                self._send_json(code, res)
                return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})


def main() -> None:
    init_db()
    server = ThreadingHTTPServer((HOST, PORT), KitchenConnectHandler)
    server.daemon_threads = True
    print(f"KitchenConnect POC running on http://localhost:{PORT}")
    print(f"SQLite DB initialized at {DB_PATH}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down KitchenConnect POC server...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
