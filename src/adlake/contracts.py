"""The beacon contract: an Avro schema and the Confluent wire format.

Producers and consumers agree on this schema through a schema registry. Every
message on the topic is:

    byte 0      magic byte, always 0
    bytes 1-4   schema id from the registry, big-endian
    bytes 5-    the beacon, Avro binary encoded

The registry holds every version of the schema and refuses a new version that
would break existing readers (BACKWARD compatibility). A new optional field with
a default is allowed. Removing a field, or adding a required one, is refused.
"""

from __future__ import annotations

import io
import json
import struct
from datetime import UTC, datetime

import fastavro

SUBJECT = "ad_beacons-value"
TOPIC = "ad_beacons"

BEACON_AVRO = {
    "type": "record",
    "name": "AdBeacon",
    "namespace": "com.adlake",
    "doc": "One beacon fired by a playback device during an ad.",
    "fields": [
        {"name": "beacon_id", "type": "string"},
        {"name": "impression_id", "type": ["null", "string"], "default": None},
        {"name": "ad_request_id", "type": "string"},
        {"name": "campaign_id", "type": ["null", "string"], "default": None},
        {"name": "viewer_id", "type": ["null", "string"], "default": None},
        {"name": "device_type", "type": ["null", "string"], "default": None},
        {
            "name": "event_type",
            "type": {
                "type": "enum",
                "name": "EventType",
                "symbols": [
                    "ad_request",
                    "impression_start",
                    "quartile_25",
                    "quartile_50",
                    "quartile_75",
                    "ad_complete",
                    "ad_skip",
                ],
            },
        },
        {"name": "event_ts", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "received_ts", "type": {"type": "long", "logicalType": "timestamp-micros"}},
    ],
}

PARSED = fastavro.parse_schema(BEACON_AVRO)
MAGIC = 0


def schema_json() -> str:
    return json.dumps(BEACON_AVRO)


def _naive_utc(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo else value


def encode(beacon: dict, schema_id: int) -> bytes:
    """Encode one beacon in the Confluent wire format. Raises if it breaks the schema."""
    record = dict(beacon)
    for key in ("event_ts", "received_ts"):
        record[key] = record[key].replace(tzinfo=UTC)
    out = io.BytesIO()
    out.write(struct.pack(">bI", MAGIC, schema_id))
    fastavro.schemaless_writer(out, PARSED, record)
    return out.getvalue()


def decode(message: bytes, writer_schemas: dict[int, dict] | None = None) -> tuple[int, dict]:
    """Decode a wire-format message. Returns (schema id, beacon)."""
    magic, schema_id = struct.unpack(">bI", message[:5])
    if magic != MAGIC:
        raise ValueError(f"unknown magic byte {magic}")
    writer = (writer_schemas or {}).get(schema_id, PARSED)
    record = fastavro.schemaless_reader(io.BytesIO(message[5:]), writer, PARSED)
    for key in ("event_ts", "received_ts"):
        record[key] = _naive_utc(record[key])
    return schema_id, record
