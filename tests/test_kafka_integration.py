"""Against a real Kafka broker and schema registry. CI runs these with Redpanda.

Set ADLAKE_KAFKA_BOOTSTRAP and ADLAKE_SCHEMA_REGISTRY to run them locally.
"""

import json
import os
import uuid

import pytest

from adlake.billing import Billing
from adlake.contracts import BEACON_AVRO, schema_json
from adlake.generator import generate
from adlake.registry import HttpRegistry, SchemaRejected
from adlake.source import KafkaLog, publish
from adlake.stream import CrashInjected, StreamProcessor
from adlake.tables import catalog

BOOTSTRAP = os.environ.get("ADLAKE_KAFKA_BOOTSTRAP")
REGISTRY = os.environ.get("ADLAKE_SCHEMA_REGISTRY")

pytestmark = pytest.mark.skipif(
    not (BOOTSTRAP and REGISTRY), reason="needs a Kafka broker and a schema registry"
)


def evolved(change):
    schema = json.loads(json.dumps(BEACON_AVRO))
    change(schema["fields"])
    return json.dumps(schema)


def test_registry_enforces_backward_compatibility():
    registry = HttpRegistry(REGISTRY)
    subject = f"contract-test-{uuid.uuid4().hex[:8]}-value"
    registry.set_compatibility(subject, "BACKWARD")
    registry.register(subject, schema_json())

    optional = evolved(
        lambda f: f.append({"name": "creative_id", "type": ["null", "string"], "default": None})
    )
    assert registry.is_compatible(subject, optional)
    registry.register(subject, optional)

    required = evolved(lambda f: f.append({"name": "region", "type": "string"}))
    assert not registry.is_compatible(subject, required)
    with pytest.raises(SchemaRejected):
        registry.register(subject, required)


def test_stream_from_kafka_survives_a_crash_and_bills_exactly(tmp_path):
    from confluent_kafka.admin import AdminClient, NewTopic

    topic = f"ad_beacons_{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})  # keep a reference until it's done
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result()

    ds = generate(seed=5, days=2, requests_per_day=300, viewers=60, simulate_ctv_outage=True)
    rows = sorted(
        (r for b in ds.batches for r in b.beacons.to_pylist()),
        key=lambda r: (r["received_ts"], r["beacon_id"]),
    )
    registry = HttpRegistry(REGISTRY)
    sent = publish(rows, registry, bootstrap=BOOTSTRAP, topic=topic)
    assert sent == len(rows)

    cat = catalog(tmp_path / "wh")
    with pytest.raises(CrashInjected):
        StreamProcessor(cat, KafkaLog(BOOTSTRAP, topic), ds.campaigns, crash=("load", 10)).run()
    StreamProcessor(cat, KafkaLog(BOOTSTRAP, topic), ds.campaigns).run()

    assert Billing(cat).invoices() == ds.true_impressions
    raw = cat.load_table("ads.raw_beacons").scan().to_arrow()
    assert raw.num_rows == ds.total_beacons
