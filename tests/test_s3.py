"""The same pipeline on S3, against an in-process S3 emulator (moto).

Maintenance and the erasure proof list, read and delete real objects here, so this
checks that nothing assumes a local disk.
"""

import uuid

import pytest

moto_server = pytest.importorskip("moto.server")

from adlake.generator import generate  # noqa: E402
from adlake.load import load_batch  # noqa: E402
from adlake.maintenance import cleanup, compact  # noqa: E402
from adlake.privacy import erase_viewer, files_holding, manifests_holding  # noqa: E402
from adlake.tables import DemoError, demo_catalog, ensure_tables, ledger  # noqa: E402
from tests.conftest import billing  # noqa: E402


@pytest.fixture
def s3(monkeypatch):
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("ADLAKE_S3_ENDPOINT", f"http://{host}:{port}")
    monkeypatch.delenv("ADLAKE_REST_URI", raising=False)
    from pyarrow import fs

    fs.S3FileSystem(
        access_key="test",
        secret_key="test",
        region="us-east-1",
        endpoint_override=f"{host}:{port}",
        scheme="http",
        allow_bucket_creation=True,
    ).create_dir("lake")
    yield f"s3://lake/{uuid.uuid4().hex}"
    server.stop()


def test_load_maintain_and_erase_on_object_storage(s3):
    ds = generate(
        seed=3,
        days=1,
        requests_per_day=150,
        viewers=30,
        batch_minutes=180,
        simulate_ctv_outage=True,
    )
    _, cat = demo_catalog(s3)
    raw, fact = ensure_tables(cat)
    led = ledger(cat)
    for b in ds.batches:
        assert load_batch(raw, fact, led, b).status == "published"
    with pytest.raises(DemoError, match="ADLAKE_NAMESPACE"):
        demo_catalog(s3)
    fact.refresh()
    assert billing(fact) == ds.true_impressions

    assert compact(raw, min_files_per_day=2).rows_identical
    assert cleanup(raw, older_than_seconds=0).orphan_files_removed > 0

    fact.refresh()
    viewer = min(fact.scan().to_arrow().column("viewer_id").to_pylist())
    assert files_holding([raw, fact], viewer) > 0
    report = erase_viewer([raw, fact], viewer)
    assert report.rows_still_reachable_by_time_travel > 0
    assert report.erased
    assert files_holding([raw, fact], viewer) == 0
    assert manifests_holding([raw, fact], viewer) == 0
