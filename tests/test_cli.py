"""Exercise the same CLI used in the quick start, including very small samples."""

import subprocess
import sys

import pytest

from adlake.cli import main
from adlake.generator import generate
from adlake.maintenance import compact, file_stats, remove_orphan_files
from adlake.registry import LocalRegistry
from adlake.source import MemoryLog, publish


@pytest.fixture(autouse=True)
def local_only(monkeypatch):
    monkeypatch.delenv("ADLAKE_REST_URI", raising=False)


@pytest.mark.parametrize(
    "args",
    [
        ["demo", "--days", "0"],
        ["demo", "--requests", "-1"],
        ["stream-demo", "--requests", "0"],
        ["stream-demo", "--days", "-1"],
        ["stream-demo", "--partitions", "0"],
        ["stream-demo", "--crash-at", "0"],
        ["stream-demo", "--days", "1", "--requests", "1", "--crash-at", "2"],
    ],
)
def test_invalid_options_leave_warehouse_untouched(args, tmp_path, capsys):
    root = tmp_path / "existing"
    root.mkdir()
    receipt = root / "keep.txt"
    receipt.write_text("keep")
    with pytest.raises(SystemExit) as error:
        main([*args, "--warehouse", str(root)])
    assert error.value.code == 2
    assert "error:" in capsys.readouterr().err
    assert list(root.iterdir()) == [receipt] and receipt.read_text() == "keep"


@pytest.mark.parametrize("command", ["demo", "stream-demo"])
@pytest.mark.parametrize(("seed", "count"), [(7, 0), (5, 1)])
def test_one_request_preserves_existing_files(command, seed, count, tmp_path, capsys):
    root = tmp_path / "existing warehouse"
    root.mkdir()
    receipt = root / "catalog.db"
    receipt.write_text("keep")
    assert (
        main(
            [
                command,
                "--warehouse",
                str(root),
                "--seed",
                str(seed),
                "--days",
                "1",
                "--requests",
                "1",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    assert f"{count} true" in out and "0 failed checks" in out
    assert "[FAIL]" not in out
    if command == "stream-demo":
        assert "Crashed after publishing batch 1" in out and "Stored offsets: {}" in out
    assert receipt.read_text() == "keep"
    assert len(list(root.glob("adlake-run-*/catalog.db"))) == 1


def test_one_day_checks_single_partition(tmp_path, capsys):
    assert (
        main(["demo", "--warehouse", str(tmp_path / "data"), "--days", "1", "--requests", "30"])
        == 0
    )
    assert "across 1 event day" in capsys.readouterr().out


def test_empty_snapshot_maintenance(tables):
    raw, fact, _ = tables
    for table in (raw, fact):
        assert file_stats(table).data_files == 0
        assert compact(table).days_rewritten == 0
        assert remove_orphan_files(table, older_than_seconds=0).orphan_files_removed == 0


def test_custom_topic_uses_its_own_subject():
    registry = LocalRegistry()
    rows = generate(days=1, requests_per_day=1).batches[0].beacons.to_pylist()
    publish(rows, registry, sink=MemoryLog(), topic="demo_test")
    assert set(registry.subjects) == {"demo_test-value"}


def test_module_smoke_from_other_directory(tmp_path):
    result = subprocess.run(
        [sys.executable, "-I", "-m", "adlake", "smoke"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "A corrupted batch is rejected" in result.stdout
    assert "216 billed, 216 true" in result.stdout
    assert "0 failed checks" in result.stdout
    assert not list(tmp_path.iterdir())


def test_smoke_refuses_remote_catalog(monkeypatch, capsys):
    monkeypatch.setenv("ADLAKE_REST_URI", "http://localhost:1")
    with pytest.raises(SystemExit) as error:
        main(["smoke"])
    assert error.value.code == 2
    assert "Unset ADLAKE_REST_URI" in capsys.readouterr().err
