"""Tests for Valkey run snapshot serialization and loading."""

import json
from unittest.mock import MagicMock

import pytest

from live_data_processor.run_snapshot import (
    RunSnapshot,
    current_run_key,
    current_run_snapshot_key,
    load_newer_run_snapshot,
    load_run_snapshot,
    parse_run_summary,
)


def _sample_snapshot(
    run_name: str = "MERLIN00075500",
    start_time_ms: int = 1_795_686_879_000,
) -> RunSnapshot:
    return RunSnapshot(
        run_name=run_name,
        start_time_ms=start_time_ms,
        start_timestamp="2026-11-26 09:54:39",
        detector_ids=(1, 2, 3),
        spectra=(10, 10, 11),
        metadata={"instrumentName": "MERLIN"},
    )


def test_run_snapshot_round_trip():
    snapshot = _sample_snapshot()
    raw = snapshot.to_snapshot_json()

    restored = RunSnapshot.from_json(raw)

    assert restored == snapshot
    summary = json.loads(snapshot.to_summary_json())
    assert summary == {
        "run_name": "MERLIN00075500",
        "start_timestamp": "2026-11-26 09:54:39",
        "start_time_ms": 1_795_686_879_000,
        "instrumentName": "MERLIN",
    }
    assert "detector_ids" not in summary
    assert "spectra" not in summary


@pytest.mark.parametrize(
    "raw",
    [
        None,
        "not-json",
        json.dumps(["not", "a", "dict"]),
        json.dumps(
            {"run_name": "", "start_time_ms": 1000, "detector_ids": [1], "spectra": [1]}
        ),
        json.dumps(
            {
                "run_name": "MERLIN1",
                "start_time_ms": 0,
                "detector_ids": [1],
                "spectra": [1],
            }
        ),
        json.dumps(
            {
                "run_name": "MERLIN1",
                "start_time_ms": True,
                "detector_ids": [1],
                "spectra": [1],
            }
        ),
        json.dumps(
            {
                "run_name": "MERLIN1",
                "start_time_ms": 1000,
                "detector_ids": [],
                "spectra": [],
            }
        ),
        json.dumps(
            {
                "run_name": "MERLIN1",
                "start_time_ms": 1000,
                "detector_ids": [1, 2],
                "spectra": [1],
            }
        ),
        json.dumps(
            {
                "run_name": "MERLIN1",
                "start_time_ms": 1000,
                "detector_ids": ["1"],
                "spectra": [1],
            }
        ),
    ],
)
def test_run_snapshot_from_json_rejects_invalid_payloads(raw):
    assert RunSnapshot.from_json(raw) is None


def test_parse_run_summary_handles_current_and_legacy_payloads():
    assert parse_run_summary(
        json.dumps({"run_name": "MERLIN1", "start_time_ms": 2000})
    ) == ("MERLIN1", 2000)
    assert parse_run_summary(json.dumps({"run_name": "MERLIN1"})) == ("MERLIN1", None)
    assert parse_run_summary(None) is None
    assert parse_run_summary("bad-json") is None
    assert (
        parse_run_summary(json.dumps({"run_name": "MERLIN1", "start_time_ms": -5}))
        is None
    )


def test_load_run_snapshot_reads_snapshot_key():
    snapshot = _sample_snapshot()
    client = MagicMock()
    client.get.return_value = snapshot.to_snapshot_json()

    result = load_run_snapshot(client, "merlin")

    assert result == snapshot
    client.get.assert_called_once_with(current_run_snapshot_key("MERLIN"))


def test_load_newer_run_snapshot_skips_full_fetch_when_unchanged_or_stale():
    current = _sample_snapshot("MERLIN00075500", 2000)
    client = MagicMock()

    # Same run name
    client.get.return_value = json.dumps(
        {"run_name": "MERLIN00075500", "start_time_ms": 2000}
    )
    assert load_newer_run_snapshot(client, "MERLIN", current) is None
    client.get.assert_called_once_with(current_run_key("MERLIN"))

    # Stale timestamp
    client.get.reset_mock()
    client.get.return_value = json.dumps(
        {"run_name": "MERLIN00075499", "start_time_ms": 1000}
    )
    assert load_newer_run_snapshot(client, "MERLIN", current) is None
    client.get.assert_called_once_with(current_run_key("MERLIN"))


def test_load_newer_run_snapshot_fetches_full_snapshot_on_new_run():
    current = _sample_snapshot("MERLIN00075500", 2000)
    newer = _sample_snapshot("MERLIN00075501", 3000)
    client = MagicMock()
    client.get.side_effect = [newer.to_summary_json(), newer.to_snapshot_json()]

    result = load_newer_run_snapshot(client, "MERLIN", current)

    assert result == newer
    assert [call.args[0] for call in client.get.call_args_list] == [
        current_run_key("MERLIN"),
        current_run_snapshot_key("MERLIN"),
    ]


def test_load_newer_run_snapshot_rejects_missing_or_stale_full_snapshot():
    current = _sample_snapshot("MERLIN00075500", 2000)
    stale = _sample_snapshot("MERLIN00075499", 1500)
    client = MagicMock()

    # Summary has legacy format (no start_time_ms), but full snapshot is missing
    client.get.side_effect = [json.dumps({"run_name": "MERLIN00075501"}), None]
    assert load_newer_run_snapshot(client, "MERLIN", current) is None

    # Summary has legacy format, full snapshot is stale
    client.get.side_effect = [
        json.dumps({"run_name": "MERLIN00075499"}),
        stale.to_snapshot_json(),
    ]
    assert load_newer_run_snapshot(client, "MERLIN", current) is None
