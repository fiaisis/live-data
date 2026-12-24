import json
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from live_data_processor import run_monitor


def _make_run_start(
    name: str = "MERLIN-001",
    start_time_ms: int = 1710000000000,
    detector_ids: list[int] | None = None,
    spectra: list[int] | None = None,
) -> MagicMock:
    run_start = MagicMock()
    run_start.RunName.return_value = name.encode()
    run_start.StartTime.return_value = start_time_ms
    det_map = MagicMock()
    det_map.DetectorIdAsNumpy.return_value = np.array(
        [1, 2] if detector_ids is None else detector_ids
    )
    det_map.SpectrumAsNumpy.return_value = np.array(
        [10, 11] if spectra is None else spectra
    )
    run_start.DetectorSpectrumMap.return_value = det_map
    # Avoid MagicMock auto-creating optional metadata attributes
    del run_start.RunNumber
    del run_start.RunTitle
    del run_start.SampleName
    del run_start.InstrumentName
    return run_start


def _make_redis_client() -> tuple[MagicMock, MagicMock]:
    client = MagicMock()
    pipe = MagicMock()
    client.pipeline.return_value.__enter__.return_value = pipe
    return client, pipe


@patch("live_data_processor.run_monitor.find_latest_run_start")
@patch("live_data_processor.run_monitor.redis.Redis")
@patch("live_data_processor.run_monitor.KafkaConsumer")
def test_main_publishes_initial_run_state(
    mock_kafka_consumer, mock_redis, mock_find_latest
):
    mock_find_latest.return_value = _make_run_start("MERLIN-001", 1710000000000)

    mock_redis_client, pipe = _make_redis_client()
    mock_redis.return_value = mock_redis_client

    first_consumer = MagicMock()
    second_consumer = MagicMock()
    second_consumer.poll.side_effect = [{}, KeyboardInterrupt()]
    mock_kafka_consumer.side_effect = [first_consumer, second_consumer]

    run_monitor.main()

    mock_redis_client.pipeline.assert_called_once_with(transaction=True)
    assert pipe.set.call_count == 2
    summary_key, summary_payload = pipe.set.call_args_list[0].args
    snapshot_key, snapshot_payload = pipe.set.call_args_list[1].args
    assert summary_key == "instrument:MERLIN:current_run"
    assert snapshot_key == "instrument:MERLIN:current_run_snapshot"
    loaded_summary = json.loads(summary_payload)
    assert loaded_summary["run_name"] == "MERLIN-001"
    assert loaded_summary["start_timestamp"] == "2024-03-09 16:00:00"
    assert loaded_summary["start_time_ms"] == 1710000000000
    loaded_snapshot = json.loads(snapshot_payload)
    assert loaded_snapshot["detector_ids"] == [1, 2]
    assert loaded_snapshot["spectra"] == [10, 11]
    pipe.execute.assert_called_once()


@patch("live_data_processor.run_monitor.RunStart.GetRootAsRunStart")
@patch("live_data_processor.run_monitor.get_schema")
@patch("live_data_processor.run_monitor.find_latest_run_start")
@patch("live_data_processor.run_monitor.redis.Redis")
@patch("live_data_processor.run_monitor.KafkaConsumer")
def test_main_detects_new_run_start_message(
    mock_kafka_consumer,
    mock_redis,
    mock_find_latest,
    mock_get_schema,
    mock_get_root,
):
    mock_find_latest.return_value = None

    mock_get_root.return_value = _make_run_start("MERLIN-002", 1710000000000)
    mock_get_schema.return_value = "pl72"

    mock_redis_client, pipe = _make_redis_client()
    mock_redis.return_value = mock_redis_client

    message = MagicMock()
    message.value = b"fake"
    poll_consumer = MagicMock()
    poll_consumer.poll.side_effect = [{None: [message]}, KeyboardInterrupt()]
    mock_kafka_consumer.side_effect = [MagicMock(), poll_consumer]

    run_monitor.main()

    assert pipe.set.call_count == 2
    loaded = json.loads(pipe.set.call_args_list[0].args[1])
    assert loaded["run_name"] == "MERLIN-002"
    loaded_snapshot = json.loads(pipe.set.call_args_list[1].args[1])
    assert loaded_snapshot["detector_ids"] == [1, 2]
    assert loaded_snapshot["spectra"] == [10, 11]
    pipe.execute.assert_called_once()


def test_publish_run_state_skips_run_start_without_detector_map():
    run_start = _make_run_start("MERLIN-003", 1710000000000)
    run_start.DetectorSpectrumMap.return_value = None
    client, pipe = _make_redis_client()

    published = run_monitor._publish_run_state(client, run_start)

    assert published is False
    pipe.set.assert_not_called()
    pipe.execute.assert_not_called()


def test_decode_value_returns_value_for_string():
    """Test that _decode_value returns the value if it's a string."""
    value = "test_string"
    result = run_monitor._decode_value(value)
    assert result == value


def test_extract_run_name_returns_none_for_no_run_start():
    """Test that extract_run_name returns None if run_start is None."""
    result = run_monitor.extract_run_name(None)
    assert result is None


def test_extract_run_name_returns_none_if_raw_name_is_none():
    """Test that extract_run_name returns None if RunName() returns None."""
    mock_run_start = MagicMock()
    mock_run_start.RunName.return_value = None
    result = run_monitor.extract_run_name(mock_run_start)
    assert result is None


def test_run_monitor_main_detects_run_start_message_in_partition_records():
    """Test that _is_run_start_message correctly identifies a run start message."""
    mock_message = MagicMock()
    mock_message.value = b"fake"
    with patch("live_data_processor.run_monitor.get_schema", return_value="pl72"):
        assert run_monitor._is_run_start_message(mock_message) is True

    with patch("live_data_processor.run_monitor.get_schema", return_value="other"):
        assert run_monitor._is_run_start_message(mock_message) is False


@pytest.mark.parametrize(
    "replay_old_run", [False, True], ids=["fresh-group", "resumed-group"]
)
def test_monitor_publishes_new_run_without_reverting_startup_snapshot(replay_old_run):
    initial = _make_run_start("MERLIN-002", 2000)
    replayed = _make_run_start("MERLIN-001", 1000)
    latest = _make_run_start("MERLIN-003", 3000)
    records = [
        MagicMock(value=start)
        for start in ([replayed, latest] if replay_old_run else [initial, latest])
    ]
    consumer = MagicMock()
    consumer.poll.side_effect = [{None: records}, KeyboardInterrupt()]
    client, pipe = _make_redis_client()

    with (
        patch.object(run_monitor, "_discover_latest_run_start", return_value=initial),
        patch.object(run_monitor, "_get_valkey_client", return_value=client),
        patch.object(run_monitor, "KafkaConsumer", return_value=consumer) as factory,
        patch.object(run_monitor, "_is_run_start_message", return_value=True),
        patch.object(
            run_monitor.RunStart,
            "GetRootAsRunStart",
            side_effect=lambda value, _: value,
        ),
    ):
        run_monitor.main()

    assert factory.call_args.kwargs["auto_offset_reset"] == "earliest"
    assert factory.call_args.kwargs["enable_auto_commit"] is False
    summary_names = [
        json.loads(call.args[1])["run_name"]
        for call in pipe.set.call_args_list
        if call.args[0] == "instrument:MERLIN:current_run"
    ]
    snapshot_names = [
        json.loads(call.args[1])["run_name"]
        for call in pipe.set.call_args_list
        if call.args[0] == "instrument:MERLIN:current_run_snapshot"
    ]
    assert summary_names == ["MERLIN-002", "MERLIN-003"]
    assert snapshot_names == ["MERLIN-002", "MERLIN-003"]
    consumer.commit.assert_called_once()


def test_run_monitor_graceful_shutdown_commits_batch_and_closes_consumer():
    """Verify SIGTERM/shutdown_event finishes the active batch, commits, and closes consumer."""
    latest = _make_run_start("MERLIN-004", 4000)
    record = MagicMock(value=latest)
    consumer = MagicMock()

    def poll_and_signal(timeout_ms: int):
        run_monitor._shutdown(15, None)
        return {None: [record]}

    consumer.poll.side_effect = poll_and_signal
    client, _pipe = _make_redis_client()

    with (
        patch.object(run_monitor, "_discover_latest_run_start", return_value=None),
        patch.object(run_monitor, "_get_valkey_client", return_value=client),
        patch.object(run_monitor, "KafkaConsumer", return_value=consumer),
        patch.object(run_monitor, "_is_run_start_message", return_value=True),
        patch.object(
            run_monitor.RunStart,
            "GetRootAsRunStart",
            side_effect=lambda value, _: value,
        ),
    ):
        run_monitor.main()

    consumer.commit.assert_called_once()
    consumer.close.assert_called_once()
