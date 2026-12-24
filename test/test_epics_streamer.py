import json
import zlib
from unittest.mock import MagicMock, patch

import pytest
import redis

from live_data_processor.exceptions import SampleLogError
from live_data_processor.epics_streamer import dehex_and_decompress, main


@pytest.fixture
def valkey_client_mock(monkeypatch):
    """
    Replace the Valkey client and use a fixed timestamp for EPICS updates.
    :param monkeypatch: The pytest fixture used to replace module attributes.
    :return: The mock Valkey client.
    """
    client = MagicMock()
    monkeypatch.setattr("live_data_processor.epics_streamer.VALKEY_CLIENT", client)
    monkeypatch.setattr(
        "live_data_processor.epics_streamer._format_timestamp",
        lambda ts: "2023-11-14T22:13:20+00:00",
    )
    return client


@patch("live_data_processor.epics_streamer.init_pvs")
def test_main_valkey_xadd(mock_init_pvs, valkey_client_mock):
    """Test that the main loop reads from the event queue and calls Valkey XADD."""
    mock_init_pvs.return_value = {"pv1": MagicMock()}

    mock_queue = MagicMock()
    # Simulate queue returning an item, then raising Exception to break the infinite loop
    mock_queue.get.side_effect = [
        ("TestBlock", 42.5, 1700000000000000000),
        Exception("Break loop"),
    ]

    # Prevent logger from creating Valkey handlers that use queue.Queue
    with patch(
        "live_data_processor.epics_streamer.logger",
        return_value=MagicMock(),
    ):
        with patch(
            "live_data_processor.epics_streamer.queue.Queue", return_value=mock_queue
        ):
            with pytest.raises(Exception, match="Break loop"):
                main()

    valkey_client_mock.pipeline.assert_called_once_with(transaction=True)
    pipe = valkey_client_mock.pipeline.return_value.__enter__.return_value
    pipe.xadd.assert_called_once()
    args, kwargs = pipe.xadd.call_args
    # args[0] is STREAM_KEY, args[1] is the fields dict
    assert "epics_stream" in args[0]
    fields = args[1]
    assert fields["block_name"] == "TestBlock"
    assert fields["value"] == "42.5"
    assert fields["timestamp"] == "2023-11-14T22:13:20+00:00"
    assert kwargs["maxlen"] == 10000

    pipe.hset.assert_called_once()
    hset_args, _ = pipe.hset.call_args
    assert "epics_latest" in hset_args[0]
    assert hset_args[1] == "TestBlock"
    assert json.loads(hset_args[2]) == {
        "value": "42.5",
        "timestamp": "2023-11-14T22:13:20+00:00",
    }
    pipe.execute.assert_called_once()


@patch("live_data_processor.epics_streamer.init_pvs")
def test_main_valkey_connection_error_handled(mock_init_pvs, valkey_client_mock):
    """Test that Valkey connection errors are caught and logged."""
    mock_init_pvs.return_value = {"pv1": MagicMock()}

    mock_queue = MagicMock()
    mock_queue.get.side_effect = [
        ("TestBlock", 42.5, 1700000000000000000),
        Exception("Break loop"),
    ]

    # Force pipeline execute to raise a ConnectionError, which should be caught and sleep for 1 sec
    pipe = valkey_client_mock.pipeline.return_value.__enter__.return_value
    pipe.execute.side_effect = redis.ConnectionError("Connection lost")

    # Prevent logger from creating Valkey handlers that use queue.Queue
    with patch(
        "live_data_processor.epics_streamer.logger",
        return_value=MagicMock(),
    ):
        with patch(
            "live_data_processor.epics_streamer.queue.Queue", return_value=mock_queue
        ):
            with patch("live_data_processor.epics_streamer.time.sleep") as mock_sleep:
                with pytest.raises(Exception, match="Break loop"):
                    main()
                mock_sleep.assert_called_once_with(1)


@patch("live_data_processor.epics_streamer.init_pvs")
def test_main_valkey_other_error_raises(mock_init_pvs, valkey_client_mock):
    """Test that non-connection Valkey errors raise SampleLogError."""
    mock_init_pvs.return_value = {"pv1": MagicMock()}

    mock_queue = MagicMock()
    mock_queue.get.side_effect = [
        ("TestBlock", 42.5, 1700000000000000000),
        Exception("Break loop"),
    ]

    pipe = valkey_client_mock.pipeline.return_value.__enter__.return_value
    pipe.execute.side_effect = Exception("Unexpected error")

    # Prevent logger from creating Valkey handlers that use queue.Queue
    with patch(
        "live_data_processor.epics_streamer.logger",
        return_value=MagicMock(),
    ):
        with patch(
            "live_data_processor.epics_streamer.queue.Queue", return_value=mock_queue
        ):
            with pytest.raises(
                SampleLogError, match="Failed to write to Valkey stream"
            ):
                main()


def test_dehex_and_decompress_strips_null_terminators_and_trailing_whitespace():
    expected = b"block names"
    value = zlib.compress(expected).hex().encode() + b"\x00 \r\n"

    assert dehex_and_decompress(value) == expected


def test_dehex_and_decompress_without_null_terminator():
    expected = b"block names"
    value = zlib.compress(expected).hex().encode()

    assert dehex_and_decompress(value) == expected


@patch("live_data_processor.epics_streamer.init_pvs")
def test_main_graceful_shutdown_stops_pvs_and_drains_queue(
    mock_init_pvs, valkey_client_mock
):
    """Verify SIGTERM stops PV monitors and drains queued samples into Valkey."""
    import queue

    from live_data_processor import epics_streamer

    pv_mock = MagicMock()
    mock_init_pvs.return_value = {"pv1": pv_mock}
    real_queue: queue.Queue = queue.Queue()
    real_queue.put(("QueuedBlock", 99.0, 1700000000000000000))

    def init_and_signal(event_queue, wait_timeout=1.0):
        epics_streamer._shutdown(15, None)
        return {"pv1": pv_mock}

    mock_init_pvs.side_effect = init_and_signal

    with patch(
        "live_data_processor.epics_streamer.queue.Queue", return_value=real_queue
    ):
        main()

    pv_mock.clear_callbacks.assert_called_once()
    pv_mock.disconnect.assert_called_once()
    pipe = valkey_client_mock.pipeline.return_value.__enter__.return_value
    pipe.xadd.assert_called_once()
    assert pipe.xadd.call_args.args[1]["block_name"] == "QueuedBlock"
