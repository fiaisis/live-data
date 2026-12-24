"""Stream EPICS sample-block updates to Valkey."""

import binascii
import datetime
import json
import logging
import os
import queue
import signal
import threading
import time
import zlib
from contextlib import suppress
from types import FrameType
from typing import Any

import redis
from epics import PV, caget

from live_data_processor.exceptions import SampleLogError

INSTRUMENT = os.environ.get("INSTRUMENT", os.environ.get("INSTRUMENT_NAME", "Unknown Instrument")).upper()
VALKEY_HOST = os.environ.get("VALKEY_HOST", "localhost")
VALKEY_PORT = int(os.environ.get("VALKEY_PORT", "6379"))
VALKEY_CLIENT = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, decode_responses=True)
STREAM_KEY = f"instrument:{INSTRUMENT}:epics_stream"
LATEST_KEY = f"instrument:{INSTRUMENT}:epics_latest"

logger = logging.getLogger(f"internal_{INSTRUMENT}")
logger.setLevel(logging.INFO)
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(asctime)s - INTERNAL - %(message)s"))
    logger.addHandler(_handler)

# EPICS configuration (must be set before any EPICS calls)
os.environ["EPICS_CA_MAX_ARRAY_BYTES"] = "20000"
os.environ["EPICS_CA_ADDR_LIST"] = "130.246.39.152:5066"
os.environ["EPICS_CA_AUTO_ADDR_LIST"] = "NO"

# Type alias for the queue entries
EventT = tuple[str, Any, int]

SHUTDOWN_DRAIN_SECONDS = 2.0
shutdown_event = threading.Event()


def _shutdown(signum: int, frame: FrameType | None) -> None:
    """
    Set the shutdown flag in response to an operating system signal.
    :param signum: The signal number.
    :param frame: The current stack frame, if available.
    :return: None.
    """
    logger.info("Signal %s received, initiating graceful EPICS streamer shutdown…", signum)
    shutdown_event.set()


def dehex_and_decompress(value: bytes) -> bytes:
    """
    Decode and decompress a value returned by the EPICS BlockServer.
    :param value: The hexadecimal representation of the compressed bytes.
    :return: The decompressed bytes.
    """
    # Strip null terminators and trailing whitespace
    clean_value = value.strip(b"\x00 \r\n")
    return zlib.decompress(binascii.unhexlify(clean_value))


def _load_block_names() -> list[str]:
    """Fetch and parse the sample-block names from the EPICS BlockServer."""
    raw = bytes(caget(f"IN:{INSTRUMENT}:CS:BLOCKSERVER:BLOCKNAMES"))
    decoded = dehex_and_decompress(raw).decode()
    return [n.replace("[", "").replace("]", "").replace(" ", "").replace('"', "") for n in decoded.split(",")]


def _make_monitor_callback(event_queue: "queue.Queue[EventT]"):
    """
    Build the callback used by the EPICS monitors.
    :param event_queue: The queue that receives timestamped sample updates.
    :return: The callback to register with each PV.
    """

    def _monitor_callback(pvname=None, value=None, timestamp=None, **kws):
        """
        Queue an EPICS sample update for publication.
        :param pvname: The name of the process variable, if supplied.
        :param value: The sample value.
        :param timestamp: The EPICS timestamp in seconds, if supplied.
        :param kws: Additional callback data supplied by EPICS.
        :return: None.
        """
        if pvname is None:
            return

        # pvname expected: "IN:<INSTRUMENT>:CS:SB:<BLOCK_NAME>"
        try:
            block_name = pvname.rsplit(":", 1)[-1]
        except Exception:
            # Fallback to full pvname if unexpected format
            block_name = pvname

        timestamp_ns = int(float(timestamp) * 1e9) if timestamp else time.time_ns()
        event_queue.put((block_name, value, timestamp_ns))

    return _monitor_callback


def init_pvs(
    event_queue: "queue.Queue[EventT]",
    wait_timeout: float = 1.0,
) -> dict[str, PV]:
    """
    Connect to the sample-block process variables and register update callbacks.
    :param event_queue: The queue that receives updates from the callbacks.
    :param wait_timeout: The connection timeout in seconds per process variable.
    :return: A mapping of block names to connected process variables.
    """
    block_names = _load_block_names()
    pv_map: dict[str, PV] = {}
    instrument = INSTRUMENT

    logger.info("Discovered %d sample blocks for instrument %s", len(block_names), instrument)

    callback = _make_monitor_callback(event_queue)

    for name in block_names:
        pvname = f"IN:{instrument}:CS:SB:{name}"
        pv = PV(
            pvname,
            auto_monitor=True,
            callback=callback,
        )

        # Short connection wait; if it fails, skip this PV
        if not pv.wait_for_connection(timeout=wait_timeout):
            continue

        pv_map[name] = pv

    logger.info("Discovered %d PVs for sample blocks", len(pv_map))
    return pv_map


def _format_timestamp(timestamp_ns: int) -> str:
    """
    Format a timestamp as ISO 8601 in UTC.
    :param timestamp_ns: The timestamp in nanoseconds since the Unix epoch.
    :return: The formatted timestamp.
    """
    dt = datetime.datetime.fromtimestamp(timestamp_ns / 1e9, tz=datetime.UTC)
    return dt.isoformat()


def _write_sample_to_valkey(block_name: str, value: Any, timestamp_ns: int) -> None:
    """
    Write a single EPICS sample update to Valkey stream and latest hash.
    :param block_name: Sample block name.
    :param value: Sample value.
    :param timestamp_ns: Timestamp in nanoseconds since the Unix epoch.
    :return: None.
    :raises SampleLogError: On non-connection Valkey failures.
    """
    if value is None or value == "None":
        return

    ts_str = _format_timestamp(timestamp_ns)
    latest_payload = json.dumps({"value": str(value), "timestamp": ts_str})
    try:
        with VALKEY_CLIENT.pipeline(transaction=True) as pipe:
            pipe.xadd(
                STREAM_KEY,
                {
                    "block_name": block_name,
                    "value": str(value),
                    "timestamp": ts_str,
                },
                maxlen=10000,  # Keep only the last 10000 entries
            )
            pipe.hset(LATEST_KEY, block_name, latest_payload)
            pipe.execute()
    except Exception as exc:
        # Determine if this is a connection-related error from redis. Different
        # redis client implementations may expose the exception under different
        # symbols, and some test doubles may raise generic Exceptions — be explicit
        # about what should be treated as a transient connection failure.
        conn_exc = getattr(redis, "ConnectionError", None)

        # Treat as connection error if it's an instance of the redis ConnectionError
        # or if the exception class name indicates a connection-related failure
        # (covers some mocked or vendored implementations that may use different
        # exception classes but keep 'Connection' in the name).
        exc_class_name = getattr(exc, "__class__", type(exc)).__name__
        if (conn_exc is not None and isinstance(exc, conn_exc)) or ("Connection" in exc_class_name):
            logger.error("Lost connection to Valkey, Retrying...")
            # Best-effort sleep; suppress any errors to avoid stopping the streamer
            with suppress(Exception):
                time.sleep(1)
            return

        # Non-connection errors are fatal for writing to Valkey
        logger.exception("Failed to write to Valkey stream.")
        raise SampleLogError("Failed to write to Valkey stream.") from exc


def _stop_pvs(pv_map: dict[str, PV]) -> None:
    """Stop EPICS monitor callbacks and disconnect PVs during shutdown."""
    for pv in pv_map.values():
        with suppress(Exception):
            pv.clear_callbacks()
        with suppress(Exception):
            pv.disconnect()


def _drain_event_queue(event_queue: "queue.Queue[EventT]", max_seconds: float = SHUTDOWN_DRAIN_SECONDS) -> None:
    """Drain queued EPICS samples into Valkey for a bounded time during shutdown."""
    deadline = time.monotonic() + max_seconds
    while time.monotonic() < deadline:
        try:
            block_name, value, timestamp_ns = event_queue.get_nowait()
        except queue.Empty:
            break
        with suppress(Exception):
            _write_sample_to_valkey(block_name, value, timestamp_ns)


def main(wait_timeout: float = 1.0) -> None:
    """
    Discover EPICS process variables and stream their updates to Valkey.
    :param wait_timeout: The connection timeout in seconds per process variable.
    :return: None.
    :raises SampleLogError: If no process variables can be discovered or publication fails fatally.
    """
    # Per-process state lives here
    event_queue: queue.Queue[EventT] = queue.Queue()
    shutdown_event.clear()
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    logger.info("Starting EPICS streamer for instrument %s", INSTRUMENT)

    try:
        pv_map = init_pvs(event_queue=event_queue, wait_timeout=wait_timeout)
        if not pv_map:
            logger.critical("Discovered no PVs, NO EPICS VALUES WILL BE STREAMED - Reduction will be useless")
            raise SampleLogError("No PVs were discovered, therefore no epics values will be streamed.")
    except Exception as exc:
        logger.critical("Failed to discover any PVs, NO EPICS VALUES WILL BE STREAMED - Reduction will be useless")
        raise SampleLogError("Failed to discover any PVs, therefore no epics values will be streamed.") from exc

    logger.info("EPICS streamer initialized, writing to Valkey stream %s", STREAM_KEY)
    try:
        # Use a local loop; do not spawn extra threads in the child process for simplicity
        while not shutdown_event.is_set():
            try:
                block_name, value, timestamp_ns = event_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            _write_sample_to_valkey(block_name, value, timestamp_ns)
    finally:
        _stop_pvs(pv_map)
        if shutdown_event.is_set():
            _drain_event_queue(event_queue)


if __name__ == "__main__":
    main()
