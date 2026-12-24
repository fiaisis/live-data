"""
Run monitor for Live Data Processor.

This lightweight script watches the instrument-specific Kafka <instrument>_runInfo
topic and publishes run state changes to Valkey. It is intentionally small and
isolated so that Kafka consumer network handling does not run inside the main
Mantid data reduction loop.
"""

import logging
import os
import signal
import threading
from types import FrameType
from typing import Any

import redis
from kafka import KafkaConsumer
from streaming_data_types.fbschemas.run_start_pl72.RunStart import RunStart
from streaming_data_types.utils import get_schema

from live_data_processor.kafka_io import datetime_from_record_timestamp, find_latest_run_start
from live_data_processor.run_snapshot import (
    RunSnapshot,
    current_run_key,
    current_run_snapshot_key,
)

INSTRUMENT = os.environ.get("INSTRUMENT", os.environ.get("INSTRUMENT_NAME", "MERLIN")).upper()
VALKEY_HOST = os.environ.get("VALKEY_HOST", "localhost")
VALKEY_PORT = int(os.environ.get("VALKEY_PORT", "6379"))
KAFKA_IP = os.environ.get("KAFKA_IP", "livedata.isis.cclrc.ac.uk")
KAFKA_PORT = int(os.environ.get("KAFKA_PORT", "31092"))
RUN_MONITOR_GROUP = os.environ.get("RUN_MONITOR_GROUP", f"{INSTRUMENT}_run_monitor")
POLL_TIMEOUT_MS = int(os.environ.get("RUN_MONITOR_POLL_TIMEOUT_MS", "1000"))

RUNINFO_TOPIC = f"{INSTRUMENT}_runInfo"
CURRENT_RUN_KEY = current_run_key(INSTRUMENT)
CURRENT_RUN_SNAPSHOT_KEY = current_run_snapshot_key(INSTRUMENT)

shutdown_event = threading.Event()


def _shutdown(signum: int, frame: FrameType | None) -> None:
    """
    Set the shutdown flag in response to an operating system signal.
    :param signum: The signal number.
    :param frame: The current stack frame, if available.
    :return: None.
    """
    logger.info("Signal %s received, initiating graceful Run Monitor shutdown…", signum)
    shutdown_event.set()


logger = logging.getLogger(f"internal_run_monitor_{INSTRUMENT}")
logger.setLevel(logging.INFO)
if not logger.hasHandlers():
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(asctime)s - INTERNAL - %(message)s"))
    logger.addHandler(_handler)


def _decode_value(value: Any) -> str:
    """
    Convert a FlatBuffers field to text for JSON publication.
    :param value: The field value to decode or convert to text.
    :return: The field as a string.
    """
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def extract_run_name(run_start: RunStart | None) -> str | None:
    """
    Extract the run name from a Kafka RunStart record.
    :param run_start: The decoded RunStart record, if available.
    :return: The run name as text, or None if the record or name is missing.
    """
    if run_start is None:
        return None

    raw_name = run_start.RunName()
    if raw_name is None:
        return None
    decoded_name = _decode_value(raw_name)
    return str(decoded_name)


def _extract_detector_spectrum_map(run_start: RunStart) -> tuple[tuple[int, ...], tuple[int, ...]] | None:
    """
    Extract detector IDs and spectrum numbers from a Kafka RunStart record.
    :param run_start: The decoded Kafka RunStart record.
    :return: Tuple of (detector_ids, spectra), or None if missing or mismatched.
    """
    det_spec_map = run_start.DetectorSpectrumMap()
    if det_spec_map is None:
        return None
    raw_detector_ids = det_spec_map.DetectorIdAsNumpy()
    raw_spectra = det_spec_map.SpectrumAsNumpy()
    detector_ids = tuple(int(v) for v in raw_detector_ids.tolist())
    spectra = tuple(int(v) for v in raw_spectra.tolist())
    if not detector_ids or len(detector_ids) != len(spectra):
        return None
    return detector_ids, spectra


def _build_snapshot(run_start: RunStart) -> RunSnapshot | None:
    """
    Build a complete Valkey run snapshot from a Kafka RunStart record.
    :param run_start: The decoded Kafka RunStart record.
    :return: A RunSnapshot ready for publication, or None if required fields are missing.
    """
    run_name = extract_run_name(run_start)
    start_time_ms = int(run_start.StartTime())
    det_spec = _extract_detector_spectrum_map(run_start)
    if not run_name or start_time_ms <= 0 or det_spec is None:
        return None

    detector_ids, spectra = det_spec
    metadata: dict[str, str] = {}
    for attribute in ("RunNumber", "RunTitle", "SampleName", "InstrumentName"):
        if hasattr(run_start, attribute):
            value = getattr(run_start, attribute)()
            if value is not None:
                metadata[attribute[0].lower() + attribute[1:]] = _decode_value(value)

    return RunSnapshot(
        run_name=run_name,
        start_time_ms=start_time_ms,
        start_timestamp=datetime_from_record_timestamp(start_time_ms),
        detector_ids=detector_ids,
        spectra=spectra,
        metadata=metadata,
    )


def _get_valkey_client() -> redis.Redis:
    """Create a Valkey client that decodes responses as text."""
    return redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, decode_responses=True)


def _get_base_kafka_config() -> dict[str, object]:
    """Return the Kafka settings shared by the discovery and monitor consumers."""
    return {
        "bootstrap_servers": f"{KAFKA_IP}:{KAFKA_PORT}",
        "auto_offset_reset": "latest",
        "enable_auto_commit": True,
        "request_timeout_ms": 70000,
        "session_timeout_ms": 60000,
        "security_protocol": "PLAINTEXT",
        "api_version_auto_timeout_ms": 60000,
    }


def _publish_run_state(valkey_client: redis.Redis, run_start: RunStart) -> bool:
    """
    Publish the current-run summary and full workspace snapshot atomically to Valkey.
    :param valkey_client: The Valkey connection.
    :param run_start: The decoded RunStart record to publish.
    :return: True if the snapshot was valid and published, False otherwise.
    """
    snapshot = _build_snapshot(run_start)
    if snapshot is None:
        logger.warning("Skipping incomplete RunStart record (missing run name, start time, or detector map)")
        return False

    summary_json = snapshot.to_summary_json()
    snapshot_json = snapshot.to_snapshot_json()
    logger.info(
        "Publishing run state to %s and %s: %s (%d detector mappings)",
        CURRENT_RUN_KEY,
        CURRENT_RUN_SNAPSHOT_KEY,
        snapshot.to_summary_dict(),
        len(snapshot.detector_ids),
    )
    with valkey_client.pipeline(transaction=True) as pipe:
        pipe.set(CURRENT_RUN_KEY, summary_json)
        pipe.set(CURRENT_RUN_SNAPSHOT_KEY, snapshot_json)
        pipe.execute()
    return True


def _discover_latest_run_start() -> RunStart | None:
    """
    Read the latest run start with a short-lived Kafka consumer.
    :return: The latest RunStart record, or None if the records inspected contain no run start.
    """
    temp_config = _get_base_kafka_config()
    temp_config["consumer_timeout_ms"] = 10000
    consumer = KafkaConsumer(RUNINFO_TOPIC, **temp_config)
    try:
        return find_latest_run_start(consumer, INSTRUMENT)
    finally:
        consumer.close()


def _configure_consumer() -> KafkaConsumer:
    """
    Subscribe to the instrument's run-info topic with automatic commits disabled.
    :return: The Kafka consumer for the run-monitor group.
    """
    kafka_config = _get_base_kafka_config()
    # A new group must see records published between discovery and its first poll.
    kafka_config.update(group_id=RUN_MONITOR_GROUP, auto_offset_reset="earliest", enable_auto_commit=False)
    consumer = KafkaConsumer(**kafka_config)
    consumer.subscribe([RUNINFO_TOPIC])
    return consumer


def _is_run_start_message(message: Any) -> bool:
    """
    Check whether the Kafka message uses the RunStart schema.

    The RunStart FlatBuffers schema declares `pl72` as its file identifier.

    :param message: The Kafka record to inspect.
    :return: True if the payload has the RunStart schema identifier.
    """
    return get_schema(message.value) == "pl72"


def main() -> None:  # noqa: PLR0912, C901
    """
    Publish the latest run at startup and monitor Kafka for newer run starts.

    Commit offsets after processing each batch so a failed publication can be retried.

    :return: None.
    """
    logger.info("Starting Run Monitor for %s on topic %s", INSTRUMENT, RUNINFO_TOPIC)
    shutdown_event.clear()
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    valkey_client = _get_valkey_client()

    current_run_name = None
    current_start_time = None
    consumer = None
    try:
        latest_start = _discover_latest_run_start()
        if latest_start is not None:
            current_run_name = extract_run_name(latest_start)
            if current_run_name is not None and _publish_run_state(valkey_client, latest_start):
                current_start_time = latest_start.StartTime()

        consumer = _configure_consumer()
        while not shutdown_event.is_set():
            records = consumer.poll(timeout_ms=POLL_TIMEOUT_MS)
            for partition_records in records.values():
                for message in partition_records:
                    if not _is_run_start_message(message):
                        continue

                    run_start = RunStart.GetRootAsRunStart(message.value, 0)
                    run_name = extract_run_name(run_start)
                    start_time = run_start.StartTime()
                    if run_name is None or (current_start_time is not None and start_time <= current_start_time):
                        continue

                    if _publish_run_state(valkey_client, run_start):
                        current_start_time = start_time
                        logger.info("Detected new run %s", run_name)

            if records:
                consumer.commit()
    except KeyboardInterrupt:
        logger.info("Run Monitor shutdown requested")
    except Exception:
        logger.exception("Run Monitor failed")
        raise
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception as e:
                logger.exception(msg=f"Failed to close Kafka consumer cleanly: {e}", exc_info=e)


if __name__ == "__main__":
    main()
