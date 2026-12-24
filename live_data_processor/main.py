"""
Main module for the live data processor.

This module wires together Kafka consumers, Mantid workspaces, and the
reduction script refresh/execute loop to process neutron event data in
near real-time for a selected instrument.
"""

import datetime
import json
import os
import signal
import threading
import time
from collections.abc import Callable
from types import FrameType
from typing import Any

from kafka import KafkaConsumer
from mantid import ConfigService
from mantid.api import mtd
from mantid.kernel import FloatTimeSeriesProperty
from mantid.kernel._kernel import DateAndTime
from mantid.simpleapi import (
    AddTimeSeriesLog,
    RemoveWorkspaceHistory,
)
from streaming_data_types.fbschemas.eventdata_ev42.EventMessage import EventMessage
from streaming_data_types.fbschemas.eventdata_ev42.FacilityData import FacilityData
from streaming_data_types.fbschemas.isis_event_info_is84.ISISData import ISISData
from streaming_data_types.fbschemas.isis_event_info_is84.RunState import RunState
from streaming_data_types.utils import get_schema

from live_data_processor.kafka_io import (
    seek_event_consumer_to_runstart,
    setup_event_consumer,
)
from live_data_processor.loggers import VALKEY_CLIENT, capture_and_tee, setup_loggers
from live_data_processor.run_snapshot import (
    RunSnapshot,
    load_newer_run_snapshot,
)
from live_data_processor.scripts import (
    get_initial_reduction_function,
    refresh_reduction_function,
)
from live_data_processor.state_machine import (
    DEFAULT_IDLE_TIMEOUT_SECONDS,
    DEFAULT_LOG_COOLDOWN,
    DEFAULT_POLL_TIMEOUT_MS,
    DEFAULT_REALTIME_LAG_THRESHOLD,
    EpicsCursor,
    ReductionContext,
)
from live_data_processor.workspaces import initialize_instrument_workspace

# setup internal and external loggers.
# The external logger will store it's output to valkey to be streamed to the frontend
# If you do not want a log to be visible to a user, use the internal_logger
INSTRUMENT: str = os.environ.get("INSTRUMENT", "MERLIN").upper()
internal_logger, external_logger, stream_key = setup_loggers(INSTRUMENT)


# Silence noisy mantid
ConfigService.setLogLevel(3)

OUTPUT_DIR: str = os.environ.get("OUTPUT_DIR", "/output")
KAFKA_IP: str = os.environ.get("KAFKA_IP", "livedata.isis.cclrc.ac.uk")
KAFKA_PORT: int = int(os.environ.get("KAFKA_PORT", "31092"))

SCRIPT_UPDATE_INTERVAL: float = float(os.environ.get("SCRIPT_REFRESH_TIME", "30"))
SCRIPT_EXECUTION_INTERVAL: float = float(os.environ.get("SCRIPT_RUN_INTERVAL", str(300)))
RUN_CHECK_INTERVAL: float = float(os.environ.get("RUN_CHECK_INTERVAL", "3"))
IDLE_TIMEOUT_SECONDS: float = float(os.environ.get("IDLE_TIMEOUT_SECONDS", str(DEFAULT_IDLE_TIMEOUT_SECONDS)))
POLL_TIMEOUT_MS: int = int(os.environ.get("EVENTS_POLL_TIMEOUT_MS", str(DEFAULT_POLL_TIMEOUT_MS)))
LIVE_WS_NAME: str = os.environ.get("LIVE_WS", "lives")
GITHUB_API_TOKEN: str = os.environ.get("GITHUB_API_TOKEN", "shh")


os.environ["EPICS_CA_MAX_ARRAY_BYTES"] = "20000"
os.environ["EPICS_CA_ADDR_LIST"] = "130.246.39.152:5066"
os.environ["EPICS_CA_AUTO_ADDR_LIST"] = "NO"

kafka_config: dict[str, object] = {
    "bootstrap_servers": f"{KAFKA_IP}:{KAFKA_PORT}",
    "auto_offset_reset": "latest",
    "enable_auto_commit": True,
    "request_timeout_ms": 60000,
    "session_timeout_ms": 60000,
    "security_protocol": "PLAINTEXT",
    "api_version_auto_timeout_ms": 60000,
}

# mantid event data and is based on the epoch being 1990
UNIX_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
MANTID_EPOCH = datetime.datetime(1990, 1, 1, tzinfo=datetime.UTC)
EPOCH_DIFFERENCE = MANTID_EPOCH - UNIX_EPOCH
UNIX_TO_MANTID_OFFSET_NS = int(EPOCH_DIFFERENCE.total_seconds() * 1e9)

shutdown_event = threading.Event()

LOG_COOLDOWN = DEFAULT_LOG_COOLDOWN
REALTIME_LAG_THRESHOLD = DEFAULT_REALTIME_LAG_THRESHOLD


def extract_isis_proton_charge(events: EventMessage) -> float | None:
    """
    Extract per-frame proton charge (uAh) from ISIS-specific event data, if present and running.
    :param events: The decoded Kafka ev42 EventMessage.
    :return: The proton charge in uAh, or None if unavailable or not in RUNNING state.
    """
    if events.FacilitySpecificDataType() != FacilityData.ISISData:
        return None
    specific = events.FacilitySpecificData()
    if specific is None:
        return None
    isis_data = ISISData()
    isis_data.Init(specific.Bytes, specific.Pos)
    if isis_data.RunState() != RunState.RUNNING:
        return None
    return float(isis_data.ProtonCharge())


def record_proton_charge(
    ws: Any,
    pulse_time: DateAndTime,
    events: EventMessage,
) -> None:
    """
    Record deduplicated per-pulse proton charge on the workspace's proton_charge log.
    :param ws: The live Mantid EventWorkspace.
    :param pulse_time: The Mantid DateAndTime for the pulse.
    :param events: The decoded Kafka ev42 EventMessage.
    :return: None.
    """
    run = ws.getRun()
    if run.hasProperty("proton_charge"):
        prop = run.getProperty("proton_charge")
        if prop.size() > 0 and prop.lastTime() == pulse_time:
            return
    else:
        prop = FloatTimeSeriesProperty("proton_charge")
        prop.units = "uAh"
        run.addProperty("proton_charge", prop, True)
        prop = run.getProperty("proton_charge")

    proton_charge = extract_isis_proton_charge(events)
    if proton_charge is None:
        return
    prop.addValue(pulse_time, proton_charge)


def integrate_proton_charge(ws: Any) -> None:
    """
    Integrate the workspace's proton_charge time-series log into gd_prtn_chrg, if present.
    :param ws: The live Mantid EventWorkspace.
    :return: None.
    """
    run = ws.getRun()
    if run.hasProperty("proton_charge"):
        run.integrateProtonCharge()


def parse_latest_epics_entry(raw_entry: str) -> tuple[str | None, datetime.datetime | None]:
    """
    Parse a JSON-encoded latest EPICS snapshot entry into its value and UTC timestamp.
    :param raw_entry: Raw JSON string stored in the epics_latest Valkey hash.
    :return: Tuple of (value, timestamp) or (None, None) if malformed.
    """
    try:
        parsed = json.loads(raw_entry)
        # Reject legacy plain-string or non-object entries from earlier deployments.
        if not isinstance(parsed, dict):
            return None, None
        value = parsed.get("value")
        ts_str = parsed.get("timestamp")
        if not isinstance(value, str) or not value or not isinstance(ts_str, str) or not ts_str:
            return None, None
        sample_dt = datetime.datetime.fromisoformat(ts_str)
        # Normalise to timezone-aware UTC so comparisons against run_start_dt are always valid.
        if sample_dt.tzinfo is None:
            sample_dt = sample_dt.replace(tzinfo=datetime.UTC)
        else:
            sample_dt = sample_dt.astimezone(datetime.UTC)
    except (ValueError, TypeError):
        return None, None
    return value, sample_dt


def load_epics_logs(ws: Any, cursor: EpicsCursor, run_start_dt: datetime.datetime) -> None:
    """
    Append new EPICS stream updates to the workspace and backfill missing blocks from the latest snapshot.

    The cursor advances immediately after each stream entry is applied so a partial failure
    does not replay already-applied entries on the next reduction cycle.

    For blocks missing from the workspace:
    - If the snapshot timestamp is at or before run_start_dt, the block has been unchanged
      since before the run started and is stamped at run_start_dt so it lies within [t0, t1].
    - If the snapshot timestamp is after run_start_dt, the block changed during the run
      (e.g., after a mid-run restart or stream eviction) and is recorded at its true original
      timestamp rather than backdated to run_start_dt.

    :param ws: The live Mantid EventWorkspace.
    :param cursor: Mutable cursor holding the last successfully applied Valkey stream ID.
    :param run_start_dt: UTC datetime of the current run start.
    :return: None.
    """
    epics_stream_key = f"instrument:{INSTRUMENT}:epics_stream"
    epics_latest_key = f"instrument:{INSTRUMENT}:epics_latest"

    # Only read entries that have not already been applied to the workspace.
    # Valkey uses "(" to specify an exclusive stream ID boundary.
    min_id = "-" if cursor.last_id == "0-0" else f"({cursor.last_id}"
    epics_logs = VALKEY_CLIENT.xrange(epics_stream_key, min_id, "+")

    for entry_id, data in epics_logs:
        source = data.get("block_name")
        value = data.get("value")
        timestamp = data.get("timestamp")

        if source and value and timestamp:
            AddTimeSeriesLog(
                LIVE_WS_NAME,
                source,
                timestamp,
                value,
            )

        # Advance after each entry to avoid replaying successfully applied
        # measurements if a subsequent entry fails.
        cursor.last_id = entry_id

    run = ws.getRun()
    run_start_iso = run_start_dt.strftime("%Y-%m-%dT%H:%M:%S")
    latest_values = VALKEY_CLIENT.hgetall(epics_latest_key)

    # Backfill missing sample logs whose updates may have been evicted
    # from the bounded stream or occurred before run initialisation.
    for block_name, raw_entry in latest_values.items():
        if not block_name or run.hasProperty(block_name):
            continue
        value, sample_dt = parse_latest_epics_entry(raw_entry)
        if value is None or sample_dt is None:
            internal_logger.warning("Skipping malformed epics_latest entry for %s", block_name)
            continue

        # Carry pre-run values forward to the run start so they fall within
        # the reduction window. Preserve actual timestamps for in-run
        # measurements to avoid inventing historical instrument state.
        if sample_dt <= run_start_dt:
            backfill_ts = run_start_iso
        else:
            backfill_ts = sample_dt.isoformat()
            internal_logger.warning(
                "Backfilling %s from epics_latest at its true timestamp %s (after run start %s); "
                "earlier in-run values may be missing",
                block_name,
                backfill_ts,
                run_start_iso,
            )
        AddTimeSeriesLog(
            LIVE_WS_NAME,
            block_name,
            backfill_ts,
            value,
        )


def get_event_temporal_lag(events: EventMessage) -> float:
    """
    Calculate the temporal lag between the event pulse time and the current system time.

    This function computes how far behind real-time the event data is by comparing
    the pulse time embedded in the event message with the current system time.

    :param events: The EventMessage containing event data with an embedded pulse timestamp.
    :return: The lag in seconds (as a float) between the event pulse time and current time.
    """
    event_time_ns = events.PulseTime()
    current_time_ns = time.time_ns()

    # Convert delta to seconds
    return (current_time_ns - event_time_ns) / 1e9


def process_events(events: EventMessage) -> float | None:
    """
    Append neutron events and their pulse times to the live workspace.
    :param events: The decoded Kafka event message.
    :return: Temporal lag in seconds if neutron events were appended, else None.
    """
    raw_pulse_time_ns = events.PulseTime()
    pulse_time = DateAndTime(raw_pulse_time_ns - UNIX_TO_MANTID_OFFSET_NS)
    ws = mtd[LIVE_WS_NAME]
    record_proton_charge(ws, pulse_time, events)

    times_of_flight = events.TimeOfFlightAsNumpy()
    if len(times_of_flight) == 0:
        return None

    detector_ids = events.DetectorIdAsNumpy()
    for detector_id, tof in zip(detector_ids, times_of_flight, strict=False):
        spectra = ws.getSpectrum(int(detector_id))
        spectra.addEventQuickly(tof / 1000.0, pulse_time)

    return time.time() - (raw_pulse_time_ns / 1e9)


def _shutdown(signum: int, frame: FrameType | None) -> None:
    """
    Set the shutdown flag in response to an operating system signal.
    :param signum: The signal number.
    :param frame: The current stack frame, if available.
    :return: None.
    """
    internal_logger.info("Signal %s received, initiating graceful shutdown…", signum)
    shutdown_event.set()


def process_message(message: Any) -> float | None:
    """
    Decode an event record and append its neutron events to the workspace.
    :param message: The Kafka record. Payloads without the ev42 identifier are ignored.
    :return: Temporal lag in seconds if neutron events were processed, else None.
    """
    schema = get_schema(message.value)
    if schema == "ev42":
        events = EventMessage.GetRootAsEventMessage(message.value, 0)
        return process_events(events)
    return None


def execute_reduction(
    reduction_function: Callable[[], None],
    epics_cursor: EpicsCursor,
    run_start_dt: datetime.datetime,
) -> None:
    """
    Load EPICS logs, integrate proton charge, clean workspace history, and execute the reduction script.
    :param reduction_function: The live reduction script callable.
    :param epics_cursor: Mutable EPICS stream cursor for the active run.
    :param run_start_dt: UTC datetime of the current run start.
    :return: None.
    """
    ws = mtd[LIVE_WS_NAME]
    load_epics_logs(ws, epics_cursor, run_start_dt)
    integrate_proton_charge(ws)
    RemoveWorkspaceHistory(ws)
    external_logger.info("%s workspace has %s number of events", LIVE_WS_NAME, ws.getNumberEvents())
    external_logger.info("Executing reduction script")
    with capture_and_tee(external_logger):
        reduction_function()
    external_logger.info("Reduction script executed")


def get_live_workspace_event_count() -> int | None:
    """Return the current neutron event count in the live Mantid workspace, if present."""
    if LIVE_WS_NAME not in mtd:
        return None
    return int(mtd[LIVE_WS_NAME].getNumberEvents())


def find_new_run_start(current_run: RunSnapshot) -> RunSnapshot | None:
    """
    Check Valkey for a newer run snapshot published by the run monitor.
    :param current_run: The RunSnapshot for the active workspace.
    :return: The newer RunSnapshot, or None if no newer run is available.
    """
    return load_newer_run_snapshot(VALKEY_CLIENT, INSTRUMENT, current_run)


def build_reduction_context(events_consumer: KafkaConsumer) -> ReductionContext:
    """
    Wire a ReductionContext with the live Mantid, Kafka, script, and Valkey dependencies.
    :param events_consumer: The subscribed Kafka consumer for the instrument's event topic.
    :return: Configured ReductionContext ready to run.
    """
    return ReductionContext(
        instrument=INSTRUMENT,
        events_consumer=events_consumer,
        valkey_client=VALKEY_CLIENT,
        initialize_workspace=lambda run_snapshot: initialize_instrument_workspace(
            INSTRUMENT,
            LIVE_WS_NAME,
            run_snapshot,
        ),
        seek_consumer=lambda run_snapshot: seek_event_consumer_to_runstart(
            INSTRUMENT,
            run_snapshot,
            events_consumer,
        ),
        process_message=process_message,
        execute_reduction=execute_reduction,
        get_initial_reduction_function=get_initial_reduction_function,
        refresh_reduction_function=refresh_reduction_function,
        get_event_count=get_live_workspace_event_count,
        external_logger=external_logger,
        internal_logger=internal_logger,
        shutdown_event=shutdown_event,
        run_check_interval=RUN_CHECK_INTERVAL,
        script_update_interval=SCRIPT_UPDATE_INTERVAL,
        script_execution_interval=SCRIPT_EXECUTION_INTERVAL,
        poll_timeout_ms=POLL_TIMEOUT_MS,
        realtime_lag_threshold=REALTIME_LAG_THRESHOLD,
        idle_timeout_seconds=IDLE_TIMEOUT_SECONDS,
        log_cooldown=LOG_COOLDOWN,
    )


def start_live_reduction(events_consumer: KafkaConsumer) -> None:
    """
    Run the Valkey-driven state machine for successive instrument runs.
    :param events_consumer: The Kafka consumer for the instrument's event topic.
    :return: None.
    """
    context = build_reduction_context(events_consumer)
    context.run()


def main() -> None:
    """
    Start live data processing for the configured instrument.

    This function initializes signal handling for graceful shutdown, retrieves the
    live data processing script, starts the live data processing for the instrument,
    and periodically checks for updated processing scripts.

    :return: None
    """
    ##################
    # Clear previous logs from cache
    VALKEY_CLIENT.delete(stream_key)
    external_logger.info("Starting live data processing for %s", INSTRUMENT)
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    # Setup event consumer (run metadata is read from Valkey snapshots published by run_monitor)
    kafka_config: dict[str, object] = {
        "bootstrap_servers": f"{KAFKA_IP}:{KAFKA_PORT}",
        "auto_offset_reset": "latest",
        "enable_auto_commit": True,
        "request_timeout_ms": 60000,
        "session_timeout_ms": 60000,
        "security_protocol": "PLAINTEXT",
        "api_version_auto_timeout_ms": 60000,
    }
    events_consumer = setup_event_consumer(INSTRUMENT, kafka_config)

    start_live_reduction(events_consumer)


if __name__ == "__main__":
    main()
