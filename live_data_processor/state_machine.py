"""Valkey-driven state machine for the live data processor."""

from __future__ import annotations

import datetime
import json
import logging
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from live_data_processor.exceptions import OffsetNotFoundError, RunSnapshotUnavailableError
from live_data_processor.kafka_io import datetime_from_record_timestamp, get_consumer_lag
from live_data_processor.run_snapshot import (
    RunSnapshot,
    load_newer_run_snapshot,
    load_run_snapshot,
)

DEFAULT_POLL_TIMEOUT_MS = 1000
DEFAULT_REALTIME_LAG_THRESHOLD = 1.5
DEFAULT_CATCHUP_HYSTERESIS_FACTOR = 3.0
DEFAULT_IDLE_TIMEOUT_SECONDS = 30.0
DEFAULT_STATE_PUBLISH_INTERVAL = 10.0
DEFAULT_LOG_COOLDOWN = 30.0
LAG_LOG_OFFSET_MODULUS = 100_000


def processor_state_key(instrument: str) -> str:
    """
    Return the Valkey key storing the live-data processor's current state JSON.
    :param instrument: The instrument name.
    :return: The Valkey key for the processor state.
    """
    return f"instrument:{instrument.upper()}:processor_state"


class ProcessorStateName(StrEnum):
    """Lifecycle states (and terminal error status) published to Valkey."""

    WAITING_FOR_RUN = "waiting_for_run"
    INITIALIZING_WORKSPACE = "initializing_workspace"
    CATCHING_UP = "catching_up"
    REAL_TIME = "real_time"
    IDLE = "idle"
    REDUCING = "reducing"
    SHUTTING_DOWN = "shutting_down"
    ERROR = "error"


@dataclass
class EpicsCursor:
    """
    Track progress through the Valkey EPICS stream for the active run.

    Stored as a mutable object rather than a plain string so the stream position
    persists across partial failures: if applying a batch of EPICS entries fails
    midway, ``last_id`` still points to the last entry that succeeded and the next
    reduction cycle resumes without replaying already-applied logs.
    """

    last_id: str = "0-0"


class ProcessorState(ABC):
    """Abstract base class for a concrete live-data processor state."""

    name: ProcessorStateName

    @abstractmethod
    def handle(self, context: ReductionContext) -> ProcessorState | None:
        """
        Execute one step of this state and return the next state (or None to stop).
        :param context: Shared ReductionContext holding consumers, Valkey client, and timers.
        :return: The next ProcessorState to run, or None to exit the state loop.
        """


@dataclass
class ReductionContext:
    """Persistent state and dependencies shared across processor state transitions."""

    instrument: str
    events_consumer: Any
    valkey_client: Any
    initialize_workspace: Callable[[RunSnapshot], None]
    seek_consumer: Callable[[RunSnapshot], None]
    process_message: Callable[[Any], float | None]
    execute_reduction: Callable[[Callable[[], None], EpicsCursor, datetime.datetime], None]
    get_initial_reduction_function: Callable[[str], Callable[[], None]]
    refresh_reduction_function: Callable[[Callable[[], None], str], Callable[[], None]]
    get_event_count: Callable[[], int | None] = lambda: None
    external_logger: logging.Logger = field(default_factory=lambda: logging.getLogger("external"))
    internal_logger: logging.Logger = field(default_factory=lambda: logging.getLogger("internal"))
    shutdown_event: threading.Event = field(default_factory=threading.Event)
    clock_now: Callable[[], datetime.datetime] = field(
        default_factory=lambda: lambda: datetime.datetime.now(tz=datetime.UTC)
    )
    monotonic_time: Callable[[], float] = time.time

    # Configurable intervals & thresholds
    run_check_interval: float = 3.0
    script_update_interval: float = 30.0
    script_execution_interval: float = 300.0
    poll_timeout_ms: int = DEFAULT_POLL_TIMEOUT_MS
    realtime_lag_threshold: float = DEFAULT_REALTIME_LAG_THRESHOLD
    catchup_hysteresis_threshold: float = DEFAULT_REALTIME_LAG_THRESHOLD * DEFAULT_CATCHUP_HYSTERESIS_FACTOR
    idle_timeout_seconds: float = DEFAULT_IDLE_TIMEOUT_SECONDS
    state_publish_interval: float = DEFAULT_STATE_PUBLISH_INTERVAL
    log_cooldown: float = DEFAULT_LOG_COOLDOWN

    # Mutable runtime state
    current_run: RunSnapshot | None = None
    pending_run: RunSnapshot | None = None
    reduction_function: Callable[[], None] | None = None
    epics_cursor: EpicsCursor = field(default_factory=EpicsCursor)
    script_last_checked_time: datetime.datetime | None = None
    script_last_executed_time: datetime.datetime | None = None
    run_last_checked_time: datetime.datetime | None = None
    last_event_time: float | None = None
    catchup_start_time: float = 0.0
    last_log_time: float = 0.0
    last_state_publish_time: float = 0.0
    lag_seconds: float | None = None
    last_reduction_at: str | None = None
    has_unreduced_events: bool = False
    detail: str | None = None
    current_state_name: ProcessorStateName | None = None

    def ensure_reduction_function(self) -> Callable[[], None]:
        """Load the initial reduction script if not yet loaded."""
        if self.reduction_function is None:
            self.reduction_function = self.get_initial_reduction_function(self.instrument)
        return self.reduction_function

    def build_state_payload(
        self,
        state_name: ProcessorStateName,
        detail: str | None = None,
    ) -> dict[str, Any]:
        """
        Build the JSON-serializable status dictionary published to Valkey.
        :param state_name: The current processor state or terminal error status.
        :param detail: Optional human-readable detail or error message.
        :return: Status dictionary suitable for FIA-API and frontend display.
        """
        run = self.current_run
        event_count: int | None = None
        if run is not None and state_name not in {
            ProcessorStateName.WAITING_FOR_RUN,
            ProcessorStateName.INITIALIZING_WORKSPACE,
            ProcessorStateName.SHUTTING_DOWN,
            ProcessorStateName.ERROR,
        }:
            with suppress(Exception):
                event_count = self.get_event_count()

        return {
            "state": str(state_name),
            "instrument": self.instrument,
            "run_name": run.run_name if run is not None else None,
            "run_title": run.metadata.get("runTitle") if run is not None else None,
            "run_start_timestamp": run.start_timestamp if run is not None else None,
            "run_start_time_ms": run.start_time_ms if run is not None else None,
            "updated_at": self.clock_now().isoformat(),
            "lag_seconds": round(self.lag_seconds, 2) if self.lag_seconds is not None else None,
            "event_count": event_count,
            "last_reduction_at": self.last_reduction_at,
            "detail": detail,
        }

    def publish_state(
        self,
        state_name: ProcessorStateName,
        detail: str | None = None,
        *,
        force: bool = True,
    ) -> None:
        """
        Publish the processor's current state to Valkey (best-effort).
        :param state_name: The state to publish.
        :param detail: Optional detail text to include in the payload.
        :param force: When False, throttle publication to state_publish_interval.
        :return: None.
        """
        now_ts = self.monotonic_time()
        state_changed = state_name != self.current_state_name or detail != self.detail
        if not force and not state_changed and (now_ts - self.last_state_publish_time) < self.state_publish_interval:
            return

        self.current_state_name = state_name
        self.detail = detail
        self.last_state_publish_time = now_ts

        payload = self.build_state_payload(state_name, detail=detail)
        try:
            self.valkey_client.set(
                processor_state_key(self.instrument),
                json.dumps(payload, ensure_ascii=False),
            )
        except Exception as exc:
            self.internal_logger.warning("Failed to publish processor state to Valkey: %s", exc)

    def reset_run_timers(self) -> None:
        """Reset per-run script, run-check, and idle timers after workspace initialization."""
        now = self.clock_now()
        now_ts = self.monotonic_time()
        self.script_last_checked_time = now
        self.script_last_executed_time = now
        self.run_last_checked_time = now
        self.catchup_start_time = now_ts
        self.last_event_time = now_ts
        self.lag_seconds = None
        self.has_unreduced_events = False
        self.epics_cursor = EpicsCursor()
        self.pending_run = None

    def close_consumer(self) -> None:
        """Close the Kafka event consumer cleanly (best-effort)."""
        if self.events_consumer is not None:
            try:
                self.events_consumer.close()
            except Exception as exc:
                self.internal_logger.warning("Failed to close Kafka consumer cleanly: %s", exc)

    def run(self, initial_state: ProcessorState | None = None) -> None:
        """
        Execute the state machine loop until a state returns None or a fatal error occurs.
        :param initial_state: Optional starting state (defaults to WaitingForRunState).
        :return: None.
        """
        state: ProcessorState | None = initial_state or WaitingForRunState()
        try:
            while state is not None:
                self.publish_state(state.name, detail=self.detail, force=True)
                next_state = state.handle(self)
                if next_state is not None and next_state.name != state.name:
                    self.internal_logger.info("State transition: %s -> %s", state.name, next_state.name)
                state = next_state
        except Exception as exc:
            self.internal_logger.exception("Fatal error in live data processor state machine")
            self.publish_state(ProcessorStateName.ERROR, detail=str(exc), force=True)
            self.close_consumer()
            raise


class WaitingForRunState(ProcessorState):
    """Wait until a valid RunSnapshot is available in Valkey (or retry pending run)."""

    name = ProcessorStateName.WAITING_FOR_RUN

    def handle(self, context: ReductionContext) -> ProcessorState | None:
        """Check Valkey for a RunSnapshot and transition to workspace initialization when found."""
        if context.shutdown_event.is_set():
            return ShuttingDownState()

        context.ensure_reduction_function()

        snapshot = context.current_run
        if snapshot is None:
            context.external_logger.info("Looking up latest run snapshot from Valkey...")
            snapshot = load_run_snapshot(context.valkey_client, context.instrument)
        else:
            # If a newer run arrived while waiting for events on an earlier snapshot, advance to it.
            newer = load_newer_run_snapshot(context.valkey_client, context.instrument, snapshot)
            if newer is not None:
                snapshot = newer

        if snapshot is not None:
            context.current_run = snapshot
            context.detail = None
            return InitializingWorkspaceState()

        context.external_logger.warning(
            "No run could be found. Retrying in %s seconds...",
            context.run_check_interval,
        )
        context.publish_state(self.name, detail="Waiting for run snapshot in Valkey", force=False)
        if context.shutdown_event.wait(timeout=context.run_check_interval):
            return ShuttingDownState()
        return self


class InitializingWorkspaceState(ProcessorState):
    """Initialize Mantid workspace, seek the event consumer, and reset per-run Valkey state."""

    name = ProcessorStateName.INITIALIZING_WORKSPACE

    def handle(self, context: ReductionContext) -> ProcessorState | None:
        """Prepare the workspace and event consumer for context.current_run."""
        if context.shutdown_event.is_set():
            return ShuttingDownState()

        run_snapshot = context.current_run
        if run_snapshot is None:
            return WaitingForRunState()

        run_start_str = datetime_from_record_timestamp(run_snapshot.start_time_ms)
        context.external_logger.info("Initializing run %s (started at %s)", run_snapshot.run_name, run_start_str)

        try:
            context.initialize_workspace(run_snapshot)
            context.seek_consumer(run_snapshot)
        except (RunSnapshotUnavailableError, OffsetNotFoundError) as exc:
            context.external_logger.warning(
                "No run events available yet for %s. Retrying in %s seconds...",
                run_snapshot.run_name,
                context.run_check_interval,
            )
            context.internal_logger.warning(
                "Could not initialize run %s: %s. Retrying in %s seconds...",
                run_snapshot.run_name,
                exc,
                context.run_check_interval,
            )
            context.detail = str(exc)
            if context.shutdown_event.wait(timeout=context.run_check_interval):
                return ShuttingDownState()
            return WaitingForRunState()

        epics_stream_key = f"instrument:{context.instrument}:epics_stream"
        context.valkey_client.delete(epics_stream_key)
        context.internal_logger.info("Cleared Valkey EPICS stream: %s", epics_stream_key)

        context.reset_run_timers()
        context.detail = None

        context.external_logger.info("Run began at %s", run_start_str)
        context.internal_logger.info(
            "Starting live data reduction loop, script will execute every %s seconds",
            context.script_execution_interval,
        )
        if context.script_last_executed_time is not None:
            first_reduction_due = context.script_last_executed_time + datetime.timedelta(
                seconds=context.script_execution_interval
            )
            context.external_logger.info(
                "First reduction expected around %s UTC (%.0f seconds after initialization)",
                first_reduction_due.strftime("%Y-%m-%d %H:%M:%S"),
                context.script_execution_interval,
            )

        return CatchingUpState()


class _EventProcessingState(ProcessorState):
    """Shared Kafka polling, run-boundary, script-refresh, and reduction scheduling logic."""

    def _check_for_new_run(self, context: ReductionContext, now: datetime.datetime) -> None:
        if context.current_run is None or context.pending_run is not None:
            return
        if (
            context.run_last_checked_time is None
            or (now - context.run_last_checked_time).total_seconds() > context.run_check_interval
        ):
            context.run_last_checked_time = now
            context.pending_run = load_newer_run_snapshot(
                context.valkey_client,
                context.instrument,
                context.current_run,
            )

    def _check_script_update(self, context: ReductionContext, now: datetime.datetime) -> bool:
        """Refresh the reduction script if due; return True if a new script version was loaded."""
        if (
            context.script_last_checked_time is None
            or (now - context.script_last_checked_time).total_seconds() > context.script_update_interval
        ):
            current_fn = context.ensure_reduction_function()
            refreshed_fn = context.refresh_reduction_function(current_fn, context.instrument)
            context.script_last_checked_time = now
            if refreshed_fn is not current_fn:
                context.reduction_function = refreshed_fn
                context.external_logger.info("Detected updated reduction script; executing immediately")
                return True
        return False

    def _is_reduction_due(self, context: ReductionContext, now: datetime.datetime) -> bool:
        if context.script_last_executed_time is None:
            return False
        if (now - context.script_last_executed_time).total_seconds() <= context.script_execution_interval:
            return False
        return not (self.name == ProcessorStateName.IDLE and not context.has_unreduced_events)

    def _log_lag_if_due(self, context: ReductionContext, lag_seconds: float) -> None:
        now_ts = context.monotonic_time()
        if now_ts - context.last_log_time > context.log_cooldown:
            if lag_seconds > context.realtime_lag_threshold:
                context.external_logger.info(
                    "Processing historical data: currently %.1fs behind real-time",
                    lag_seconds,
                )
            else:
                context.external_logger.info("Operating in real-time.")
            context.last_log_time = now_ts

    def _next_state_for_lag(self, context: ReductionContext, lag_seconds: float) -> ProcessorState:
        """Determine whether to transition between catching_up and real_time based on lag."""
        if self.name == ProcessorStateName.CATCHING_UP and lag_seconds <= context.realtime_lag_threshold:
            total_catchup = context.monotonic_time() - context.catchup_start_time
            context.external_logger.info("*** Time taken to catch up was: %.2fs ***", total_catchup)
            return RealTimeState()
        if self.name == ProcessorStateName.REAL_TIME and lag_seconds > context.catchup_hysteresis_threshold:
            context.catchup_start_time = context.monotonic_time()
            return CatchingUpState()
        if self.name == ProcessorStateName.IDLE:
            if lag_seconds > context.realtime_lag_threshold:
                context.catchup_start_time = context.monotonic_time()
                return CatchingUpState()
            return RealTimeState()
        return self

    def _handle_empty_poll(self, context: ReductionContext) -> ProcessorState:
        """Handle a poll cycle with no Kafka records."""
        # Only transition on a pending run during an empty poll once we are already idle,
        # so a brief quiet poll during active processing does not cut off trailing old-run events.
        if self.name == ProcessorStateName.IDLE and context.pending_run is not None:
            next_run = context.pending_run
            context.external_logger.info(
                "New run detected while idle: %s started at %s",
                next_run.run_name,
                datetime_from_record_timestamp(next_run.start_time_ms),
            )
            context.current_run = next_run
            context.pending_run = None
            return InitializingWorkspaceState()

        assignment = context.events_consumer.assignment()
        if not assignment:
            context.publish_state(self.name, detail="No Kafka partitions assigned", force=False)
            return self

        now_ts = context.monotonic_time()
        if (
            self.name != ProcessorStateName.IDLE
            and context.last_event_time is not None
            and (now_ts - context.last_event_time) >= context.idle_timeout_seconds
        ):
            context.detail = None
            return IdleState()

        context.publish_state(self.name, detail=None, force=False)
        return self

    def handle(self, context: ReductionContext) -> ProcessorState | None:  # noqa: C901, PLR0911, PLR0912
        """Poll Kafka for events, check run boundaries, refresh scripts, and trigger reductions."""
        if context.shutdown_event.is_set():
            return ShuttingDownState()

        if context.current_run is None:
            return WaitingForRunState()

        now = context.clock_now()
        self._check_for_new_run(context, now)

        records = context.events_consumer.poll(timeout_ms=context.poll_timeout_ms)
        if context.shutdown_event.is_set():
            return ShuttingDownState()

        messages = [msg for partition_records in records.values() for msg in partition_records]
        if not messages:
            if self._check_script_update(context, context.clock_now()):
                return ReducingState(return_state=self)
            if self._is_reduction_due(context, context.clock_now()):
                return ReducingState(return_state=self)
            return self._handle_empty_poll(context)

        next_state: ProcessorState = self
        reduction_requested = False
        for message in messages:
            if context.shutdown_event.is_set():
                return ShuttingDownState()

            now = context.clock_now()
            self._check_for_new_run(context, now)

            if context.pending_run is not None and message.timestamp >= context.pending_run.start_time_ms:
                next_run = context.pending_run
                context.external_logger.info(
                    "New run detected: %s started at %s",
                    next_run.run_name,
                    datetime_from_record_timestamp(next_run.start_time_ms),
                )
                context.current_run = next_run
                context.pending_run = None
                return InitializingWorkspaceState()

            lag_seconds = context.process_message(message)
            context.last_event_time = context.monotonic_time()
            if lag_seconds is not None:
                context.lag_seconds = lag_seconds
                context.has_unreduced_events = True
                self._log_lag_if_due(context, lag_seconds)
                next_state = self._next_state_for_lag(context, lag_seconds)

            if getattr(message, "offset", -1) % LAG_LOG_OFFSET_MODULUS == 0:
                lags = get_consumer_lag(context.events_consumer)
                total_lag = sum(lags.values())
                context.internal_logger.info("Current Kafka Lag: %s messages", total_lag)

            if not reduction_requested:
                now = context.clock_now()
                if self._check_script_update(context, now) or self._is_reduction_due(context, now):
                    reduction_requested = True

        if reduction_requested:
            return ReducingState(return_state=next_state)

        context.publish_state(next_state.name, detail=None, force=False)
        return next_state


class CatchingUpState(_EventProcessingState):
    """Ingesting historical events while catching up to real-time."""

    name = ProcessorStateName.CATCHING_UP


class RealTimeState(_EventProcessingState):
    """Ingesting live events within the real-time lag threshold."""

    name = ProcessorStateName.REAL_TIME


class IdleState(_EventProcessingState):
    """Workspace is active, but no neutron events have arrived recently."""

    name = ProcessorStateName.IDLE


class ReducingState(ProcessorState):
    """Execute the live reduction script against the active workspace."""

    name = ProcessorStateName.REDUCING

    def __init__(self, return_state: ProcessorState) -> None:
        """
        Create a ReducingState that returns to return_state after execution.
        :param return_state: The state to resume once reduction finishes.
        """
        self._return_state = return_state

    def handle(self, context: ReductionContext) -> ProcessorState | None:
        """Run the reduction callback, reset timers, and return to the prior state."""
        if context.current_run is None:
            return WaitingForRunState()

        reduction_fn = context.ensure_reduction_function()
        run_start_dt = datetime.datetime.fromtimestamp(
            context.current_run.start_time_ms / 1000.0,
            tz=datetime.UTC,
        )
        try:
            context.execute_reduction(reduction_fn, context.epics_cursor, run_start_dt)
            context.has_unreduced_events = False
            context.last_reduction_at = context.clock_now().isoformat()
        except Exception as exc:
            context.external_logger.warning("Error occurred in reduction", exc_info=exc)
        finally:
            context.script_last_executed_time = context.clock_now()
            context.external_logger.info(
                "Script will execute again in %s seconds",
                context.script_execution_interval,
            )

        if context.shutdown_event.is_set():
            return ShuttingDownState()
        return self._return_state


class ShuttingDownState(ProcessorState):
    """Terminal state for graceful shutdown on SIGTERM/SIGINT."""

    name = ProcessorStateName.SHUTTING_DOWN

    def handle(self, context: ReductionContext) -> ProcessorState | None:
        """Close the Kafka consumer and exit the state machine loop."""
        context.external_logger.info("Shutting down live data processor cleanly")
        context.close_consumer()
        return None
