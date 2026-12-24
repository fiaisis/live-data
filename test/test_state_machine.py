"""Tests for the Valkey-driven live-data processor state machine."""

import datetime
import json
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from kafka import TopicPartition

from live_data_processor.exceptions import OffsetNotFoundError
from live_data_processor.run_snapshot import RunSnapshot
from live_data_processor.state_machine import (
    CatchingUpState,
    IdleState,
    InitializingWorkspaceState,
    ProcessorStateName,
    RealTimeState,
    ReducingState,
    ReductionContext,
    ShuttingDownState,
    WaitingForRunState,
    processor_state_key,
)


def _make_snapshot(
    run_name: str = "MERLIN00075560",
    start_time_ms: int = 1_795_686_879_000,
    run_title: str = "Test MERLIN Run",
) -> RunSnapshot:
    return RunSnapshot(
        run_name=run_name,
        start_time_ms=start_time_ms,
        start_timestamp="2026-11-26 09:54:39",
        detector_ids=(1, 2),
        spectra=(10, 11),
        metadata={"runTitle": run_title},
    )


def _make_context(**overrides):
    now_dt = datetime.datetime(2026, 11, 26, 10, 0, 0, tzinfo=datetime.UTC)
    monotonic = {"t": 100.0}
    clock = {"dt": now_dt}

    consumer = MagicMock()
    consumer.assignment.return_value = {TopicPartition("MERLIN_events", 0)}
    consumer.poll.return_value = {}
    valkey = MagicMock()
    valkey.get.return_value = None

    initial_fn = MagicMock(name="initial_reduction_fn")

    defaults = {
        "instrument": "MERLIN",
        "events_consumer": consumer,
        "valkey_client": valkey,
        "initialize_workspace": MagicMock(),
        "seek_consumer": MagicMock(),
        "process_message": MagicMock(return_value=0.5),
        "execute_reduction": MagicMock(),
        "get_initial_reduction_function": MagicMock(return_value=initial_fn),
        "refresh_reduction_function": MagicMock(side_effect=lambda fn, _inst: fn),
        "get_event_count": MagicMock(return_value=42),
        "shutdown_event": threading.Event(),
        "clock_now": lambda: clock["dt"],
        "monotonic_time": lambda: monotonic["t"],
        "run_check_interval": 3.0,
        "script_update_interval": 30.0,
        "script_execution_interval": 300.0,
        "idle_timeout_seconds": 30.0,
    }
    defaults.update(overrides)
    ctx = ReductionContext(**defaults)
    return ctx, clock, monotonic


def test_waiting_for_run_transitions_to_initializing_when_snapshot_exists():
    snapshot = _make_snapshot()
    ctx, _, _ = _make_context()
    ctx.valkey_client.get.return_value = snapshot.to_snapshot_json()

    next_state = WaitingForRunState().handle(ctx)

    assert isinstance(next_state, InitializingWorkspaceState)
    assert ctx.current_run == snapshot


def test_waiting_for_run_retries_and_honors_shutdown():
    ctx, _, _ = _make_context(run_check_interval=0.01)
    ctx.valkey_client.get.return_value = None

    next_state = WaitingForRunState().handle(ctx)
    assert isinstance(next_state, WaitingForRunState)

    ctx.shutdown_event.set()
    assert isinstance(WaitingForRunState().handle(ctx), ShuttingDownState)


def test_initializing_workspace_transitions_to_catching_up_and_clears_epics_stream():
    snapshot = _make_snapshot()
    ctx, _, _ = _make_context(current_run=snapshot)

    next_state = InitializingWorkspaceState().handle(ctx)

    assert isinstance(next_state, CatchingUpState)
    ctx.initialize_workspace.assert_called_once_with(snapshot)
    ctx.seek_consumer.assert_called_once_with(snapshot)
    ctx.valkey_client.delete.assert_called_once_with("instrument:MERLIN:epics_stream")
    assert ctx.has_unreduced_events is False


def test_initializing_workspace_returns_to_waiting_on_offset_not_found():
    snapshot = _make_snapshot()
    ctx, _, _ = _make_context(
        current_run=snapshot,
        seek_consumer=MagicMock(side_effect=OffsetNotFoundError("no events yet")),
        run_check_interval=0.01,
    )

    next_state = InitializingWorkspaceState().handle(ctx)

    assert isinstance(next_state, WaitingForRunState)
    assert ctx.detail == "no events yet"


def test_catching_up_to_real_time_and_hysteresis_back_to_catching_up():
    snapshot = _make_snapshot()
    ctx, _, _ = _make_context(current_run=snapshot)
    ctx.reset_run_timers()

    msg = SimpleNamespace(timestamp=snapshot.start_time_ms + 100, offset=1)
    ctx.events_consumer.poll.return_value = {0: [msg]}

    # High lag stays in CatchingUpState
    ctx.process_message.return_value = 10.0
    assert isinstance(CatchingUpState().handle(ctx), CatchingUpState)

    # Low lag transitions to RealTimeState
    ctx.process_message.return_value = 0.5
    assert isinstance(CatchingUpState().handle(ctx), RealTimeState)

    # Slight bump (2.5s < 4.5s hysteresis) stays in RealTimeState
    ctx.process_message.return_value = 2.5
    assert isinstance(RealTimeState().handle(ctx), RealTimeState)

    # Large lag spike (> 4.5s) transitions back to CatchingUpState
    ctx.process_message.return_value = 6.0
    assert isinstance(RealTimeState().handle(ctx), CatchingUpState)


def test_real_time_transitions_to_idle_when_assigned_and_quiet():
    snapshot = _make_snapshot()
    ctx, _, monotonic = _make_context(current_run=snapshot, idle_timeout_seconds=30.0)
    ctx.reset_run_timers()
    ctx.events_consumer.poll.return_value = {}

    # Still within timeout -> remains RealTimeState
    monotonic["t"] = 120.0
    assert isinstance(RealTimeState().handle(ctx), RealTimeState)

    # No partition assignment -> does NOT falsely claim healthy idle
    ctx.events_consumer.assignment.return_value = set()
    monotonic["t"] = 140.0
    assert isinstance(RealTimeState().handle(ctx), RealTimeState)
    assert ctx.detail == "No Kafka partitions assigned"

    # With active partition assignment past idle timeout -> IdleState
    ctx.events_consumer.assignment.return_value = {TopicPartition("MERLIN_events", 0)}
    assert isinstance(RealTimeState().handle(ctx), IdleState)


def test_idle_skips_redundant_reduction_but_reduces_unreduced_events_and_wakes_on_event():
    snapshot = _make_snapshot()
    ctx, clock, _ = _make_context(current_run=snapshot, script_execution_interval=300.0)
    ctx.reset_run_timers()
    ctx.events_consumer.poll.return_value = {}

    # Advance past execution interval with no unreduced events -> stays IdleState
    clock["dt"] += datetime.timedelta(seconds=301)
    ctx.has_unreduced_events = False
    assert isinstance(IdleState().handle(ctx), IdleState)

    # With unreduced events -> transitions to ReducingState returning to IdleState
    ctx.has_unreduced_events = True
    state = IdleState().handle(ctx)
    assert isinstance(state, ReducingState)
    after_reduce = state.handle(ctx)
    assert isinstance(after_reduce, IdleState)
    assert ctx.has_unreduced_events is False

    # Next event wakes IdleState straight back to RealTimeState
    msg = SimpleNamespace(timestamp=snapshot.start_time_ms + 500, offset=2)
    ctx.events_consumer.poll.return_value = {0: [msg]}
    ctx.process_message.return_value = 0.2
    assert isinstance(IdleState().handle(ctx), RealTimeState)


def test_script_update_triggers_immediate_reduction_and_resets_timer():
    snapshot = _make_snapshot()
    new_fn = MagicMock(name="updated_reduction_fn")
    ctx, clock, _ = _make_context(
        current_run=snapshot,
        refresh_reduction_function=MagicMock(return_value=new_fn),
        script_update_interval=30.0,
        script_execution_interval=300.0,
    )
    ctx.reset_run_timers()
    ctx.ensure_reduction_function()
    ctx.events_consumer.poll.return_value = {}

    # Advance past script_update_interval (31s) but well before script_execution_interval (300s)
    clock["dt"] += datetime.timedelta(seconds=31)
    state = RealTimeState().handle(ctx)
    assert isinstance(state, ReducingState)
    assert ctx.reduction_function is new_fn

    returned = state.handle(ctx)
    assert isinstance(returned, RealTimeState)
    ctx.execute_reduction.assert_called_once()
    assert ctx.execute_reduction.call_args.args[0] is new_fn
    assert ctx.script_last_executed_time == clock["dt"]


def test_run_boundary_routes_events_to_correct_workspace_and_does_not_drop_batch():
    old_run = _make_snapshot("MERLIN00075500", 1000)
    next_run = _make_snapshot("MERLIN00075501", 2000)
    ctx, clock, _ = _make_context(current_run=old_run)
    ctx.reset_run_timers()

    # Valkey returns the newer run snapshot when checked
    ctx.valkey_client.get.side_effect = [
        next_run.to_summary_json(),
        next_run.to_snapshot_json(),
    ]
    clock["dt"] += datetime.timedelta(seconds=5)

    old_msg_1 = SimpleNamespace(timestamp=1998, offset=1)
    old_msg_2 = SimpleNamespace(timestamp=1999, offset=2)
    new_msg = SimpleNamespace(timestamp=2000, offset=3)
    ctx.events_consumer.poll.return_value = {0: [old_msg_1, old_msg_2, new_msg]}

    next_state = RealTimeState().handle(ctx)

    assert isinstance(next_state, InitializingWorkspaceState)
    assert ctx.current_run == next_run
    assert [call.args[0] for call in ctx.process_message.call_args_list] == [
        old_msg_1,
        old_msg_2,
    ]


def test_polled_batch_completes_before_entering_reducing_state():
    snapshot = _make_snapshot()
    ctx, clock, _ = _make_context(current_run=snapshot, script_execution_interval=300.0)
    ctx.reset_run_timers()
    clock["dt"] += datetime.timedelta(seconds=301)

    msg_1 = SimpleNamespace(timestamp=snapshot.start_time_ms + 1, offset=1)
    msg_2 = SimpleNamespace(timestamp=snapshot.start_time_ms + 2, offset=2)
    ctx.events_consumer.poll.return_value = {0: [msg_1, msg_2]}

    next_state = RealTimeState().handle(ctx)

    assert isinstance(next_state, ReducingState)
    assert [call.args[0] for call in ctx.process_message.call_args_list] == [
        msg_1,
        msg_2,
    ]


def test_idle_switches_to_initializing_when_pending_run_is_waiting():
    old_run = _make_snapshot("MERLIN00075500", 1000)
    next_run = _make_snapshot("MERLIN00075501", 2000)
    ctx, _, _ = _make_context(current_run=old_run, pending_run=next_run)
    ctx.reset_run_timers()
    ctx.pending_run = next_run
    ctx.events_consumer.poll.return_value = {}

    next_state = IdleState().handle(ctx)

    assert isinstance(next_state, InitializingWorkspaceState)
    assert ctx.current_run == next_run
    assert ctx.pending_run is None


def test_context_run_publishes_states_and_shuts_down_cleanly():
    snapshot = _make_snapshot()
    ctx, _, _ = _make_context()
    ctx.valkey_client.get.return_value = snapshot.to_snapshot_json()

    def poll_then_shutdown(timeout_ms: int):
        ctx.shutdown_event.set()
        return {}

    ctx.events_consumer.poll.side_effect = poll_then_shutdown

    ctx.run()

    published_states = [
        json.loads(call.args[1])["state"]
        for call in ctx.valkey_client.set.call_args_list
        if call.args[0] == processor_state_key("MERLIN")
    ]
    assert published_states == [
        ProcessorStateName.WAITING_FOR_RUN,
        ProcessorStateName.INITIALIZING_WORKSPACE,
        ProcessorStateName.CATCHING_UP,
        ProcessorStateName.SHUTTING_DOWN,
    ]
    last_payload = json.loads(ctx.valkey_client.set.call_args_list[-1].args[1])
    assert last_payload["run_name"] == "MERLIN00075560"
    assert last_payload["run_title"] == "Test MERLIN Run"
    ctx.events_consumer.close.assert_called_once()


def test_context_run_publishes_error_status_and_closes_consumer_on_fatal_exception():
    snapshot = _make_snapshot()
    ctx, _, _ = _make_context(current_run=snapshot)
    ctx.reset_run_timers()
    ctx.events_consumer.poll.side_effect = RuntimeError("broker disconnected")

    with pytest.raises(RuntimeError, match="broker disconnected"):
        ctx.run(initial_state=RealTimeState())

    last_key, last_raw = ctx.valkey_client.set.call_args_list[-1].args
    assert last_key == processor_state_key("MERLIN")
    payload = json.loads(last_raw)
    assert payload["state"] == ProcessorStateName.ERROR
    assert payload["detail"] == "broker disconnected"
    ctx.events_consumer.close.assert_called_once()
