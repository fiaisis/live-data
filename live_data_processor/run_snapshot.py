"""Shared Valkey run-snapshot model and serialization helpers."""

import json
from dataclasses import dataclass, field
from typing import Any


def current_run_key(instrument: str) -> str:
    """
    Return the Valkey key storing the lightweight current-run summary JSON.
    :param instrument: The instrument name.
    :return: The Valkey key for the current run summary.
    """
    return f"instrument:{instrument.upper()}:current_run"


def current_run_snapshot_key(instrument: str) -> str:
    """
    Return the Valkey key storing the full current-run snapshot JSON.
    :param instrument: The instrument name.
    :return: The Valkey key for the current run snapshot.
    """
    return f"instrument:{instrument.upper()}:current_run_snapshot"


def _is_int(value: Any) -> bool:
    """Return True when value is an int (excluding bool)."""
    return isinstance(value, int) and not isinstance(value, bool)


def _parse_int_sequence(value: Any) -> tuple[int, ...] | None:
    """Parse a JSON list of integers into a tuple, or return None if invalid."""
    if not isinstance(value, list) or not value or not all(_is_int(item) for item in value):
        return None
    return tuple(value)


@dataclass(frozen=True)
class RunSnapshot:
    """Complete run metadata and workspace initialization snapshot stored in Valkey."""

    run_name: str
    start_time_ms: int
    start_timestamp: str
    detector_ids: tuple[int, ...]
    spectra: tuple[int, ...]
    metadata: dict[str, str] = field(default_factory=dict)

    def to_summary_dict(self) -> dict[str, Any]:
        """
        Build the lightweight current-run summary dictionary.
        :return: Summary dictionary with run identity, start time, and optional metadata.
        """
        payload: dict[str, Any] = {
            "run_name": self.run_name,
            "start_timestamp": self.start_timestamp,
            "start_time_ms": self.start_time_ms,
        }
        payload.update(self.metadata)
        return payload

    def to_snapshot_dict(self) -> dict[str, Any]:
        """
        Build the complete run snapshot dictionary including the detector-to-spectrum map.
        :return: Snapshot dictionary ready for JSON serialization.
        """
        payload = self.to_summary_dict()
        payload["detector_ids"] = list(self.detector_ids)
        payload["spectra"] = list(self.spectra)
        return payload

    def to_summary_json(self) -> str:
        """Serialize the lightweight summary to JSON."""
        return json.dumps(self.to_summary_dict(), ensure_ascii=False)

    def to_snapshot_json(self) -> str:
        """Serialize the complete run snapshot to JSON."""
        return json.dumps(self.to_snapshot_dict(), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str | bytes | None) -> "RunSnapshot | None":
        """
        Parse and validate a JSON-encoded run snapshot from Valkey.
        :param raw: Raw JSON payload returned by Valkey, or None.
        :return: A validated RunSnapshot, or None if missing or malformed.
        """
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if not isinstance(data, dict):
            return None

        run_name = data.get("run_name")
        start_time_ms = data.get("start_time_ms")
        start_timestamp = data.get("start_timestamp", "")
        detector_ids = _parse_int_sequence(data.get("detector_ids"))
        spectra = _parse_int_sequence(data.get("spectra"))

        if (
            not isinstance(run_name, str)
            or not run_name
            or not _is_int(start_time_ms)
            or start_time_ms <= 0
            or not isinstance(start_timestamp, str)
            or detector_ids is None
            or spectra is None
            or len(detector_ids) != len(spectra)
        ):
            return None

        reserved_keys = {"run_name", "start_time_ms", "start_timestamp", "detector_ids", "spectra"}
        metadata = {key: value for key, value in data.items() if key not in reserved_keys and isinstance(value, str)}
        return cls(
            run_name=run_name,
            start_time_ms=start_time_ms,
            start_timestamp=start_timestamp,
            detector_ids=detector_ids,
            spectra=spectra,
            metadata=metadata,
        )


def parse_run_summary(raw: str | bytes | None) -> tuple[str, int | None] | None:
    """
    Parse the lightweight current-run summary into (run_name, start_time_ms).
    :param raw: Raw JSON payload from the current_run Valkey key, or None.
    :return: Tuple of (run_name, start_time_ms) where start_time_ms may be None for legacy payloads, or None if invalid.
    """
    if raw is None:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict):
        return None

    run_name = data.get("run_name")
    if not isinstance(run_name, str) or not run_name:
        return None

    start_time_ms = data.get("start_time_ms")
    if start_time_ms is not None and (not _is_int(start_time_ms) or start_time_ms <= 0):
        return None
    return run_name, start_time_ms


def load_run_snapshot(valkey_client: Any, instrument: str) -> RunSnapshot | None:
    """
    Load and validate the current run snapshot from Valkey.
    :param valkey_client: The Valkey client instance.
    :param instrument: The instrument name.
    :return: The decoded RunSnapshot, or None if missing or malformed.
    """
    raw = valkey_client.get(current_run_snapshot_key(instrument))
    return RunSnapshot.from_json(raw)


def load_newer_run_snapshot(
    valkey_client: Any,
    instrument: str,
    current_run: RunSnapshot,
) -> RunSnapshot | None:
    """
    Check Valkey for a run newer than current_run and return its full snapshot if available.

    Reads the lightweight summary key first so polling does not transfer the full
    detector-to-spectrum map unless a newer run is detected.

    :param valkey_client: The Valkey client instance.
    :param instrument: The instrument name.
    :param current_run: The snapshot for the active workspace.
    :return: The newer RunSnapshot if Valkey has advanced, or None otherwise.
    """
    summary = parse_run_summary(valkey_client.get(current_run_key(instrument)))
    if summary is None:
        return None

    reported_name, reported_start_ms = summary
    if reported_name == current_run.run_name:
        return None
    if reported_start_ms is not None and reported_start_ms <= current_run.start_time_ms:
        return None

    candidate = load_run_snapshot(valkey_client, instrument)
    if (
        candidate is not None
        and candidate.run_name != current_run.run_name
        and candidate.start_time_ms > current_run.start_time_ms
    ):
        return candidate
    return None
