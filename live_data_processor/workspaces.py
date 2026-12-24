"""Initialize Mantid workspaces for live runs."""

import datetime
import logging
import os
from pathlib import Path

import numpy as np
from mantid.api import AnalysisDataService, mtd
from mantid.kernel import FloatTimeSeriesProperty
from mantid.simpleapi import (
    AddSampleLog,
    GroupDetectors,
    LoadEmptyInstrument,
)

from live_data_processor.loggers import capture_and_tee
from live_data_processor.run_snapshot import RunSnapshot

INSTRUMENT = os.environ.get("INSTRUMENT", "MERLIN").upper()


def initialize_instrument_workspace(instrument: str, workspace_name: str, run_snapshot: RunSnapshot) -> None:
    """
    Initialize the instrument workspace for a new run.

    This function loads an empty instrument workspace for the specified instrument,
    applies the detector-to-spectrum mapping and start time from the Valkey run snapshot,
    and prepares the workspace to accumulate neutron events and proton charge.

    :param instrument: The name of the instrument to initialize the workspace for.
    :param workspace_name: The name to assign to the newly created workspace.
    :param run_snapshot: The Valkey RunSnapshot containing run metadata and detector mapping.
    :return: None
    """
    external_logger = logging.getLogger(f"external_{INSTRUMENT}")
    external_logger.info("Initializing workspace for run")
    AnalysisDataService.clear()

    with capture_and_tee(external_logger):
        LoadEmptyInstrument(InstrumentName=instrument, OutputWorkspace=workspace_name, MakeEventWorkspace=True)
        detector_ids = np.array(run_snapshot.detector_ids)
        spectrum = np.array(run_snapshot.spectra)
        ws = mtd[workspace_name]
        ws.getAxis(0).setUnit("TOF")

        start_time_ms = run_snapshot.start_time_ms
        if start_time_ms > 0:
            start_iso = datetime.datetime.fromtimestamp(start_time_ms / 1000.0, tz=datetime.UTC).strftime(
                "%Y-%m-%dT%H:%M:%S"
            )
            AddSampleLog(Workspace=workspace_name, LogName="start_time", LogText=start_iso, LogType="String")

        detector_ids = np.array(ws.getIndicesFromDetectorIDs(detector_ids.tolist()))
        complete_spectrum = np.array(ws.getSpectrumNumbers())
        ids = [complete_spectrum[detector_ids[np.where(spectrum == sp)[0]]] for sp in np.unique(spectrum)]
        outstr = f"{len(ids)}\n" + "\n".join(
            [
                f"{sp}\n{len(detector_id)}\n" + " ".join([str(v) for v in detector_id])
                for sp, detector_id in enumerate(ids)
            ]
        )
        mapfile = Path("insttemp.map")
        with mapfile.open("w") as f:
            f.write(outstr)
        GroupDetectors(ws, str(mapfile), OutputWorkspace=workspace_name)

        proton_charge = FloatTimeSeriesProperty("proton_charge")
        proton_charge.units = "uAh"
        mtd[workspace_name].getRun().addProperty("proton_charge", proton_charge, True)
