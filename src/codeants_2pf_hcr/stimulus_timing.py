"""Recorded stimulus timing from ScanImage TIFF headers.

The stimulus computer presents every phase frame-locked and chained (each
phase starts when the previous one has flipped its last frame), so real
presentation runs ~0.3 % slower than the planned schedule; by the 20th trial of
a block a stimulus starts ~3 s after its planned time (timing audit
2026-11-19). The planned schedule is therefore not a record of presentation.

ScanImage records, on the same clock as every imaging frame, the rising edge of
the stimulus aux trigger (stimulus appearance) and the timestamp of every raw
frame. This module turns those headers into one timing table per imaging
session that places every logged stimulus phase on the Suite2p trace grid.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

# ScanImage aux input wired to the stimulus computer's stimulus pin; it goes
# high at stimulus appearance and low at stimulus end (only rising edges are logged).
AUX_ONSET_CHANNEL = 0
# Largest allowed disagreement between an aux onset and the experiment-log onset
# after the per-block clock fit. The audit measured <= 0.25 ms; anything near
# this limit means the aux pulses and the log trials are mismatched.
MAX_ONSET_FIT_RESIDUAL_S = 0.010
# The stimulus computer logs ``B*_start`` after its 50 ms acquisition pulse, so the
# fitted ScanImage time of the logged block start must fall just after the block's
# acquisition trigger (measured 50.4-51.4 ms in all sessions). This anchors the fit
# in absolute time, which an aux-to-log interval match alone cannot do.
LOGGED_BLOCK_START_AFTER_TRIGGER_S = (0.0, 0.2)

TIMING_DIR_PARTS = ("03_analysis", "functional", "stimulus_timing")


def read_scanimage_frame_timing(tiff_path: str | Path) -> dict[str, Any]:
    """Read per-page timestamps and stimulus aux onsets from one raw ScanImage TIFF.

    Args:
        tiff_path: Raw ScanImage TIFF (one acquisition block).

    Returns:
        Dict with ``page_timestamps_s`` (n_pages,), ``acq_trigger_s`` (block
        acquisition trigger) and ``aux_onsets_s`` (stimulus aux rising edges
        after the acquisition trigger), all on the ScanImage session clock.
    """
    import tifffile

    page_timestamps: list[float] = []
    aux_onsets: list[float] = []
    acq_trigger = np.nan
    with tifffile.TiffFile(str(tiff_path)) as tif:
        tif.pages.cache = False
        for page in tif.pages:
            desc = page.description
            page_timestamps.append(float(re.search(r"^frameTimestamps_sec = (\S+)", desc, re.M).group(1)))
            if not np.isfinite(acq_trigger):
                acq_trigger = float(re.search(r"^acqTriggerTimestamps_sec = (\S+)", desc, re.M).group(1))
            aux = re.search(rf"^auxTrigger{AUX_ONSET_CHANNEL} = \[([^\]]*)\]", desc, re.M)
            if aux and aux.group(1).strip():
                aux_onsets.extend(float(v) for v in re.findall(r"-?\d+\.?\d*(?:[eE][-+]?\d+)?", aux.group(1)))
    onsets = np.asarray(sorted(set(aux_onsets)), dtype=float)
    # Pulses before the trigger belong to the previous (unrecorded) period.
    onsets = onsets[onsets > acq_trigger]
    return {
        "page_timestamps_s": np.asarray(page_timestamps, dtype=float),
        "acq_trigger_s": float(acq_trigger),
        "aux_onsets_s": onsets,
    }


def plane_frame_times(
    page_timestamps_s: np.ndarray,
    *,
    n_planes: int,
    n_frames_per_plane: int,
    volume_flyback_frames: int,
    remove_first_frame: bool,
) -> np.ndarray:
    """Acquisition time of every averaged plane frame, as written by resonant preprocessing.

    Mirrors ``write_resonant_streaming`` (calcium-imaging-pipeline): each volume
    holds ``n_planes * n_frames_per_plane`` pages followed by flyback pages; each
    plane frame is the mean of its repeated pages, optionally without the first.
    The time of a plane frame is the mean timestamp of the pages averaged into it.

    Returns:
        Array of shape ``(n_volumes, n_planes)`` in seconds on the ScanImage clock.
    """
    pages_per_volume = n_planes * n_frames_per_plane + volume_flyback_frames
    n_pages = len(page_timestamps_s)
    if n_pages % pages_per_volume != 0:
        raise ValueError(f"{n_pages} pages is not a whole number of {pages_per_volume}-page volumes")
    volumes = np.asarray(page_timestamps_s, dtype=float).reshape(-1, pages_per_volume)
    kept = volumes[:, : n_planes * n_frames_per_plane].reshape(-1, n_planes, n_frames_per_plane)
    if remove_first_frame:
        kept = kept[:, :, 1:]
    return kept.mean(axis=2)


def _block_events(df_evt_full: pd.DataFrame, block: str) -> pd.DataFrame:
    rows = df_evt_full[df_evt_full["event"].astype(str).str.startswith(f"{block}_")]
    return rows.sort_values("time").reset_index(drop=True)


def _logged_stimuli(block_events: pd.DataFrame, block: str) -> pd.DataFrame:
    """Logged stimulus phases of one block: index, type, onset and end (next poststim pause)."""
    rows = []
    for event, time in zip(block_events["event"].astype(str), block_events["time"].astype(float)):
        match = re.match(rf"^{block}_stim(\d+)_(.+)$", event)
        if not match:
            continue
        stim_idx = int(match.group(1))
        post = block_events.loc[block_events["event"] == f"{block}_poststim{stim_idx}_pause", "time"]
        if post.empty:
            raise RuntimeError(f"[stim-timing] {block} stimulus {stim_idx} has no logged poststimulus pause")
        rows.append({"block": block, "stim_idx": stim_idx, "type": match.group(2), "log_onset_s": time, "log_end_s": float(post.iloc[0])})
    return pd.DataFrame(rows, columns=["block", "stim_idx", "type", "log_onset_s", "log_end_s"])


def build_recorded_stimulus_timing(
    block_tiffs: list[str | Path],
    df_evt_full: pd.DataFrame,
    *,
    n_planes: int,
    n_frames_per_plane: int,
    volume_flyback_frames: int,
    remove_first_frame: bool,
) -> dict[str, pd.DataFrame]:
    """Place every logged stimulus of one imaging session on the ScanImage clock and trace grid.

    Raw TIFF ``i`` (in acquisition order) is block ``B{i}`` of the experiment log.
    In blocks with stimuli, the aux onsets are matched one-to-one, in order, to the
    logged onsets, and a linear fit (log clock -> ScanImage clock) maps every other
    logged event of that block. Blocks without stimuli are mapped by their
    acquisition trigger alone.

    Args:
        block_tiffs: Raw TIFFs of the session in acquisition order.
        df_evt_full: Complete experiment log (``event``, ``time`` in log seconds).
        n_planes, n_frames_per_plane, volume_flyback_frames, remove_first_frame:
            Resonant preprocessing parameters (from the preprocessing metadata).

    Returns:
        Dict of tables ``blocks``, ``stimuli`` and ``volumes`` (see column names).
        ``*_trace_frame`` columns are fractional indices on the concatenated
        per-plane trace, using the volume-centre time (mean over planes); a
        plane's own frame time differs by at most half a volume interval.
    """
    block_rows, stim_tables, volume_tables = [], [], []
    first_frame = 0
    for block_idx, tiff in enumerate(block_tiffs):
        block = f"B{block_idx}"
        timing = read_scanimage_frame_timing(tiff)
        plane_times = plane_frame_times(
            timing["page_timestamps_s"],
            n_planes=n_planes,
            n_frames_per_plane=n_frames_per_plane,
            volume_flyback_frames=volume_flyback_frames,
            remove_first_frame=remove_first_frame,
        )
        n_volumes = plane_times.shape[0]
        volumes = pd.DataFrame(plane_times, columns=[f"t_plane{p}_s" for p in range(n_planes)])
        volumes.insert(0, "block", block)
        volumes.insert(1, "volume", np.arange(n_volumes))
        volumes.insert(2, "trace_frame", first_frame + np.arange(n_volumes))
        volumes["t_volume_s"] = plane_times.mean(axis=1)
        volume_tables.append(volumes)

        events = _block_events(df_evt_full, block)
        if events.empty:
            raise RuntimeError(f"[stim-timing] experiment log has no events for {block} ({Path(tiff).name})")
        start = events.loc[events["event"] == f"{block}_start", "time"]
        log_block_start = float(start.iloc[0]) if len(start) else float(events["time"].min())
        stimuli = _logged_stimuli(events, block)
        aux = timing["aux_onsets_s"]
        if len(stimuli):
            if len(aux) != len(stimuli):
                raise RuntimeError(
                    f"[stim-timing] {Path(tiff).name}: {len(aux)} aux onsets but {len(stimuli)} logged stimuli in {block}"
                )
            rate, offset = np.polyfit(stimuli["log_onset_s"].to_numpy(), aux, 1)
            residual = aux - (offset + rate * stimuli["log_onset_s"].to_numpy())
            if np.max(np.abs(residual)) > MAX_ONSET_FIT_RESIDUAL_S:
                raise RuntimeError(
                    f"[stim-timing] {Path(tiff).name}: aux onsets do not match the logged onsets "
                    f"(max fit residual {np.max(np.abs(residual)) * 1e3:.1f} ms)"
                )
            start_after_trigger = offset + rate * log_block_start - timing["acq_trigger_s"]
            lo, hi = LOGGED_BLOCK_START_AFTER_TRIGGER_S
            if not lo <= start_after_trigger <= hi:
                raise RuntimeError(
                    f"[stim-timing] {Path(tiff).name}: logged {block}_start maps {start_after_trigger * 1e3:.1f} ms after the "
                    f"acquisition trigger (expected {lo * 1e3:.0f}-{hi * 1e3:.0f} ms); wrong raw file or log?"
                )
            stimuli["scanimage_onset_s"] = aux
            stimuli["scanimage_end_s"] = offset + rate * stimuli["log_end_s"]
            for col in ("onset", "end"):
                stimuli[f"{col}_trace_frame"] = scanimage_time_to_trace_frame(stimuli[f"scanimage_{col}_s"].to_numpy(), volumes)
            stim_tables.append(stimuli)
            max_residual_ms = float(np.max(np.abs(residual)) * 1e3)
        else:
            if len(aux):
                raise RuntimeError(f"[stim-timing] {Path(tiff).name}: {len(aux)} aux onsets in {block}, which logs no stimuli")
            rate, offset = 1.0, timing["acq_trigger_s"] - log_block_start
            max_residual_ms = np.nan
        block_rows.append({
            "block": block,
            "raw_tiff": Path(tiff).name,
            "n_volumes": n_volumes,
            "first_trace_frame": first_frame,
            "acq_trigger_s": timing["acq_trigger_s"],
            "log_block_start_s": log_block_start,
            "log_to_scanimage_rate": float(rate),
            "log_to_scanimage_offset_s": float(offset),
            "n_aux_onsets": len(aux),
            "max_onset_fit_residual_ms": max_residual_ms,
            "logged_start_after_trigger_ms": float(start_after_trigger * 1e3) if len(stimuli) else np.nan,
        })
        first_frame += n_volumes

    if not stim_tables:
        raise RuntimeError("[stim-timing] no block of this session logs any stimulus")
    return {
        "blocks": pd.DataFrame(block_rows),
        "stimuli": pd.concat(stim_tables, ignore_index=True),
        "volumes": pd.concat(volume_tables, ignore_index=True),
    }


def scanimage_time_to_trace_frame(times_s: np.ndarray, block_volumes: pd.DataFrame) -> np.ndarray:
    """Fractional trace-frame index of ScanImage-clock times within one acquisition block.

    Interpolates on the block's volume-centre times. Times just before the first
    or after the last volume (e.g. block-end events) are extrapolated with the
    block's mean volume interval, never across the gap to a neighbouring block.
    """
    t = block_volumes["t_volume_s"].to_numpy(dtype=float)
    frame = block_volumes["trace_frame"].to_numpy(dtype=float)
    times = np.asarray(times_s, dtype=float)
    volume_interval_s = (t[-1] - t[0]) / (len(t) - 1)
    out = np.interp(times, t, frame)
    before, after = times < t[0], times > t[-1]
    out[before] = frame[0] + (times[before] - t[0]) / volume_interval_s
    out[after] = frame[-1] + (times[after] - t[-1]) / volume_interval_s
    return out


def recorded_timing_paths(fish_dir: str | Path, fish_id: str, session_label: str) -> dict[str, Path]:
    """Canonical locations of one session's recorded-timing tables."""
    base = Path(fish_dir).joinpath(*TIMING_DIR_PARTS)
    stem = f"{fish_id}_{session_label}_recorded_stimulus_timing"
    return {
        "blocks": base / f"{stem}_blocks.csv",
        "stimuli": base / f"{stem}_stimuli.csv",
        "volumes": base / f"{stem}_volumes.csv.gz",
        "provenance": base / f"{stem}_provenance.json",
    }


def load_recorded_stimulus_timing(fish_dir: str | Path, fish_id: str, session_label: str) -> dict[str, Any] | None:
    """Load one session's recorded-timing tables and provenance.

    Returns ``None`` when none were extracted; raises when only some files exist.
    """
    paths = recorded_timing_paths(fish_dir, fish_id, session_label)
    present = {key: path.exists() for key, path in paths.items()}
    if not any(present.values()):
        return None
    if not all(present.values()):
        missing = [str(paths[key]) for key, ok in present.items() if not ok]
        raise FileNotFoundError(f"[stim-timing] incomplete recorded timing for {fish_id} {session_label}; missing {missing}")
    tables: dict[str, Any] = {key: pd.read_csv(paths[key]) for key in ("blocks", "stimuli", "volumes")}
    tables["provenance"] = json.loads(paths["provenance"].read_text())
    return tables


def validate_recorded_timing_against_log(
    recorded: dict[str, Any],
    df_evt_full: pd.DataFrame,
    *,
    log_path: str | Path | None,
    preprocessing_metadata_path: str | Path | None = None,
    tag: str = "[stim-timing]",
) -> None:
    """Reject recorded-timing tables that do not belong to the experiment log being scored.

    Tables loaded from disk (they carry ``provenance``) must name the log and
    preprocessing metadata by content hash: the log being scored must be that log,
    and the session's current preprocessing metadata (``preprocessing_metadata_path``,
    else the extraction-time path) must have the same content. For all
    tables, the logged stimulus trials (block, index, type) must be exactly the
    recorded ones, and each logged onset must map onto its aux onset through the
    saved per-block clock fit.
    """
    provenance = recorded.get("provenance")
    if provenance is not None:
        log_hash = provenance.get("experiment_log_sha256")
        preproc_hash = provenance.get("preprocessing_metadata_sha256")
        if not log_hash or not preproc_hash:
            raise RuntimeError(f"{tag} recorded timing predates hashed provenance; re-run tools/extract_stimulus_timing.py --overwrite")
        if log_path is None or _sha256(log_path) != log_hash:
            raise RuntimeError(f"{tag} experiment log {log_path} is not the log its stimulus timing was extracted from")
        preproc = Path(preprocessing_metadata_path or provenance["preprocessing_metadata"])
        if not preproc.exists() or _sha256(preproc) != preproc_hash:
            raise RuntimeError(f"{tag} preprocessing metadata {preproc} changed since its stimulus timing was extracted")
    stimuli = recorded["stimuli"]
    logged = pd.concat(
        [table for block in _event_blocks(df_evt_full) if len(table := _logged_stimuli(_block_events(df_evt_full, block), block))],
        ignore_index=True,
    )
    keys = ["block", "stim_idx", "type"]
    if logged[keys].astype(str).values.tolist() != stimuli[keys].astype(str).values.tolist():
        raise RuntimeError(f"{tag} logged stimulus trials differ from the recorded-timing table")
    fit = recorded["blocks"].set_index("block")
    predicted = (
        fit.loc[logged["block"], "log_to_scanimage_offset_s"].to_numpy()
        + fit.loc[logged["block"], "log_to_scanimage_rate"].to_numpy() * logged["log_onset_s"].to_numpy()
    )
    worst = float(np.max(np.abs(predicted - stimuli["scanimage_onset_s"].to_numpy())))
    if worst > MAX_ONSET_FIT_RESIDUAL_S:
        raise RuntimeError(f"{tag} logged onsets disagree with recorded aux onsets by up to {worst * 1e3:.1f} ms")


def _event_blocks(df_evt_full: pd.DataFrame) -> list[str]:
    blocks = df_evt_full["event"].astype(str).str.extract(r"^(B\d+)_")[0].dropna().unique().tolist()
    return sorted(blocks, key=lambda block: int(block[1:]))


def _sha256(path: str | Path) -> str:
    import hashlib

    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def session_raw_tiffs(raw_functional_dir: str | Path, session: dict[str, Any], fish_id: str) -> list[Path]:
    """Raw TIFFs of one preprocessing session, resolved inside ``raw_functional_dir``.

    The preprocessing metadata stores absolute paths from the machine that ran it,
    so only the file names are used. Some fish were renamed after preprocessing
    (L758_f07: ``L758_f07_r2_00004.tif`` is now ``L758_f07_00004.tif``); when the
    recorded name is absent, ``<fish_id>_<acquisition number>.tif`` is used. The
    aux-to-log fit in ``build_recorded_stimulus_timing`` rejects a wrong file.
    """
    raw_dir = Path(raw_functional_dir)
    out = []
    for recorded in session.get("selected_tiffs", []):
        path = raw_dir / Path(str(recorded)).name
        if not path.exists():
            number = re.search(r"_(\d{5})\.tif$", path.name)
            if number:
                path = raw_dir / f"{fish_id}_{number.group(1)}.tif"
        out.append(path)
    return out


def write_recorded_stimulus_timing(
    fish_dir: str | Path,
    fish_id: str,
    *,
    raw_functional_dir: str | Path | None = None,
    overwrite: bool = False,
) -> list[dict[str, Any]]:
    """Extract and write recorded-timing tables for every imaging session of one fish.

    Sessions and preprocessing parameters come from the functional preprocessing
    metadata; each session's experiment log is found with ``find_experiment_log``.
    Raw TIFFs are read from ``raw_functional_dir`` (default
    ``<fish>/01_raw/2p/functional``; only headers are read, so a NAS copy works).
    Each session's tables are written to temporary names, then renamed.

    Returns:
        One summary dict per session (label, paths, per-block fit residuals).
    """
    from .stimulus import discover_functional_sessions, find_experiment_log, load_events_df

    raw_dir = Path(raw_functional_dir) if raw_functional_dir else Path(fish_dir) / "01_raw" / "2p" / "functional"
    sessions = discover_functional_sessions(fish_dir, fish_id)
    if not sessions:
        raise FileNotFoundError(f"[stim-timing] no functional preprocessing metadata found for {fish_id}")
    summaries = []
    for session in sessions:
        label = str(session["session_label"])
        paths = recorded_timing_paths(fish_dir, fish_id, label)
        if paths["stimuli"].exists() and not overwrite:
            raise FileExistsError(f"[stim-timing] {paths['stimuli']} exists; pass overwrite=True to replace it")
        meta = json.loads(Path(session["preprocessing_metadata"]).read_text())
        meta_session = next(s for s in meta["sessions"] if str(s.get("session_label")) == label)
        tiffs = session_raw_tiffs(raw_dir, meta_session, fish_id)
        missing = [str(path) for path in tiffs if not path.exists()]
        if missing:
            raise FileNotFoundError(f"[stim-timing] raw TIFFs missing for {fish_id} {label}: {missing}")
        log_path = find_experiment_log(fish_dir, fish_id, session_label=label)
        if log_path is None:
            raise FileNotFoundError(f"[stim-timing] experiment log not found for {fish_id} {label}")
        tables = build_recorded_stimulus_timing(
            tiffs,
            load_events_df(log_path),
            n_planes=int(meta["n_planes"]),
            n_frames_per_plane=int(meta["n_frames_per_plane"]),
            volume_flyback_frames=int(meta["volume_flyback_frames"]),
            remove_first_frame=bool(meta["remove_first_frame"]),
        )
        provenance = {
            "fish_id": fish_id,
            "session_label": label,
            "experiment_log": str(log_path),
            "experiment_log_sha256": _sha256(log_path),
            "preprocessing_metadata": str(session["preprocessing_metadata"]),
            "preprocessing_metadata_sha256": _sha256(session["preprocessing_metadata"]),
            "raw_functional_dir": str(raw_dir),
            "raw_tiffs": [
                {"name": p.name, "name_in_preprocessing_metadata": Path(str(r)).name, "bytes": p.stat().st_size}
                for p, r in zip(tiffs, meta_session["selected_tiffs"])
            ],
            "aux_onset_channel": AUX_ONSET_CHANNEL,
            "max_onset_fit_residual_s": MAX_ONSET_FIT_RESIDUAL_S,
            "trace_frame_time": "volume centre (mean of plane frame times)",
        }
        paths["stimuli"].parent.mkdir(parents=True, exist_ok=True)
        tmp = {key: path.with_name(path.name + ".tmp") for key, path in paths.items()}
        tables["blocks"].to_csv(tmp["blocks"], index=False)
        tables["stimuli"].to_csv(tmp["stimuli"], index=False)
        tables["volumes"].to_csv(tmp["volumes"], index=False, compression="gzip")
        tmp["provenance"].write_text(json.dumps(provenance, indent=2))
        for key in paths:
            tmp[key].replace(paths[key])
        summaries.append({
            "session_label": label,
            "paths": {key: str(path) for key, path in paths.items()},
            "n_stimuli": int(len(tables["stimuli"])),
            "max_onset_fit_residual_ms": float(tables["blocks"]["max_onset_fit_residual_ms"].max()),
        })
    return summaries


__all__ = [
    "build_recorded_stimulus_timing",
    "load_recorded_stimulus_timing",
    "plane_frame_times",
    "read_scanimage_frame_timing",
    "recorded_timing_paths",
    "scanimage_time_to_trace_frame",
    "session_raw_tiffs",
    "validate_recorded_timing_against_log",
    "write_recorded_stimulus_timing",
]
