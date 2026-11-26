"""Trace export helpers for notebook cells [51], [56], [56h], and [57]."""

from __future__ import annotations
from codeants_2pf_hcr.paths import visible_glob

import json
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import numpy as np
import pandas as pd

from .stimulus import (
    StimulusConfig,
    build_stim_tables,
    effective_motion_window,
    find_experiment_log,
    find_metadata_csv,
    load_events_df,
    load_metadata_params,
    parse_float,
    parse_unilateral_stim,
    resolve_plane_stimulus_contexts,
)
from .suite2p import infer_frame_rate_from_detail
from .single_fish_notebook_stages import run_single_fish_cell_51_stage
from .midline_review import load_accepted_anatomy_midline_context


def _as_bool_series(series_in: Any) -> pd.Series:
    s = pd.Series(series_in)
    if pd.api.types.is_bool_dtype(s):
        return s.fillna(False).astype(bool)
    if pd.api.types.is_numeric_dtype(s):
        return s.fillna(0).astype(float) != 0
    return s.astype(str).str.strip().str.lower().isin({"1", "true", "t", "yes", "y"})


# Identified-cell ROI selection of [51] and the other geometry-first pair consumers (decision 2026-11-25).
GEOMETRY_FIRST_PAIRS_POLICY = "geometry_first_one_roi_per_anatomy_cell_20261125"


@dataclass(frozen=True)
class TraceExportConfig:
    recompute: bool = True
    match_policy_version: str = GEOMETRY_FIRST_PAIRS_POLICY
    trace_npy_pattern: str = "plane{plane_idx}_dff.npy"
    meta_csv_name: str = "suite2p_dff_traces_meta.csv"


@dataclass(frozen=True)
class MotionAucPlotConfig:
    onset_delay_sec: float = 10.0
    stim_time_scale: float = 1.0
    measure_start_block: int | str = 1
    measure_start_event: str = "start"
    remove_interblock_gaps: bool = True
    min_valid_frac: float = 0.5
    min_trials_per_panel: int = 1
    dfof_baseline_pct: float = 10.0
    dfof_eps: float = 1e-6
    response_low_class: str = "low activity"
    response_unavailable_class: str = "response unavailable"
    active_class: str = "Active neurons"
    inactive_class: str = "Low-quality traces"


def prepare_pairs_for_unique_cells(pairs_df: pd.DataFrame, *, strict: bool = True, tag: str = "[stim]") -> pd.DataFrame:
    req_cols = ["gene", "conf_mask", "conf_label", "anat_label", "func_label", "plane"]
    missing = [col for col in req_cols if col not in pairs_df.columns]
    if missing:
        msg = f"{tag} mapping missing required columns for unique anat-cell traces: {missing}"
        if strict:
            raise RuntimeError(msg)
        return pairs_df.iloc[0:0].copy()

    out = pairs_df.copy()
    if "is_selected_for_analysis" in out.columns:
        selected = _as_bool_series(out["is_selected_for_analysis"])
        n_not_selected = int((~selected).sum())
        if strict and n_not_selected > 0:
            raise RuntimeError(
                f"{tag} mapping contains {n_not_selected} non-selected rows. "
                "Use the dedup analysis mapping from [50] (conf_to_func_pairs.csv)."
            )
        out = out[selected].copy()

    gene_clean = (
        out["gene"]
        .astype("string")
        .str.strip()
        .replace({"": pd.NA, "nan": pd.NA, "none": pd.NA, "null": pd.NA})
    )
    out["gene"] = gene_clean
    for col in ("conf_label", "anat_label", "func_label", "plane"):
        out[col] = pd.to_numeric(out[col], errors="coerce")
    required_nonnull = out[["gene", "conf_label", "anat_label", "func_label", "plane"]].notna().all(axis=1)
    n_drop = int((~required_nonnull).sum())
    if strict and n_drop > 0:
        raise RuntimeError(
            f"{tag} mapping has {n_drop} rows with missing required fields after parsing. "
            "Re-run [50] to regenerate clean mapping."
        )
    out = out[required_nonnull].copy()
    if out.empty:
        return out
    out["conf_label"] = out["conf_label"].astype(int)
    out["anat_label"] = out["anat_label"].astype(int)
    out["func_label"] = out["func_label"].astype(int)
    out["plane"] = out["plane"].astype(int)
    return out


def resolve_conf_func_csv_analysis(
    *,
    out_reg: str | Path,
    run_config: dict[str, Any] | None = None,
    conf_func_csv: str | Path | None = None,
    fish_id: str | None = None,
) -> Path:
    """Resolve the HCR-centric ``conf_to_func_pairs.csv`` path (honours ``CONF_FUNC_CSV_ANALYSIS``).

    Deprecated: no package code uses it since identified-cell ROIs became geometry-first
    (decision 2026-11-25; use ``load_geometry_first_gene_pairs``). Kept for
    ``tools/refactor_notebook_phase3.py``.
    """
    out_reg_path = Path(out_reg)
    default_conf = out_reg_path / "conf_to_func_pairs.csv"
    rc = run_config if isinstance(run_config, dict) else {}
    override = rc.get("CONF_FUNC_CSV_ANALYSIS", conf_func_csv)
    if override is None:
        return default_conf
    override_path = Path(str(override))
    if fish_id is not None:
        fish = str(fish_id)
        if fish in str(override_path):
            return override_path
        try:
            if override_path.resolve(strict=False) == default_conf.resolve(strict=False):
                return override_path
        except Exception:
            pass
        if override_path.name.startswith("conf_to_func_pairs") and override_path.parent == out_reg_path:
            return override_path
        return default_conf
    return override_path


def _find_suite2p_plane_dir_for_auc(detail_df: pd.DataFrame, plane_idx: int, *, suite2p_root: str | Path | None) -> Path | None:
    plane_idx_int = int(plane_idx)
    if "func_source" in detail_df.columns:
        srcs = (
            detail_df.loc[detail_df["plane_idx"] == plane_idx_int, "func_source"]
            .dropna()
            .astype(str)
            .unique()
            .tolist()
        )
        for src in srcs:
            path = Path(src)
            if path.exists():
                return path
    if suite2p_root is not None:
        fallback = Path(suite2p_root) / f"plane{plane_idx_int}"
        if fallback.exists():
            return fallback
    return None


def _find_suite2p_npy(plane_dir: str | Path, kind: str) -> Path | None:
    plane_dir_p = Path(plane_dir)
    exact = plane_dir_p / f"{kind}.npy"
    if exact.exists():
        return exact
    plane_match = re.search(r"plane(\d+)", str(plane_dir_p.name))
    if plane_match:
        tagged_hits = sorted(visible_glob(plane_dir_p, f"*plane{int(plane_match.group(1))}_{kind}.npy"))
        if tagged_hits:
            return tagged_hits[0]
    hits: list[Path] = []
    for pattern in (f"*_{kind}.npy", f"*{kind}.npy"):
        hits.extend(sorted(visible_glob(plane_dir_p, pattern)))
    hits = sorted(set(hits))
    return hits[0] if hits else None


def _block_key_for_auc(block_label: str) -> int | str:
    match = re.search(r"\d+", str(block_label))
    return int(match.group(0)) if match else str(block_label)


def _load_suite2p_dff_map_for_auc(
    detail_df: pd.DataFrame,
    *,
    suite2p_root: str | Path | None,
    baseline_pct: float,
    eps: float,
) -> dict[int, dict[str, Any]]:
    s2p_map: dict[int, dict[str, Any]] = {}
    plane_vals = detail_df["plane_idx"].dropna().astype(int).unique().tolist() if "plane_idx" in detail_df.columns else []
    for plane_idx in sorted(plane_vals):
        plane_dir = _find_suite2p_plane_dir_for_auc(detail_df, plane_idx, suite2p_root=suite2p_root)
        if plane_dir is None:
            continue
        f_path = _find_suite2p_npy(plane_dir, "F")
        if f_path is None:
            continue
        f_raw = np.asarray(np.load(f_path, allow_pickle=True), dtype=np.float32)
        f0 = np.percentile(f_raw, float(baseline_pct), axis=1, keepdims=True)
        dff = (f_raw - f0) / (f0 + float(eps))
        s2p_map[int(plane_idx)] = {
            "dff": dff,
            "plane_dir": str(plane_dir),
            "F_path": str(f_path),
        }
    return s2p_map


def _load_midline_bundle(midline_json: str | Path, *, fish_id: str | None) -> tuple[dict[str, Any], Path]:
    midline_path = Path(midline_json)
    if not midline_path.exists():
        raise RuntimeError(f"[56i] Missing midline JSON: {midline_path}")
    try:
        bundle = json.loads(midline_path.read_text())
    except Exception as exc:
        raise RuntimeError(f"[56i] Failed to parse midline JSON: {midline_path}") from exc
    if not isinstance(bundle, dict):
        raise RuntimeError(f"[56i] Midline JSON must contain an object bundle: {midline_path}")
    bundle_fish = str(bundle.get("fish_id", "")).strip()
    current = str(fish_id or "").strip()
    if bundle_fish and current and bundle_fish != current:
        raise RuntimeError(
            f"[56i] midline bundle fish_id={bundle_fish!r} does not match current fish_id={current!r}."
        )
    return bundle, midline_path


def _infer_midline_space(bundle: dict[str, Any]) -> str:
    for key in ("midline_space", "space"):
        value = bundle.get(key)
        if value is None:
            continue
        label = str(value).strip().lower()
        if label in {"anat", "func"}:
            return label
    src_label = ((bundle.get("base", {}) or {}).get("source_label", None))
    label = str(src_label).strip().lower() if src_label is not None else ""
    if label in {"warped", "tform-preview", "warped-raw"}:
        return "anat"
    return "func"


def _annotate_midline_side(
    df_in: pd.DataFrame,
    bundle: dict[str, Any],
    *,
    x_col: str,
    y_col: str,
    plane_col: str = "plane_idx",
) -> pd.DataFrame:
    out = df_in.copy()
    signed = np.full(len(out), np.nan, dtype=float)
    per_plane = bundle.get("per_plane", {}) if isinstance(bundle.get("per_plane", {}), dict) else {}
    side_labels = bundle.get("side_labels", {}) if isinstance(bundle.get("side_labels", {}), dict) else {}
    pos_label = str(side_labels.get("positive", "left")).strip().lower()
    neg_label = str(side_labels.get("negative", "right")).strip().lower()
    if pos_label not in {"left", "right"}:
        pos_label = "left"
    if neg_label not in {"left", "right"}:
        neg_label = "right" if pos_label == "left" else "left"
    try:
        band = float(bundle.get("manual", {}).get("uncertain_band_px", 0.0))
    except Exception:
        band = 0.0

    for plane_idx, idx in out.groupby(plane_col).groups.items():
        params = per_plane.get(str(int(plane_idx)), per_plane.get(int(plane_idx), None))
        if not isinstance(params, dict):
            continue
        try:
            x0 = float(params.get("x0", np.nan))
            y0 = float(params.get("y0", np.nan))
            th = np.deg2rad(float(params.get("theta_deg", np.nan)))
        except Exception:
            continue
        if not (np.isfinite(x0) and np.isfinite(y0) and np.isfinite(th)):
            continue
        nx = -np.sin(th)
        ny = np.cos(th)
        pos = out.index.get_indexer(idx)
        xv = pd.to_numeric(out.loc[idx, x_col], errors="coerce").to_numpy(dtype=float)
        yv = pd.to_numeric(out.loc[idx, y_col], errors="coerce").to_numpy(dtype=float)
        signed[pos] = (xv - x0) * nx + (yv - y0) * ny

    out["midline_signed_dist_px"] = signed
    out["midline_side"] = "unknown"
    finite = np.isfinite(signed)
    out.loc[finite & (signed > band), "midline_side"] = pos_label
    out.loc[finite & (signed < -band), "midline_side"] = neg_label
    out.loc[finite & (np.abs(signed) <= band), "midline_side"] = "midline"
    out["midline_uncertain"] = np.abs(signed) <= band
    return out


def load_midline_context(midline_json: str | Path, *, fish_id: str | None = None) -> dict[str, Any]:
    bundle, bundle_path = _load_midline_bundle(midline_json, fish_id=fish_id)
    return {
        "bundle": bundle,
        "bundle_path": bundle_path,
        "midline_space": _infer_midline_space(bundle),
    }


def _midline_bundle_from_context(midline_context: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
    if not isinstance(midline_context, dict):
        raise TypeError("midline_context must be a dict returned by load_midline_context or a midline bundle")
    bundle = midline_context.get("bundle", midline_context)
    if not isinstance(bundle, dict):
        raise TypeError("midline_context does not contain a midline bundle")
    space = midline_context.get("midline_space")
    return bundle, str(space).strip().lower() if space is not None else None


def _select_midline_xy_columns(df_in: pd.DataFrame, *, midline_space: str | None) -> tuple[str, str]:
    if midline_space == "anat" and {"centroid_x_anat", "centroid_y_anat"}.issubset(df_in.columns):
        return "centroid_x_anat", "centroid_y_anat"
    if {"centroid_x_func", "centroid_y_func"}.issubset(df_in.columns):
        return "centroid_x_func", "centroid_y_func"
    if {"x", "y"}.issubset(df_in.columns):
        return "x", "y"
    raise RuntimeError("midline annotation requires centroid_x/centroid_y or x/y coordinate columns")


def annotate_midline_side(
    df_in: pd.DataFrame,
    midline_context: dict[str, Any],
    *,
    x_col: str | None = None,
    y_col: str | None = None,
    plane_col: str = "plane_idx",
) -> pd.DataFrame:
    bundle, space = _midline_bundle_from_context(midline_context)
    midline_space = space if space in {"anat", "func"} else _infer_midline_space(bundle)
    if x_col is None or y_col is None:
        x_col, y_col = _select_midline_xy_columns(df_in, midline_space=midline_space)
    out = _annotate_midline_side(df_in, bundle, x_col=str(x_col), y_col=str(y_col), plane_col=plane_col)
    if midline_space:
        out["midline_space"] = midline_space
    return out


def filter_high_confidence_pairs(
    pairs_df: pd.DataFrame,
    *,
    low_conf_columns: tuple[str, ...] = (
        "_is_low_conf_match_any_globalR50",
        "_is_low_conf_func_anat_globalR50",
        "_is_low_conf_hcr_anat_globalR50",
        "is_low_confidence_segmentation",
    ),
    return_stats: bool = False,
) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, int]]:
    out = pairs_df.copy()
    n_before = int(len(out))
    used_columns = [column for column in low_conf_columns if column in out.columns]
    low_any = pd.Series(False, index=out.index)
    stats: dict[str, int] = {"n_before": n_before}
    for column in used_columns:
        col_low = _as_bool_series(out[column])
        col_low.index = out.index
        low_any = low_any | col_low
        stats[f"n_low_{column}"] = int(col_low.sum())
    stats["n_low_any"] = int(low_any.sum())
    filtered = out.loc[~low_any].copy()
    stats["n_after"] = int(len(filtered))
    if return_stats:
        return filtered, stats
    return filtered


def extract_window_with_padding(
    trace: np.ndarray,
    idx0: int,
    idx1: int,
    *,
    mode: str = "pad_nan",
    min_valid_frac: float = 0.0,
) -> tuple[np.ndarray | None, int, int]:
    arr = np.asarray(trace)
    n_frames = int(arr.shape[0])
    win_len = int(idx1 - idx0)
    if win_len <= 0:
        return None, 0, 0
    mode_clean = str(mode).strip().lower()
    if mode_clean == "strict":
        if idx0 < 0 or idx1 > n_frames:
            return None, 0, win_len
        seg = arr[int(idx0) : int(idx1)]
        return seg, int(np.isfinite(seg).sum()), win_len
    if mode_clean not in {"pad_nan", "pad", "nan"}:
        raise ValueError(f"unsupported window extraction mode: {mode}")
    seg = np.full(win_len, np.nan, dtype=np.float32)
    src0 = max(int(idx0), 0)
    src1 = min(int(idx1), n_frames)
    if src1 > src0:
        dst0 = src0 - int(idx0)
        seg[dst0 : dst0 + (src1 - src0)] = arr[src0:src1]
    n_valid = int(np.isfinite(seg).sum())
    min_required = max(1, int(np.ceil(float(min_valid_frac) * float(win_len))))
    if n_valid < min_required:
        return None, n_valid, win_len
    return seg, n_valid, win_len


def _build_stim_tables_for_auc(
    detail_df: pd.DataFrame,
    *,
    fish_dir: str | Path,
    fish_id: str,
    config: MotionAucPlotConfig,
    experiment_log_csv: str | Path | None,
    experiment_meta_csv: str | Path | None,
    suite2p_root: str | Path | None,
) -> tuple[float, pd.DataFrame, pd.DataFrame, Path | None, Path]:
    meta_path = Path(experiment_meta_csv) if experiment_meta_csv else find_metadata_csv(fish_dir, fish_id)
    fps = None
    if meta_path is not None and meta_path.exists():
        params = load_metadata_params(meta_path)
        fps = parse_float(params.get("framerate", params.get("frame_rate", params.get("fps"))))
    if fps is None or float(fps) <= 0:
        fps = infer_frame_rate_from_detail(detail_df, suite2p_root=suite2p_root)
    if fps is None or float(fps) <= 0:
        raise RuntimeError("[56i] could not determine frame rate for AUC computation")

    log_path = Path(experiment_log_csv) if experiment_log_csv else find_experiment_log(fish_dir, fish_id)
    if log_path is None or not log_path.exists():
        raise RuntimeError("[56i] experiment log not found for AUC computation")
    df_evt_local = load_events_df(log_path)
    df_evt_local["time"] = df_evt_local["time"].astype(float) * float(config.stim_time_scale)

    if config.measure_start_block is not None:
        block_label = (
            config.measure_start_block
            if isinstance(config.measure_start_block, str)
            else f"B{int(config.measure_start_block)}"
        )
        start_event = f"{block_label}_{config.measure_start_event}"
        start_match = df_evt_local.loc[df_evt_local["event"] == start_event, "time"]
        if len(start_match):
            t0 = float(start_match.iloc[0])
        else:
            block_rows = df_evt_local[df_evt_local["event"].str.startswith(f"{block_label}_")]
            t0 = float(block_rows["time"].min()) if not block_rows.empty else None
        if t0 is not None:
            df_evt_local["time"] = df_evt_local["time"] - t0
            df_evt_local = df_evt_local[df_evt_local["time"] >= 0].reset_index(drop=True)

    if bool(config.remove_interblock_gaps):
        block_codes: list[str] = []
        for event in df_evt_local["event"]:
            match = re.match(r"^(B\d+)_", str(event))
            if match:
                block_codes.append(match.group(1))
        block_codes = sorted(set(block_codes), key=_block_key_for_auc)

        blocks = []
        for block in block_codes:
            block_events = df_evt_local[df_evt_local["event"].str.startswith(f"{block}_")]
            if block_events.empty:
                continue
            block_start = None
            block_end = None
            start_rows = block_events.loc[block_events["event"] == f"{block}_start", "time"]
            if len(start_rows):
                block_start = float(start_rows.iloc[0])
            end_rows = block_events.loc[block_events["event"] == f"{block}_end", "time"]
            if len(end_rows):
                block_end = float(end_rows.iloc[0])
            if block_start is None:
                block_start = float(block_events["time"].min())
            pause_rows = block_events.loc[block_events["event"] == f"{block}_interblock_pause", "time"]
            pause_time = float(pause_rows.iloc[0]) if len(pause_rows) else None
            if block_end is None:
                block_end = pause_time
            elif pause_time is not None:
                block_end = pause_time
            if block_end is None:
                block_end = float(block_events["time"].max())
            blocks.append({"block": block, "start": block_start, "end": block_end})

        if blocks:
            blocks = sorted(blocks, key=lambda block: float(block["start"]))
            shift_map: dict[str, float] = {}
            shift = 0.0
            prev_end = None
            for block in blocks:
                orig_start = float(block["start"])
                orig_end = float(block["end"])
                if prev_end is not None:
                    shift += max(0.0, orig_start - prev_end)
                shift_map[str(block["block"])] = shift
                prev_end = orig_end

            def _shift_evt_time(row: pd.Series) -> float:
                match = re.match(r"^(B\d+)_", str(row["event"]))
                if not match:
                    return float(row["time"])
                return float(row["time"]) - shift_map.get(match.group(1), 0.0)

            df_evt_local["time"] = df_evt_local.apply(_shift_evt_time, axis=1)
            df_evt_local = df_evt_local.sort_values("time").reset_index(drop=True)

    stims = []
    for row in df_evt_local.itertuples(index=False):
        event = str(row.event)
        match = re.match(r"^(B\d+)_stim(\d+)_(.+)$", event)
        if not match:
            continue
        block = match.group(1)
        stim_idx = int(match.group(2))
        stim_type = match.group(3)
        t0 = float(row.time)
        post_name = f"{block}_poststim{stim_idx}_pause"
        end_match = df_evt_local.loc[df_evt_local["event"] == post_name, "time"]
        if len(end_match):
            end_time = float(end_match.iloc[0])
        else:
            after = df_evt_local[
                (df_evt_local["time"] > t0)
                & df_evt_local["event"].str.startswith(f"{block}_")
            ].sort_values("time")
            end_time = float(after["time"].iloc[0]) if not after.empty else np.nan
        stims.append(
            {
                "block": block,
                "stim_idx": stim_idx,
                "type": stim_type,
                "start": t0,
                "end": end_time,
                "duration": end_time - t0 if np.isfinite(end_time) else np.nan,
            }
        )

    df_stim_local = pd.DataFrame(stims)
    if df_stim_local.empty:
        raise RuntimeError("[56i] no stimuli parsed from experiment log")

    stim_side_mode = df_stim_local["type"].apply(lambda s: pd.Series(parse_unilateral_stim(str(s))))
    stim_side_mode.columns = ["stim_side", "stim_mode"]
    df_stim_local = pd.concat([df_stim_local, stim_side_mode], axis=1)
    eff = df_stim_local.apply(
        lambda row: pd.Series(
            effective_motion_window(
                row.get("start", np.nan),
                row.get("duration", np.nan),
                row.get("end", np.nan),
                float(config.onset_delay_sec),
            ),
            index=["motion_start", "motion_end", "motion_duration"],
        ),
        axis=1,
    )
    df_stim_local = pd.concat([df_stim_local, eff], axis=1)
    df_stim_local["trial_id"] = df_stim_local.apply(
        lambda row: f"{row['block']}_stim{int(row['stim_idx'])}_{row['type']}",
        axis=1,
    )
    return float(fps), df_evt_local, df_stim_local, meta_path, Path(log_path)


def _compute_roi_trial_auc_table(
    detail_df: pd.DataFrame,
    s2p_map: dict[int, dict[str, Any]],
    stim_trials_df: pd.DataFrame,
    *,
    fps: float,
    min_valid_frac: float,
) -> pd.DataFrame:
    rows = []
    trials = stim_trials_df.copy()
    trials["idx0"] = np.rint(trials["motion_start"].astype(float) * float(fps)).astype(int)
    trials["idx1"] = np.rint(trials["motion_end"].astype(float) * float(fps)).astype(int)
    trials = trials[trials["idx1"] > trials["idx0"]].reset_index(drop=True)

    for plane_idx in sorted(detail_df["plane_idx"].dropna().astype(int).unique().tolist()):
        pdata = s2p_map.get(int(plane_idx))
        if pdata is None or pdata.get("dff") is None:
            continue
        dff = np.asarray(pdata["dff"], dtype=np.float32)
        n_frames = int(dff.shape[1])
        plane_rois = detail_df.loc[detail_df["plane_idx"] == int(plane_idx), ["func_label"]].copy()
        plane_rois["func_label"] = pd.to_numeric(plane_rois["func_label"], errors="coerce")
        plane_rois = plane_rois.dropna(subset=["func_label"]).copy()
        plane_rois["func_label"] = plane_rois["func_label"].astype(int)
        plane_rois["roi_idx"] = plane_rois["func_label"] - 1
        plane_rois = plane_rois[(plane_rois["roi_idx"] >= 0) & (plane_rois["roi_idx"] < dff.shape[0])].copy()
        if plane_rois.empty:
            continue

        func_labels = plane_rois["func_label"].to_numpy(dtype=int)
        roi_idx = plane_rois["roi_idx"].to_numpy(dtype=int)
        for stim in trials.itertuples(index=False):
            idx0 = int(stim.idx0)
            idx1 = int(stim.idx1)
            win_len = idx1 - idx0
            if win_len <= 0:
                continue
            src0 = max(idx0, 0)
            src1 = min(idx1, n_frames)
            if src1 <= src0:
                continue
            seg = dff[roi_idx, src0:src1]
            n_valid = np.isfinite(seg).sum(axis=1)
            min_pts = max(1, int(np.ceil(float(min_valid_frac) * float(win_len))))
            auc_vals = np.full(func_labels.shape, np.nan, dtype=np.float32)
            ok = n_valid >= min_pts
            if np.any(ok):
                auc_vals[ok] = np.nansum(seg[ok], axis=1).astype(np.float32) / float(fps)
            rows.append(
                pd.DataFrame(
                    {
                        "plane_idx": int(plane_idx),
                        "func_label": func_labels,
                        "trial_id": stim.trial_id,
                        "stim_side": stim.stim_side,
                        "stim_mode": stim.stim_mode,
                        "auc_dff": auc_vals,
                        "n_valid_frames": n_valid.astype(int),
                        "window_frames": int(win_len),
                    }
                )
            )
    if not rows:
        return pd.DataFrame(columns=["plane_idx", "func_label", "trial_id", "stim_side", "stim_mode", "auc_dff"])
    return pd.concat(rows, ignore_index=True)


def _compute_laterality_for_auc(roi_side: str | None, stim_side: str | None) -> str | float:
    if roi_side not in {"left", "right"} or stim_side not in {"left", "right"}:
        return np.nan
    return "ipsi" if roi_side == stim_side else "contra"


def geometry_first_gene_rois(detail_df: pd.DataFrame, *, tag: str = "[56i]") -> pd.DataFrame:
    """Return one row per (gene, retained ROI) for identity-assigned anatomy cells.

    Uses the ROI master's geometry-first dedup (``is_retained_one_per_anatomy_cell``,
    written by assign-hcr-identity since 2026-11-25), so each identified anatomy cell
    contributes exactly one ROI, chosen by geometry and never by response. Genes come
    from ``identity_label`` split on "/" (a co-labelled cell appears once per gene).

    Args:
        detail_df: ROI master rows (``functional_roi_activity_identity.csv``).
        tag: consumer tag used in the error message.

    Returns:
        Columns ``plane_idx``, ``func_label``, ``gene``, ``response_class``,
        ``response_is_active``, ``bpi_category``.

    Raises:
        RuntimeError: if the master predates the geometry-first dedup columns.
    """
    required = {"has_identity_assigned", "is_retained_one_per_anatomy_cell", "identity_label"}
    missing = sorted(required - set(detail_df.columns))
    if missing:
        raise RuntimeError(
            f"{tag} functional_roi_activity_identity.csv lacks {missing}; rerun assign-hcr-identity "
            "(geometry-first dedup, decision 2026-11-25) before selecting identified-cell ROIs."
        )
    keep = _as_bool_series(detail_df["has_identity_assigned"]) & _as_bool_series(detail_df["is_retained_one_per_anatomy_cell"])
    rois = detail_df.loc[keep, ["plane_idx", "func_label", "identity_label", "response_class", "response_is_active", "bpi_category"]].copy()
    rois["gene"] = rois.pop("identity_label").astype(str).str.split("/")
    rois = rois.explode("gene")
    rois["gene"] = rois["gene"].str.strip()
    return rois[rois["gene"] != ""].reset_index(drop=True)


# Columns of the geometry-first gene pairs, in the layout of [50]'s conf_to_func_pairs.csv.
_GEOMETRY_FIRST_PAIR_MASTER_COLUMNS = {
    "plane_idx": "plane",
    "func_label": "func_label",
    "anat_label": "anat_label",
    "roi_idx": "roi_idx",
    "is_active": "is_active",
    "activity_class": "activity_class",
    "response_is_active": "response_is_active",
    "response_class": "response_class",
    "response_summary_class": "response_summary_class",
    "bpi_category": "bpi_category",
    "suite2p_is_cell": "suite2p_is_cell",
    "suite2p_activity_class": "suite2p_activity_class",
    "selected_dist_um": "dist_func_anat_um",
    "selected_overlap_px": "overlap_px_func_anat",
}
_GEOMETRY_FIRST_PAIR_HCR_COLUMNS = ["gene", "anat_label", "conf_mask", "conf_label", "conf_labels", "dist_conf_anat_um"]


def build_geometry_first_gene_pairs(
    detail_df: pd.DataFrame, hcr_status_df: pd.DataFrame, *, tag: str = "[geometry-first]"
) -> pd.DataFrame:
    """Return identified-cell ROI pairs in the ``conf_to_func_pairs.csv`` layout, chosen geometry-first.

    The ROI for each (gene, anatomy cell) is the ROI master's retained ROI
    (``geometry_first_gene_rois``), in every response state; callers that want
    the old response-positive export keep ``response_is_active`` rows. HCR-label
    fields (``conf_mask``, ``conf_label``, ``conf_labels``, ``dist_conf_anat_um``)
    are attached from ``hcr_activity_status.csv`` by (gene, anat_label): they
    describe the HCR label, not the ROI choice.

    Args:
        detail_df: one fish's ROI master rows.
        hcr_status_df: the same fish's ``hcr_activity_status.csv`` rows.
        tag: consumer tag used in error messages.

    Returns:
        One row per (gene, plane, func_label); ``plane`` is the acquisition plane index.

    Raises:
        RuntimeError: if the master lacks the dedup columns, or an identified cell
            has no HCR status row (tables from different runs).
    """
    rois = geometry_first_gene_rois(detail_df, tag=tag)[["plane_idx", "func_label", "gene"]]
    master_cols = [col for col in _GEOMETRY_FIRST_PAIR_MASTER_COLUMNS if col in detail_df.columns]
    pairs = rois.merge(detail_df[master_cols], on=["plane_idx", "func_label"], how="left", validate="many_to_one")
    pairs = pairs.rename(columns=_GEOMETRY_FIRST_PAIR_MASTER_COLUMNS)
    pairs["plane"] = pairs["plane"].astype(int)
    pairs["func_label"] = pairs["func_label"].astype(int)
    pairs["anat_label"] = pd.to_numeric(pairs["anat_label"], errors="coerce").astype("Int64")
    hcr = hcr_status_df[_GEOMETRY_FIRST_PAIR_HCR_COLUMNS].copy()
    hcr["gene"] = hcr["gene"].astype(str).str.strip()
    hcr["anat_label"] = pd.to_numeric(hcr["anat_label"], errors="coerce").astype("Int64")
    pairs = pairs.merge(hcr, on=["gene", "anat_label"], how="left", validate="many_to_one")
    n_unmatched = int(pairs["conf_label"].isna().sum())
    if n_unmatched:
        raise RuntimeError(
            f"{tag} {n_unmatched} identified (gene, anat_label) cells have no hcr_activity_status.csv row; "
            "rerun [50] and assign-hcr-identity so both tables come from the same identity run."
        )
    pairs["response_is_active"] = _as_bool_series(pairs["response_is_active"])
    pairs["match_policy_version"] = GEOMETRY_FIRST_PAIRS_POLICY
    pairs["is_selected_for_analysis"] = True
    return pairs.reset_index(drop=True)


def load_geometry_first_gene_pairs(out_reg: str | Path, *, fish_id: str, tag: str = "[geometry-first]") -> pd.DataFrame:
    """Read one fish's ROI master and HCR status from ``out_reg`` and build its geometry-first gene pairs.

    See ``build_geometry_first_gene_pairs``; rows of other fish are dropped first.
    """
    out_reg_p = Path(out_reg)
    tables = {}
    for name in ("functional_roi_activity_identity.csv", "hcr_activity_status.csv"):
        path = out_reg_p / name
        if not path.exists():
            raise RuntimeError(f"{tag} Missing {path}.")
        table = pd.read_csv(path, low_memory=False)
        if "fish_id" in table.columns:
            table = table[table["fish_id"].astype(str) == str(fish_id)].copy()
        tables[name] = table
    pairs = build_geometry_first_gene_pairs(
        tables["functional_roi_activity_identity.csv"], tables["hcr_activity_status.csv"], tag=tag
    )
    pairs.insert(0, "fish_id", str(fish_id))
    return pairs


def build_single_fish_motion_auc_plot_tables(
    *,
    fish_dir: str | Path,
    fish_id: str,
    out_reg: str | Path,
    run_config: dict[str, Any] | None = None,
    suite2p_root: str | Path | None = None,
    detail_csv: str | Path | None = None,
    midline_json: str | Path | None = None,
    accepted_midline_sidecar: str | Path | None = None,
    experiment_log_csv: str | Path | None = None,
    experiment_meta_csv: str | Path | None = None,
    scored_windows_csv: str | Path | None = None,
    points_csv: str | Path | None = None,
    counts_csv: str | Path | None = None,
    roi_panel_csv: str | Path | None = None,
    write_csv: bool = True,
    config: MotionAucPlotConfig | None = None,
) -> dict[str, Any]:
    cfg = config or MotionAucPlotConfig(
        onset_delay_sec=float((run_config or {}).get("STIM_ONSET_DELAY_SEC", 10.0)),
        remove_interblock_gaps=bool((run_config or {}).get("REMOVE_INTERBLOCK_GAPS", True)),
    )
    rc = run_config if isinstance(run_config, dict) else {}
    out_reg_p = Path(out_reg)
    detail_csv_p = Path(detail_csv) if detail_csv is not None else (out_reg_p / "functional_roi_activity_identity.csv")
    midline_json_p = Path(midline_json) if midline_json is not None else (out_reg_p / "midline_params_func_ref.json")
    points_csv_p = Path(points_csv) if points_csv is not None else (out_reg_p / "motion_auc_plot_points.csv")
    counts_csv_p = Path(counts_csv) if counts_csv is not None else (out_reg_p / "motion_auc_plot_counts.csv")
    roi_panel_csv_p = Path(roi_panel_csv) if roi_panel_csv is not None else (out_reg_p / "motion_auc_roi_panels.csv")
    gene_order = list(rc.get("GENE_ORDER", ["sst1.1", "sst1.2", "npy", "tac3b", "pth2", "cfos", "cort"]))

    if not detail_csv_p.exists():
        raise RuntimeError(f"[56i] Missing master ROI table: {detail_csv_p} (run [50i] first).")

    detail_df = pd.read_csv(detail_csv_p)
    if "fish_id" in detail_df.columns:
        detail_df = detail_df[detail_df["fish_id"].astype(str) == str(fish_id)].copy()
    if detail_df.empty:
        raise RuntimeError("[56i] functional_roi_activity_identity.csv is empty for the current fish.")

    if accepted_midline_sidecar is not None:
        midline_context = load_accepted_anatomy_midline_context(
            accepted_midline_sidecar,
            fish_id=fish_id,
            required_planes=sorted(pd.to_numeric(detail_df["plane_idx"], errors="coerce").dropna().astype(int).unique()),
        )
        bundle_path = Path(midline_context["bundle_path"])
        coord_space = "anat"
    else:
        midline_context = load_midline_context(midline_json_p, fish_id=fish_id)
        bundle_path = Path(midline_context["bundle_path"])
        coord_space = str(midline_context["midline_space"])
    if coord_space == "anat" and {"centroid_x_anat", "centroid_y_anat"}.issubset(detail_df.columns):
        x_col = "centroid_x_anat"
        y_col = "centroid_y_anat"
    elif {"centroid_x_func", "centroid_y_func"}.issubset(detail_df.columns):
        x_col = "centroid_x_func"
        y_col = "centroid_y_func"
    else:
        raise RuntimeError("[56i] master ROI table missing centroid columns required for midline assignment.")

    detail_side_df = annotate_midline_side(detail_df, midline_context, x_col=x_col, y_col=y_col, plane_col="plane_idx")
    detail_side_df = detail_side_df.rename(columns={"midline_side": "roi_side"})
    detail_side_df["roi_side_valid"] = detail_side_df["roi_side"].isin({"left", "right"})
    detail_side_df["func_label"] = pd.to_numeric(detail_side_df["func_label"], errors="coerce")
    detail_side_df["plane_idx"] = pd.to_numeric(detail_side_df["plane_idx"], errors="coerce")
    detail_side_df = detail_side_df.dropna(subset=["plane_idx", "func_label"]).copy()
    detail_side_df["plane_idx"] = detail_side_df["plane_idx"].astype(int)
    detail_side_df["func_label"] = detail_side_df["func_label"].astype(int)
    required_response_cols = {"response_class", "response_is_active", "bpi_category"}
    missing_response_cols = sorted(required_response_cols - set(detail_side_df.columns))
    if missing_response_cols:
        raise RuntimeError(
            f"[56i] master ROI table is missing response-aware columns {missing_response_cols}; rerun [50ia] and refresh functional_roi_activity_identity.csv before plotting AUC."
        )
    detail_side_df["response_is_active"] = detail_side_df["response_is_active"].map(lambda v: bool(v) if pd.notna(v) else False)
    detail_side_df["response_class"] = detail_side_df["response_class"].fillna(cfg.response_unavailable_class).astype(str)
    if "suite2p_is_cell" not in detail_side_df.columns:
        detail_side_df["suite2p_is_cell"] = detail_side_df.get("is_active", False)
    detail_side_df["suite2p_is_cell"] = detail_side_df["suite2p_is_cell"].map(lambda v: bool(v) if pd.notna(v) else False)
    suite2p_class_default = pd.Series(
        np.where(detail_side_df["suite2p_is_cell"], cfg.active_class, cfg.inactive_class),
        index=detail_side_df.index,
    )
    if "suite2p_activity_class" not in detail_side_df.columns:
        detail_side_df["suite2p_activity_class"] = suite2p_class_default
    else:
        detail_side_df["suite2p_activity_class"] = detail_side_df["suite2p_activity_class"].where(
            detail_side_df["suite2p_activity_class"].notna(),
            suite2p_class_default,
        )
    detail_side_df["suite2p_activity_class"] = detail_side_df["suite2p_activity_class"].astype(str).replace({"Inactive neurons": cfg.inactive_class})
    detail_auc_df = detail_side_df[detail_side_df["suite2p_is_cell"]].copy()
    if detail_auc_df.empty:
        raise RuntimeError("[56i] No high-quality Suite2p traces available for AUC plotting after applying the suite2p_is_cell gate.")

    s2p_map = _load_suite2p_dff_map_for_auc(
        detail_auc_df,
        suite2p_root=suite2p_root,
        baseline_pct=float(cfg.dfof_baseline_pct),
        eps=float(cfg.dfof_eps),
    )
    if not s2p_map:
        raise RuntimeError("[56i] Could not load Suite2p traces from disk for AUC plotting.")

    plane_indices = sorted(set(detail_auc_df["plane_idx"].dropna().astype(int).tolist()))
    stim_cfg = StimulusConfig(
        stim_time_scale=float(cfg.stim_time_scale),
        measure_start_block=cfg.measure_start_block,
        measure_start_event=cfg.measure_start_event,
        remove_interblock_gaps=bool(cfg.remove_interblock_gaps),
        onset_delay_sec=float(cfg.onset_delay_sec),
    )
    scored_windows: pd.DataFrame | None = None
    if scored_windows_csv is not None:
        scored_path = Path(scored_windows_csv)
        scored_windows = pd.read_csv(scored_path)
        required_windows = {
            "fish_id", "plane_idx", "session_label", "block", "stim_idx", "stim_type",
            "used_for_bpi", "scored_onset_frame", "scored_offset_frame",
            "scored_duration_sec", "response_window_policy", "fps", "timing_coordinate",
        }
        missing_windows = sorted(required_windows - set(scored_windows.columns))
        if missing_windows:
            raise ValueError(f"Scored-window provenance lacks {missing_windows}: {scored_path}")
        scored_windows = scored_windows.loc[scored_windows["fish_id"].astype(str).eq(str(fish_id))].copy()
        bpi_eligible = scored_windows["used_for_bpi"].astype(str).str.lower().isin({"true", "1"})
        scored_windows = scored_windows.loc[bpi_eligible].copy()
        if scored_windows.empty or set(scored_windows["plane_idx"].astype(int)) != set(plane_indices):
            raise ValueError("Fixed-window AUC input lacks BPI-eligible windows for every ROI plane")
        if set(scored_windows["response_window_policy"].astype(str)) != {"fixed_from_movement_onset_matched_prestim"}:
            raise ValueError("Motion AUC requires the fixed movement-onset scoring-window policy")
        if not np.allclose(scored_windows["scored_duration_sec"].astype(float), 12.5, rtol=0, atol=1e-6):
            raise ValueError("Motion AUC requires 12.5-second scored windows")
        if set(scored_windows["timing_coordinate"].astype(str)) != {"suite2p_full_trace"}:
            raise ValueError("Motion AUC requires full-Suite2p-trace window coordinates")
        side_modes = scored_windows["stim_type"].map(parse_unilateral_stim)
        scored_windows["stim_side"] = side_modes.map(lambda value: value[0])
        scored_windows["stim_mode"] = side_modes.map(lambda value: value[1])
        if scored_windows[["stim_side", "stim_mode"]].isna().any(axis=None):
            raise ValueError("BPI-eligible scored windows include a non-unilateral stimulus")
        scored_windows["trial_id"] = (
            scored_windows["block"].astype(str) + "_stim" +
            scored_windows["stim_idx"].astype(str) + "_" +
            scored_windows["stim_type"].astype(str)
        )
        scored_windows["motion_start"] = scored_windows["scored_onset_frame"].astype(float) / scored_windows["fps"].astype(float)
        scored_windows["motion_end"] = scored_windows["scored_offset_frame"].astype(float) / scored_windows["fps"].astype(float)
        plane_stim_contexts = {}
    else:
        plane_stim_contexts = resolve_plane_stimulus_contexts(
            fish_dir=fish_dir,
            fish_id=fish_id,
            plane_indices=plane_indices,
            experiment_log_csv=experiment_log_csv,
            experiment_meta_csv=experiment_meta_csv,
            config=stim_cfg,
        )
    inferred_fps = infer_frame_rate_from_detail(detail_side_df, suite2p_root=suite2p_root)

    roi_trial_tables: list[pd.DataFrame] = []
    stim_trial_tables: list[pd.DataFrame] = []
    source_rows: list[dict[str, Any]] = []
    for plane_idx in plane_indices:
        if scored_windows is not None:
            plane_windows = scored_windows.loc[scored_windows["plane_idx"].astype(int).eq(int(plane_idx))].copy()
            frame_rates = plane_windows["fps"].astype(float).unique()
            if len(frame_rates) != 1 or not np.isfinite(frame_rates[0]) or frame_rates[0] <= 0:
                raise ValueError(f"Plane {plane_idx} has ambiguous scored-window frame rate")
            ctx = {
                "frame_rate": float(frame_rates[0]), "df_stim": plane_windows,
                "session_label": ";".join(sorted(plane_windows["session_label"].astype(str).unique())),
                "log_path": Path(scored_windows_csv), "meta_path": None,
            }
        else:
            ctx = plane_stim_contexts.get(int(plane_idx))
        if ctx is None or int(plane_idx) not in s2p_map:
            continue
        fps_value = ctx.get("frame_rate")
        if fps_value is None or float(fps_value) <= 0:
            fps_value = inferred_fps
        if fps_value is None or float(fps_value) <= 0:
            raise RuntimeError("[56i] could not determine frame rate for AUC computation")
        df_stim_plane = ctx["df_stim"].copy()
        stim_trials_plane = df_stim_plane[
            df_stim_plane["stim_side"].notna()
            & df_stim_plane["stim_mode"].isin({"bout", "continuous"})
            & np.isfinite(df_stim_plane["motion_start"])
            & np.isfinite(df_stim_plane["motion_end"])
        ].copy()
        if stim_trials_plane.empty:
            continue
        session_label = ctx.get("session_label")
        stim_trials_plane["plane_idx"] = int(plane_idx)
        stim_trials_plane["session_label"] = session_label
        stim_trials_plane["stim_source"] = str(ctx.get("log_path"))
        plane_detail = detail_auc_df[detail_auc_df["plane_idx"] == int(plane_idx)].copy()
        plane_auc = _compute_roi_trial_auc_table(
            plane_detail,
            {int(plane_idx): s2p_map[int(plane_idx)]},
            stim_trials_plane,
            fps=float(fps_value),
            min_valid_frac=float(cfg.min_valid_frac),
        )
        if not plane_auc.empty:
            plane_auc["session_label"] = session_label
            plane_auc["stim_source"] = str(ctx.get("log_path"))
            roi_trial_tables.append(plane_auc)
        stim_trial_tables.append(stim_trials_plane)
        source_rows.append(
            {
                "plane_idx": int(plane_idx),
                "session_label": session_label,
                "fps": float(fps_value),
                "log_path": ctx.get("log_path"),
                "meta_path": ctx.get("meta_path"),
                "n_trials": len(stim_trials_plane),
            }
        )

    if not stim_trial_tables:
        raise RuntimeError("[56i] No unilateral stimulus windows available for AUC plotting.")
    stim_trials = pd.concat(stim_trial_tables, ignore_index=True)
    df_stim_local = stim_trials.copy()
    fps_values = [float(row["fps"]) for row in source_rows]
    fps = fps_values[0] if fps_values and all(abs(val - fps_values[0]) <= 1e-6 for val in fps_values) else float("nan")
    log_path = ";".join(dict.fromkeys(str(row["log_path"]) for row in source_rows))
    meta_paths = [str(row["meta_path"]) for row in source_rows if row.get("meta_path") is not None]
    meta_path = ";".join(dict.fromkeys(meta_paths)) if meta_paths else None
    roi_trial_auc_df = pd.concat(roi_trial_tables, ignore_index=True) if roi_trial_tables else pd.DataFrame()
    if roi_trial_auc_df.empty:
        raise RuntimeError("[56i] No ROI AUC values could be computed from the motion windows.")

    roi_trial_auc_df = roi_trial_auc_df.merge(
        detail_auc_df[
            [
                "plane_idx",
                "func_label",
                "response_class",
                "response_is_active",
                "bpi_category",
                "suite2p_activity_class",
                "suite2p_is_cell",
                "roi_side",
                "roi_side_valid",
            ]
        ].drop_duplicates(subset=["plane_idx", "func_label"]),
        on=["plane_idx", "func_label"],
        how="left",
    )
    roi_trial_auc_df["laterality"] = [
        _compute_laterality_for_auc(roi_side, stim_side)
        for roi_side, stim_side in roi_trial_auc_df[["roi_side", "stim_side"]].itertuples(index=False)
    ]

    roi_panel_df = (
        roi_trial_auc_df.dropna(subset=["laterality"])
        .groupby(
            [
                "plane_idx",
                "func_label",
                "response_class",
                "response_is_active",
                "bpi_category",
                "suite2p_activity_class",
                "suite2p_is_cell",
                "roi_side",
                "roi_side_valid",
                "stim_mode",
                "laterality",
            ],
            as_index=False,
        )
        .agg(
            auc_dff=("auc_dff", "mean"),
            n_trials=("trial_id", "nunique"),
        )
    )
    roi_panel_df = roi_panel_df[roi_panel_df["n_trials"] >= int(cfg.min_trials_per_panel)].copy()
    roi_panel_df = roi_panel_df.merge(
        detail_auc_df[["plane_idx", "func_label", "identity_display_label", "has_identity_assigned"]].drop_duplicates(subset=["plane_idx", "func_label"]),
        on=["plane_idx", "func_label"],
        how="left",
    )

    panel_keys = pd.DataFrame(
        [
            {"laterality": "ipsi", "stim_mode": "bout"},
            {"laterality": "ipsi", "stim_mode": "continuous"},
            {"laterality": "contra", "stim_mode": "bout"},
            {"laterality": "contra", "stim_mode": "continuous"},
        ]
    )
    # "All neurons" follows the identified-cell rule (Danin, 2026-11-25): one retained ROI per anatomy
    # cell (geometry-first dedup), so ROIs without an anatomy match and second views of a cell are excluded.
    gene_rois_df = geometry_first_gene_rois(detail_side_df)  # also checks the dedup columns exist
    retained_cell_keys = detail_side_df.loc[
        _as_bool_series(detail_side_df["is_retained_one_per_anatomy_cell"]), ["plane_idx", "func_label"]
    ].drop_duplicates()
    all_points_df = roi_panel_df.merge(retained_cell_keys, on=["plane_idx", "func_label"], how="inner")
    all_points_df["group"] = "All neurons"
    all_points_df["population"] = "all_neurons"
    all_points_df["group_type"] = "all"
    all_points_df["point_label_id"] = all_points_df.apply(
        lambda row: f"roi:p{int(row['plane_idx'])}:f{int(row['func_label'])}",
        axis=1,
    )

    all_count_rois = detail_side_df[
        ["plane_idx", "func_label", "response_class", "response_is_active", "roi_side", "roi_side_valid"]
    ].merge(retained_cell_keys, on=["plane_idx", "func_label"], how="inner")
    if accepted_midline_sidecar is not None:
        # The accepted Q7 global panel is a left/right-only analysis.  Midline
        # and unknown rows remain visible in the spatial Q2 grids but cannot
        # inflate its ipsi/contra denominator.
        all_count_rois = all_count_rois.loc[all_count_rois["roi_side_valid"]].copy()
    all_counts_base = (
        all_count_rois
        .drop_duplicates(subset=["plane_idx", "func_label"])
        .assign(_join_key=1)
        .merge(panel_keys.assign(_join_key=1), on="_join_key", how="inner")
        .drop(columns=["_join_key"])
    )
    all_counts_base = all_counts_base.merge(
        roi_panel_df[["plane_idx", "func_label", "laterality", "stim_mode", "auc_dff"]],
        on=["plane_idx", "func_label", "laterality", "stim_mode"],
        how="left",
    )
    all_counts_base["panel_usable"] = np.isfinite(all_counts_base["auc_dff"])
    counts_all = (
        all_counts_base.groupby(["laterality", "stim_mode"], as_index=False)
        .agg(
            n_responsive_used=("panel_usable", lambda s: int(((s.astype(bool)) & (all_counts_base.loc[s.index, "response_is_active"].astype(bool))).sum())),
            n_low_used=("panel_usable", lambda s: int(((s.astype(bool)) & (all_counts_base.loc[s.index, "response_class"].astype(str).eq(cfg.response_low_class))).sum())),
            n_total=("panel_usable", "size"),
        )
    )
    counts_all["n_other"] = counts_all["n_total"] - counts_all["n_responsive_used"] - counts_all["n_low_used"]
    counts_all["group"] = "All neurons"

    # Identified-gene groups: geometry-first route (decision 2026-11-25). Each identified
    # anatomy cell is represented by its one retained ROI (is_retained_one_per_anatomy_cell,
    # chosen by geometry only); a co-labelled cell joins every gene in identity_label.
    gene_panel_df = (
        gene_rois_df.assign(_join_key=1)
        .merge(panel_keys.assign(_join_key=1), on="_join_key", how="inner")
        .drop(columns=["_join_key"])
        .merge(
            roi_panel_df[["plane_idx", "func_label", "laterality", "stim_mode", "auc_dff", "n_trials"]],
            on=["plane_idx", "func_label", "laterality", "stim_mode"],
            how="left",
        )
    )
    gene_panel_df["panel_usable"] = np.isfinite(gene_panel_df["auc_dff"])
    gene_panel_df["bpi_category"] = gene_panel_df["bpi_category"].fillna(cfg.response_unavailable_class).astype(str)

    gene_points_df = gene_panel_df[gene_panel_df["panel_usable"]].copy()
    gene_points_df["group"] = gene_points_df["gene"].astype(str)
    gene_points_df["population"] = "identified_gene"
    gene_points_df["group_type"] = "gene"
    gene_points_df["point_label_id"] = gene_points_df.apply(
        lambda row: f"gene:{row['gene']}:p{int(row['plane_idx'])}:f{int(row['func_label'])}",
        axis=1,
    )

    counts_gene = (
        gene_panel_df.groupby(["gene", "laterality", "stim_mode"], as_index=False)
        .agg(
            n_responsive_used=("panel_usable", lambda s: int(((s.astype(bool)) & (gene_panel_df.loc[s.index, "response_is_active"].astype(bool))).sum())),
            n_low_used=("panel_usable", lambda s: int(((s.astype(bool)) & (gene_panel_df.loc[s.index, "response_class"].astype(str).eq(cfg.response_low_class))).sum())),
            n_total=("panel_usable", "size"),
        )
    )
    counts_gene["n_other"] = counts_gene["n_total"] - counts_gene["n_responsive_used"] - counts_gene["n_low_used"]
    counts_gene = counts_gene.rename(columns={"gene": "group"})

    genes_present = sorted(set(gene_rois_df["gene"].astype(str).tolist()))
    ordered_genes = [gene for gene in gene_order if gene in genes_present]
    ordered_genes.extend([gene for gene in genes_present if gene not in ordered_genes])
    group_order = ["All neurons"] + ordered_genes

    plot_df = pd.concat(
        [
            all_points_df[
                [
                    "group",
                    "population",
                    "group_type",
                    "plane_idx",
                    "func_label",
                    "laterality",
                    "stim_mode",
                    "auc_dff",
                    "n_trials",
                    "response_class",
                    "response_is_active",
                    "bpi_category",
                    "point_label_id",
                ]
            ],
            gene_points_df[
                [
                    "group",
                    "population",
                    "group_type",
                    "plane_idx",
                    "func_label",
                    "laterality",
                    "stim_mode",
                    "auc_dff",
                    "n_trials",
                    "response_class",
                    "response_is_active",
                    "bpi_category",
                    "point_label_id",
                ]
            ],
        ],
        ignore_index=True,
    )
    plot_df["group"] = pd.Categorical(plot_df["group"], categories=group_order, ordered=True)
    plot_df["bpi_category"] = plot_df["bpi_category"].fillna(cfg.response_unavailable_class).astype(str)
    if accepted_midline_sidecar is not None:
        plot_df["accepted_midline_sidecar_sha256"] = str(midline_context["sidecar_sha256"])
    plot_df = plot_df.sort_values(
        ["laterality", "stim_mode", "group", "response_class", "plane_idx", "func_label"]
    ).reset_index(drop=True)

    counts_df = pd.concat(
        [
            counts_all[["group", "laterality", "stim_mode", "n_responsive_used", "n_low_used", "n_other", "n_total"]],
            counts_gene[["group", "laterality", "stim_mode", "n_responsive_used", "n_low_used", "n_other", "n_total"]],
        ],
        ignore_index=True,
    )
    counts_df["group"] = pd.Categorical(counts_df["group"], categories=group_order, ordered=True)
    counts_df = counts_df.sort_values(["laterality", "stim_mode", "group"]).reset_index(drop=True)
    for col in ["n_responsive_used", "n_low_used", "n_other", "n_total"]:
        counts_df[col] = pd.to_numeric(counts_df[col], errors="coerce").fillna(0).astype(int)
    counts_df["frac_responsive_used"] = np.where(counts_df["n_total"] > 0, counts_df["n_responsive_used"] / counts_df["n_total"], 0.0)
    counts_df["frac_low_used"] = np.where(counts_df["n_total"] > 0, counts_df["n_low_used"] / counts_df["n_total"], 0.0)
    counts_df["frac_other"] = np.where(counts_df["n_total"] > 0, counts_df["n_other"] / counts_df["n_total"], 0.0)
    if accepted_midline_sidecar is not None:
        counts_df["accepted_midline_sidecar_sha256"] = str(midline_context["sidecar_sha256"])

    if write_csv:
        out_reg_p.mkdir(parents=True, exist_ok=True)
        roi_panel_df.to_csv(roi_panel_csv_p, index=False)
        plot_df.to_csv(points_csv_p, index=False)
        counts_df.to_csv(counts_csv_p, index=False)

    messages = [
        (
            f"[56i] motion-window AUC computed from {len(stim_trials)} unilateral trials "
            f"({len(stim_trials[stim_trials['stim_mode'] == 'bout'])} bout, "
            f"{len(stim_trials[stim_trials['stim_mode'] == 'continuous'])} continuous); "
            f"fps={fps:.3f} Hz"
        ),
        f"[56i] experiment log -> {log_path}",
    ]
    if meta_path is not None:
        messages.append(f"[56i] metadata -> {meta_path}")
    messages.extend(
        [
            f"[56i] midline -> {bundle_path} (space={coord_space}, centroid columns={x_col},{y_col})",
            f"[56i] ROI panel table -> {roi_panel_csv_p}",
            f"[56i] plot points -> {points_csv_p}",
            f"[56i] plot counts -> {counts_csv_p}",
            (
                f"[56i] plotted points: all neurons={len(all_points_df)}; "
                f"gene points (geometry-first, one ROI per identified cell)={len(gene_points_df)}"
            ),
        ]
    )

    return {
        "fps": float(fps),
        "df_stim": df_stim_local,
        "roi_panel_df": roi_panel_df,
        "points_df": plot_df,
        "counts_df": counts_df,
        "ordered_genes": ordered_genes,
        "messages": messages,
        "points_csv": points_csv_p,
        "counts_csv": counts_csv_p,
        "roi_panel_csv": roi_panel_csv_p,
    }


def export_suite2p_trace_metadata(
    *,
    fish_id: str,
    out_dir: str | Path,
    suite2p_by_ref_idx: dict[int, dict[str, Any]] | None,
    out_reg: str | Path,
    config: TraceExportConfig | None = None,
) -> dict[str, Any]:
    """Save Suite2p dF/F traces of responsive identified cells ([51]).

    Since 2026-11-25 the ROI per identified cell is geometry-first: the ROI master's
    retained ROI per identity-assigned anatomy cell (``load_geometry_first_gene_pairs``
    on ``out_reg``), kept when ``response_is_active`` (the response-positive scope of
    the former ``conf_to_func_pairs.csv`` input).
    """
    cfg = config or TraceExportConfig()
    out_dir_path = Path(out_dir)
    meta_path = out_dir_path / cfg.meta_csv_name
    match_policy = str(cfg.match_policy_version)
    empty_meta = pd.DataFrame()

    if (not bool(cfg.recompute)) and meta_path.exists():
        try:
            meta_df_cached = pd.read_csv(meta_path)
            if "fish_id" in meta_df_cached.columns:
                meta_df_cached = meta_df_cached[meta_df_cached["fish_id"].astype(str) == str(fish_id)].copy()
            meta_versions = set(meta_df_cached.get("match_policy_version", pd.Series(dtype=str)).dropna().astype(str).unique().tolist())
            trace_paths = []
            if "trace_path" in meta_df_cached.columns:
                trace_paths = [str(p) for p in meta_df_cached["trace_path"].dropna().astype(str).unique()]
            if ("fish_id" in meta_df_cached.columns) and meta_df_cached.empty:
                cache_message = "[Suite2p] cache metadata does not contain current fish_id rows; recomputing export."
            elif ("match_policy_version" not in meta_df_cached.columns) or (match_policy not in meta_versions):
                cache_message = f"[Suite2p] trace cache uses stale matching policy; recomputing export for {match_policy}."
            else:
                missing_trace_paths = [p for p in trace_paths if not Path(p).exists()]
                if missing_trace_paths:
                    cache_message = (
                        f"[Suite2p] cache metadata found but {len(missing_trace_paths)} trace files are missing; "
                        "recomputing export."
                    )
                else:
                    return {
                        "status": "cached",
                        "message": f"[Suite2p] Reusing cached trace export: {meta_path} (rows={len(meta_df_cached)})",
                        "meta_csv": meta_path,
                        "meta_df": meta_df_cached,
                    }
        except Exception as exc:
            cache_message = f"[Suite2p] Failed to read cached trace metadata ({exc}); recomputing export."
    else:
        cache_message = None

    if not suite2p_by_ref_idx:
        return {
            "status": "missing_suite2p",
            "message": "Suite2p data not loaded; run the Suite2p cell first.",
            "meta_csv": meta_path,
            "meta_df": empty_meta,
        }
    pairs = load_geometry_first_gene_pairs(out_reg, fish_id=str(fish_id), tag="[51]")
    n_identified = len(pairs)
    pairs = pairs[pairs["response_is_active"]].copy()
    if pairs.empty:
        return {
            "status": "empty_mapping",
            "message": "[51] No responsive geometry-first identified-cell ROIs.",
            "meta_csv": meta_path,
            "meta_df": empty_meta,
        }

    out_dir_path.mkdir(parents=True, exist_ok=True)
    meta_rows = []
    plane_messages = []
    for p_idx, plane in suite2p_by_ref_idx.items():
        p_idx = int(p_idx)
        sub = pairs[pairs["plane"] == p_idx].copy()
        if sub.empty:
            continue
        dff = plane.get("dff", None)
        if dff is None:
            plane_messages.append(f"[Suite2p] plane {p_idx}: missing dff; skip")
            continue
        roi_idx = sub["func_label"].to_numpy() - 1
        valid = (roi_idx >= 0) & (roi_idx < dff.shape[0])
        if not valid.any():
            continue
        sub = sub.loc[valid].reset_index(drop=True)
        roi_idx = roi_idx[valid]
        traces = dff[roi_idx]
        out_path = out_dir_path / cfg.trace_npy_pattern.format(plane_idx=p_idx)
        np.save(out_path, traces)
        sub["roi_idx"] = roi_idx
        sub["trace_row"] = np.arange(traces.shape[0])
        sub["trace_path"] = str(out_path)
        meta_rows.append(sub)
        plane_messages.append(f"[Suite2p] plane {p_idx}: saved dF/F traces n={traces.shape[0]} -> {out_path}")

    if not meta_rows:
        return {
            "status": "no_traces",
            "message": "No matched traces to save.",
            "meta_csv": meta_path,
            "meta_df": empty_meta,
            "log_lines": ([cache_message] if cache_message else []) + plane_messages,
        }

    meta_df = pd.concat(meta_rows, ignore_index=True)
    meta_df["match_policy_version"] = match_policy
    meta_df.to_csv(meta_path, index=False)
    summary = (
        f"[51] geometry-first identified-cell ROIs: {n_identified} (gene, cell) pairs, "
        f"{len(pairs)} responsive exported"
    )
    saved = f"[Suite2p] saved metadata: {meta_path} (rows={len(meta_df)})"
    log_lines = ([cache_message] if cache_message else []) + [summary] + plane_messages + [saved]
    return {
        "status": "exported",
        "message": saved,
        "meta_csv": meta_path,
        "meta_df": meta_df,
        "log_lines": log_lines,
    }


__all__ = [
    "MotionAucPlotConfig",
    "TraceExportConfig",
    "annotate_midline_side",
    "build_single_fish_motion_auc_plot_tables",
    "extract_window_with_padding",
    "GEOMETRY_FIRST_PAIRS_POLICY",
    "build_geometry_first_gene_pairs",
    "export_suite2p_trace_metadata",
    "filter_high_confidence_pairs",
    "geometry_first_gene_rois",
    "load_geometry_first_gene_pairs",
    "load_midline_context",
    "prepare_pairs_for_unique_cells",
    "resolve_conf_func_csv_analysis",
    "run_single_fish_cell_51_stage",
]
