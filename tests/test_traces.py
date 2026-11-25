from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd

from codeants_2pf_hcr.traces import (
    MotionAucPlotConfig,
    annotate_midline_side,
    build_single_fish_motion_auc_plot_tables,
    extract_window_with_padding,
    filter_high_confidence_pairs,
    load_midline_context,
)


def _write_metadata_tree(root: Path) -> tuple[Path, Path]:
    meta_dir = root / "01_raw" / "2p" / "metadata"
    meta_dir.mkdir(parents=True, exist_ok=True)
    metadata_csv = meta_dir / "fishA_metadata.csv"
    metadata_csv.write_text("parameter,value\nframerate,1.0\n")
    log_csv = meta_dir / "fishA_experiment_log.csv"
    log_df = pd.DataFrame(
        {
            "event": [
                "B1_start",
                "B1_stim1_LLB",
                "B1_poststim1_pause",
                "B1_stim2_RLC",
                "B1_poststim2_pause",
                "B1_end",
            ],
            "time": [0.0, 0.0, 2.0, 2.0, 4.0, 4.0],
        }
    )
    log_df.to_csv(log_csv, index=False)
    return metadata_csv, log_csv


def test_load_and_annotate_midline_context_preserves_public_columns() -> None:
    with TemporaryDirectory() as tmpdir:
        midline_json = Path(tmpdir) / "midline.json"
        midline_json.write_text(
            json.dumps(
                {
                    "fish_id": "fishA",
                    "midline_space": "func",
                    "side_labels": {"positive": "left", "negative": "right"},
                    "manual": {"uncertain_band_px": 0.25},
                    "per_plane": {"0": {"x0": 0.0, "y0": 0.0, "theta_deg": 0.0}},
                }
            )
        )
        ctx = load_midline_context(midline_json, fish_id="fishA")
        df = pd.DataFrame(
            {
                "plane_idx": [0, 0, 0, 1],
                "centroid_x_func": [0.0, 0.0, 0.0, 0.0],
                "centroid_y_func": [1.0, -1.0, 0.1, 1.0],
            },
            index=[10, 11, 12, 13],
        )

        out = annotate_midline_side(df, ctx)

        assert ctx["bundle_path"] == midline_json
        assert ctx["midline_space"] == "func"
        assert out["midline_signed_dist_px"].tolist()[:3] == [1.0, -1.0, 0.1]
        assert out["midline_side"].tolist() == ["left", "right", "midline", "unknown"]
        assert out["midline_uncertain"].tolist() == [False, False, True, False]
        assert out["midline_space"].tolist() == ["func", "func", "func", "func"]


def test_annotate_midline_side_prefers_anatomy_centroids_for_anat_midline() -> None:
    with TemporaryDirectory() as tmpdir:
        midline_json = Path(tmpdir) / "midline.json"
        midline_json.write_text(
            json.dumps(
                {
                    "fish_id": "fishA",
                    "midline_space": "anat",
                    "side_labels": {"positive": "left", "negative": "right"},
                    "manual": {"uncertain_band_px": 0.0},
                    "per_plane": {"0": {"x0": 0.0, "y0": 0.0, "theta_deg": 0.0}},
                }
            )
        )
        ctx = load_midline_context(midline_json, fish_id="fishA")
        df = pd.DataFrame(
            {
                "plane_idx": [0, 0],
                "centroid_x_func": [0.0, 0.0],
                "centroid_y_func": [-10.0, -20.0],
                "centroid_x_anat": [0.0, 0.0],
                "centroid_y_anat": [5.0, -5.0],
            }
        )

        out = annotate_midline_side(df, ctx)

        assert out["midline_signed_dist_px"].tolist() == [5.0, -5.0]
        assert out["midline_side"].tolist() == ["left", "right"]
        assert out["midline_space"].tolist() == ["anat", "anat"]


def test_filter_high_confidence_pairs_uses_existing_low_confidence_columns() -> None:
    pairs = pd.DataFrame(
        {
            "gene": ["a", "b", "c", "d"],
            "_is_low_conf_match_any_globalR50": [False, True, False, False],
            "is_low_confidence_segmentation": ["false", "false", "yes", "0"],
        },
        index=[10, 11, 12, 13],
    )

    out, stats = filter_high_confidence_pairs(pairs, return_stats=True)

    assert out.index.tolist() == [10, 13]
    assert out["gene"].tolist() == ["a", "d"]
    assert stats["n_before"] == 4
    assert stats["n_low_any"] == 2
    assert stats["n_after"] == 2


def test_extract_window_with_padding_returns_requested_length_and_counts_valid() -> None:
    trace = np.asarray([1.0, np.nan, 3.0], dtype=np.float32)

    seg, n_valid, win_len = extract_window_with_padding(trace, -1, 4, min_valid_frac=0.4)

    assert win_len == 5
    assert n_valid == 2
    assert seg is not None
    np.testing.assert_allclose(seg, np.asarray([np.nan, 1.0, np.nan, 3.0, np.nan], dtype=np.float32), equal_nan=True)


def test_extract_window_with_padding_strict_rejects_out_of_bounds() -> None:
    seg, n_valid, win_len = extract_window_with_padding(np.asarray([1.0, 2.0]), -1, 1, mode="strict")

    assert seg is None
    assert n_valid == 0
    assert win_len == 2


def test_build_single_fish_motion_auc_plot_tables_writes_expected_tables() -> None:
    with TemporaryDirectory() as tmpdir:
        fish_dir = Path(tmpdir) / "fishA"
        out_reg = fish_dir / "03_analysis" / "functional" / "registration"
        plane_dir = fish_dir / "03_analysis" / "functional" / "suite2P" / "plane0"
        out_reg.mkdir(parents=True, exist_ok=True)
        plane_dir.mkdir(parents=True, exist_ok=True)
        _write_metadata_tree(fish_dir)

        np.save(
            plane_dir / "F.npy",
            np.asarray(
                [
                    [1.0, 2.0, 3.0, 4.0],
                    [4.0, 3.0, 2.0, 1.0],
                ],
                dtype=np.float32,
            ),
        )

        detail_df = pd.DataFrame(
            {
                "fish_id": ["fishA", "fishA"],
                "plane_idx": [0, 0],
                "func_label": [1, 2],
                "func_source": [str(plane_dir), str(plane_dir)],
                "centroid_x_func": [0.0, 0.0],
                "centroid_y_func": [1.0, -1.0],
                "response_class": ["responsive", "low activity"],
                "response_is_active": [True, False],
                "bpi_category": ["bout-responsive", "low activity"],
                "suite2p_is_cell": [True, True],
                "identity_display_label": ["cell-1", "cell-2"],
                "has_identity_assigned": [True, True],
                "identity_label": ["sst1.1", "sst1.1"],
                # ROI 2 is a second view of an anatomy cell whose retained ROI is elsewhere.
                "is_retained_one_per_anatomy_cell": [True, False],
            }
        )
        detail_csv = out_reg / "functional_roi_activity_identity.csv"
        detail_df.to_csv(detail_csv, index=False)

        midline_json = out_reg / "midline_params_func_ref.json"
        midline_json.write_text(
            json.dumps(
                {
                    "fish_id": "fishA",
                    "base": {"source_label": "func"},
                    "side_labels": {"positive": "left", "negative": "right"},
                    "manual": {"uncertain_band_px": 0.0},
                    "per_plane": {"0": {"x0": 0.0, "y0": 0.0, "theta_deg": 0.0}},
                }
            )
        )

        out = build_single_fish_motion_auc_plot_tables(
            fish_dir=fish_dir,
            fish_id="fishA",
            out_reg=out_reg,
            config=MotionAucPlotConfig(onset_delay_sec=0.0),
        )

        points_df = out["points_df"]
        counts_df = out["counts_df"]
        roi_panel_df = out["roi_panel_df"]
        assert (out_reg / "motion_auc_plot_points.csv").exists()
        assert (out_reg / "motion_auc_plot_counts.csv").exists()
        assert (out_reg / "motion_auc_roi_panels.csv").exists()
        assert set(points_df["group"].astype(str)) == {"All neurons", "sst1.1"}
        assert len(points_df[points_df["group"].astype(str) == "sst1.1"]) == 2
        assert len(roi_panel_df) == 4
        assert set(points_df.loc[points_df["group"].astype(str) == "All neurons", "func_label"]) == {1}

        all_ipsi_bout = counts_df[
            (counts_df["group"].astype(str) == "All neurons")
            & (counts_df["laterality"].astype(str) == "ipsi")
            & (counts_df["stim_mode"].astype(str) == "bout")
        ].iloc[0]
        # ROI 2 is not its anatomy cell's retained ROI, so "All neurons" counts one cell (decision 2026-11-25).
        assert int(all_ipsi_bout["n_total"]) == 1
        assert int(all_ipsi_bout["n_responsive_used"]) == 1
        assert int(all_ipsi_bout["n_low_used"]) == 0
        assert int(all_ipsi_bout["n_other"]) == 0

        gene_ipsi_bout = counts_df[
            (counts_df["group"].astype(str) == "sst1.1")
            & (counts_df["laterality"].astype(str) == "ipsi")
            & (counts_df["stim_mode"].astype(str) == "bout")
        ].iloc[0]
        assert int(gene_ipsi_bout["n_total"]) == 1
        assert int(gene_ipsi_bout["n_responsive_used"]) == 1
        assert int(gene_ipsi_bout["n_low_used"]) == 0
        assert int(gene_ipsi_bout["n_other"]) == 0
        assert out["ordered_genes"] == ["sst1.1"]


def test_build_single_fish_motion_auc_plot_tables_fails_fast_on_missing_midline() -> None:
    with TemporaryDirectory() as tmpdir:
        fish_dir = Path(tmpdir) / "fishA"
        out_reg = fish_dir / "03_analysis" / "functional" / "registration"
        plane_dir = fish_dir / "03_analysis" / "functional" / "suite2P" / "plane0"
        out_reg.mkdir(parents=True, exist_ok=True)
        plane_dir.mkdir(parents=True, exist_ok=True)
        _write_metadata_tree(fish_dir)
        np.save(plane_dir / "F.npy", np.asarray([[1.0, 2.0], [2.0, 1.0]], dtype=np.float32))
        pd.DataFrame(
            {
                "fish_id": ["fishA"],
                "plane_idx": [0],
                "func_label": [1],
                "func_source": [str(plane_dir)],
                "centroid_x_func": [0.0],
                "centroid_y_func": [1.0],
                "response_class": ["responsive"],
                "response_is_active": [True],
                "bpi_category": ["bout-responsive"],
                "suite2p_is_cell": [True],
            }
        ).to_csv(out_reg / "functional_roi_activity_identity.csv", index=False)
        pd.DataFrame(
            {
                "fish_id": ["fishA"],
                "functional_status": ["matched"],
                "selected_plane": [0],
                "selected_func_label": [1],
                "gene": ["sst1.1"],
                "anat_label": [10],
                "conf_label": [20],
            }
        ).to_csv(out_reg / "hcr_activity_status.csv", index=False)

        try:
            build_single_fish_motion_auc_plot_tables(
                fish_dir=fish_dir,
                fish_id="fishA",
                out_reg=out_reg,
                config=MotionAucPlotConfig(onset_delay_sec=0.0),
            )
        except RuntimeError as exc:
            assert "Missing midline JSON" in str(exc)
        else:
            raise AssertionError("expected missing-midline failure")


def test_geometry_first_gene_rois_keeps_retained_identified_rois_once_per_gene() -> None:
    from codeants_2pf_hcr.traces import geometry_first_gene_rois

    detail = pd.DataFrame(
        {
            "plane_idx": [0, 0, 5, 0],
            "func_label": [1, 2, 3, 4],
            "identity_label": ["sst1.1/cort", "pth2", "pth2", ""],
            "has_identity_assigned": [True, True, True, False],
            "is_retained_one_per_anatomy_cell": [True, False, True, True],
            "response_class": ["responsive", "responsive", "low activity", "responsive"],
            "response_is_active": [True, True, False, True],
            "bpi_category": ["bout-responsive"] * 4,
        }
    )
    out = geometry_first_gene_rois(detail)
    # ROI 2 is not the retained ROI of its cell; ROI 4 has no identity; the co-labelled ROI joins both genes.
    assert sorted(zip(out["gene"], out["func_label"])) == [("cort", 1), ("pth2", 3), ("sst1.1", 1)]


def test_geometry_first_gene_rois_requires_dedup_columns() -> None:
    from codeants_2pf_hcr.traces import geometry_first_gene_rois

    detail = pd.DataFrame({"plane_idx": [0], "func_label": [1], "identity_label": ["pth2"], "has_identity_assigned": [True]})
    try:
        geometry_first_gene_rois(detail)
    except RuntimeError as exc:
        assert "rerun assign-hcr-identity" in str(exc)
    else:
        raise AssertionError("expected missing dedup columns to fail")


def _write_geometry_first_fixture(out_reg: Path) -> None:
    """One fish where the HCR-centric selection and the geometry-first ROI master disagree.

    pth2 cell 101: retained ROI 1 (responsive) and a responsive second view, ROI 2 (not retained).
    sst1.1 cell 102: retained ROI 3 is low activity; ROI 4 (no identity) is a responsive neighbour.
    sst1.1/cort cell 104: retained ROI 5 (responsive), co-labelled.
    The decoy HCR-centric exports pick the responsive alternatives ROI 2 and ROI 4 instead.
    """
    out_reg.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "fish_id": ["fishA"] * 5,
            "plane_idx": [0] * 5,
            "func_label": [1, 2, 3, 4, 5],
            "roi_idx": [0, 1, 2, 3, 4],
            "anat_label": [101, 101, 102, np.nan, 104],
            "identity_label": ["pth2", "pth2", "sst1.1", np.nan, "sst1.1/cort"],
            "has_identity_assigned": [True, True, True, False, True],
            "is_retained_one_per_anatomy_cell": [True, False, True, False, True],
            "response_is_active": [True, True, False, True, True],
            "response_class": ["bout-responsive", "bout-responsive", "low activity", "both-responsive", "both-responsive"],
            "response_summary_class": ["Responsive neurons", "Responsive neurons", "Low activity", "Responsive neurons", "Responsive neurons"],
            "bpi_category": ["bout-responsive", "bout-responsive", "low activity", "both-responsive", "both-responsive"],
            "selected_dist_um": [1.0, 2.0, 1.5, np.nan, 0.5],
            "selected_overlap_px": [30, 10, 20, 0, 40],
        }
    ).to_csv(out_reg / "functional_roi_activity_identity.csv", index=False)
    pd.DataFrame(
        {
            "fish_id": ["fishA"] * 4,
            "gene": ["pth2", "sst1.1", "sst1.1", "cort"],
            "conf_mask": ["pth2.tif", "sst.tif", "sst.tif", "cort.tif"],
            "anat_label": [101, 102, 104, 104],
            "conf_label": [11, 12, 13, 14],
            "conf_labels": ["[11]", "[12]", "[13]", "[14]"],
            "dist_conf_anat_um": [0.1, 0.2, 0.3, 0.4],
            "functional_status": ["in-plane responsive ROI"] * 4,
            "selected_plane": [0, 0, 0, 0],
            "selected_func_label": [2, 4, 5, 5],
        }
    ).to_csv(out_reg / "hcr_activity_status.csv", index=False)
    pd.DataFrame(
        {
            "fish_id": ["fishA"] * 2,
            "gene": ["pth2", "sst1.1"],
            "conf_mask": ["pth2.tif", "sst.tif"],
            "conf_label": [11, 12],
            "anat_label": [101, 102],
            "plane": [0, 0],
            "func_label": [2, 4],
            "response_is_active": [True, True],
            "match_policy_version": ["hcr_anat_first_local_geometry_response_v4_suite2p_gate"] * 2,
        }
    ).to_csv(out_reg / "conf_to_func_pairs.csv", index=False)


def test_build_geometry_first_gene_pairs_uses_retained_rois_and_hcr_label_fields(tmp_path: Path) -> None:
    from codeants_2pf_hcr.traces import load_geometry_first_gene_pairs

    _write_geometry_first_fixture(tmp_path)
    pairs = load_geometry_first_gene_pairs(tmp_path, fish_id="fishA")

    got = sorted(zip(pairs["gene"], pairs["plane"], pairs["func_label"], pairs["conf_label"]))
    # Every response state is kept; the second view (ROI 2) and the unidentified neighbour (ROI 4) never are.
    assert got == [("cort", 0, 5, 14), ("pth2", 0, 1, 11), ("sst1.1", 0, 3, 12), ("sst1.1", 0, 5, 13)]
    assert pairs.set_index("func_label").loc[1, "dist_func_anat_um"] == 1.0
    assert set(pairs["match_policy_version"]) == {"geometry_first_one_roi_per_anatomy_cell_20261125"}
    # [56] feeds the responsive rows through the shared integrity check unchanged.
    from codeants_2pf_hcr.traces import prepare_pairs_for_unique_cells

    responsive = pairs[pairs["response_is_active"]]
    checked = prepare_pairs_for_unique_cells(responsive, strict=True)
    assert sorted(zip(checked["gene"], checked["func_label"])) == [("cort", 5), ("pth2", 1), ("sst1.1", 5)]


def test_build_geometry_first_gene_pairs_requires_hcr_status_row_per_identified_cell() -> None:
    from codeants_2pf_hcr.traces import build_geometry_first_gene_pairs

    detail = pd.DataFrame(
        {
            "plane_idx": [0], "func_label": [1], "anat_label": [7], "identity_label": ["pth2"],
            "has_identity_assigned": [True], "is_retained_one_per_anatomy_cell": [True],
            "response_class": ["bout-responsive"], "response_is_active": [True], "bpi_category": ["bout-responsive"],
        }
    )
    status = pd.DataFrame(
        {"gene": ["sst1.1"], "anat_label": [7], "conf_mask": ["m"], "conf_label": [1], "conf_labels": ["[1]"], "dist_conf_anat_um": [0.1]}
    )
    try:
        build_geometry_first_gene_pairs(detail, status, tag="[t]")
    except RuntimeError as exc:
        assert "no hcr_activity_status.csv row" in str(exc)
    else:
        raise AssertionError("expected an identified cell without HCR status to fail")


def test_export_suite2p_trace_metadata_exports_responsive_geometry_first_rois(tmp_path: Path) -> None:
    from codeants_2pf_hcr.traces import export_suite2p_trace_metadata

    out_reg = tmp_path / "registration"
    _write_geometry_first_fixture(out_reg)
    dff = np.arange(5 * 3, dtype=np.float32).reshape(5, 3)

    result = export_suite2p_trace_metadata(
        fish_id="fishA", out_dir=tmp_path / "traces", suite2p_by_ref_idx={0: {"dff": dff}}, out_reg=out_reg
    )

    meta = result["meta_df"]
    assert result["status"] == "exported"
    # Responsive retained ROIs only: not the low-activity sst1.1 cell's ROI 3, not the HCR-centric picks ROI 2 / ROI 4.
    assert sorted(zip(meta["gene"], meta["func_label"])) == [("cort", 5), ("pth2", 1), ("sst1.1", 5)]
    saved = np.load(meta["trace_path"].iloc[0])
    np.testing.assert_array_equal(saved[meta["trace_row"].to_numpy()], dff[meta["func_label"].to_numpy() - 1])


def test_cohort_identified_cell_trace_pairs_are_geometry_first(tmp_path: Path) -> None:
    from codeants_2pf_hcr.cohort import _identified_cell_trace_pairs

    _write_geometry_first_fixture(tmp_path)
    responsive, low_activity = _identified_cell_trace_pairs(tmp_path, "fishA")

    assert sorted(zip(responsive["gene"], responsive["func_label"])) == [("cort", 5), ("pth2", 1), ("sst1.1", 5)]
    # The low-activity sst1.1 cell is traced through its retained ROI 3 (HCR-centric chose responsive ROI 4).
    assert low_activity[["gene", "plane", "func_label"]].values.tolist() == [["sst1.1", 0, 3]]
    assert low_activity["is_low_activity"].all()
