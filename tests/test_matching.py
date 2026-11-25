from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pytest
from skimage.transform import SimilarityTransform
import tifffile

from codeants_2pf_hcr.matching import (
    FunctionalAnatomyDebugConfig,
    annotate_geometry_first_roi_dedup,
    annotate_one_roi_per_anatomy_cell,
    annotate_session_anat_label_duplicates,
    build_hcr_anatomy_match_tables,
    build_hcr_mask_fate_df,
    build_functional_anatomy_debug_stage,
    build_functional_roi_master_df,
    infer_anatomy_label_volume_z_order,
    infer_anatomy_label_z_mode,
    resample_image,
    resolve_plane_transform,
    resolve_anatomy_label_z,
    summarize_functional_anatomy_geometry_metrics,
    validate_anatomy_label_z_provenance,
    transform_points_between_spaces,
)


def test_resolve_selected_ants_transform_restores_ncc_preplacement() -> None:
    resolved = resolve_plane_transform(
        {
            "tform_src": "ants_rigid_affine",
            "ants_transform": {"type": "ants_transformlist", "transformlist": ["plane0.mat"]},
            "ref_scaled_shape": (512, 512),
            "ncc_xy": {"x0": 80, "y0": 82, "score": 0.9},
        }
    )
    assert resolved["ncc_preplacement"] == {
        "x0": 80,
        "y0": 82,
        "score": 0.9,
        "source_shape": (512, 512),
    }


def test_build_hcr_anatomy_match_tables_classifies_final_and_review_pairs() -> None:
    conf = np.zeros((1, 4, 4), dtype=np.uint16)
    anat = np.zeros_like(conf)
    conf[0, 0, 0] = 1
    conf[0, 0, 1] = 1
    anat[0, 0, 0] = 10
    anat[0, 0, 1] = 10
    conf[0, 2, 1] = 2
    conf[0, 2, 2] = 2
    conf[0, 3, 1] = 2
    anat[0, 2, 1] = 20

    matches, final_pairs, review, qc = build_hcr_anatomy_match_tables(
        conf,
        anat,
        vox_anat_um={"dz": 1.0, "dy": 1.0, "dx": 1.0},
        iou_min=0.8,
        anatomy_label_z_order="direct",
    )

    assert {
        "conf_label", "twoP_label", "distance_um", "overlap_voxels",
        "within_geometry_gate", "within_gate", "conf_vol", "twoP_vol", "iou",
        "overlap_frac_conf", "overlap_frac_twoP", "centroid_xy_distance_um",
        "median_anatomy_xy_radius_um", "passes_anatomy_radius_gate",
        "passes_label_quality_gate", "analysis_eligible", "analysis_exclusion_reason",
        "is_centroid_xy_offset_over_median_anatomy_radius", "pair_type", "quality",
    }.issubset(matches.columns)
    assert matches["is_centroid_xy_offset_over_median_anatomy_radius"].dtype == bool
    assert final_pairs[["conf_label", "twoP_label", "pair_type", "quality"]].to_dict("records") == [
        {"conf_label": 1, "twoP_label": 10, "pair_type": "1-1", "quality": "good"}
    ]
    assert review[["conf_label", "twoP_label", "pair_type", "quality"]].to_dict("records") == [
        {"conf_label": 2, "twoP_label": 20, "pair_type": "1-1", "quality": "iffy"}
    ]
    assert int(qc["pairs_final"]) == 1
    assert int(qc["pairs_after_filter_iou_quality_good"]) == 1


def _two_depth_hcr_and_reversed_anatomy_labels() -> tuple[np.ndarray, np.ndarray]:
    """HCR cell 1 at physical z=0; anatomy labels stored z-reversed (page 1 = physical z=0)."""
    conf = np.zeros((2, 4, 4), dtype=np.uint16)
    conf[0, 1:3, 1:3] = 1
    anat_pages = np.zeros_like(conf)
    anat_pages[1, 1:3, 1:3] = 10  # physical z=0: same cell as HCR label 1
    anat_pages[0, 1:3, 1:3] = 20  # physical z=1: the cell directly below
    return conf, anat_pages


def test_hcr_anatomy_match_flips_reversed_anatomy_labels_before_overlap() -> None:
    conf, anat_pages = _two_depth_hcr_and_reversed_anatomy_labels()
    vox = {"dz": 2.0, "dy": 1.0, "dx": 1.0}

    _, reversed_final, _, _ = build_hcr_anatomy_match_tables(
        conf, anat_pages, vox_anat_um=vox, iou_min=0.0, anatomy_label_z_order="reverse")
    _, direct_final, _, _ = build_hcr_anatomy_match_tables(
        conf, anat_pages, vox_anat_um=vox, iou_min=0.0, anatomy_label_z_order="direct")

    assert reversed_final[["conf_label", "twoP_label"]].to_dict("records") == [{"conf_label": 1, "twoP_label": 10}]
    assert direct_final[["conf_label", "twoP_label"]].to_dict("records") == [{"conf_label": 1, "twoP_label": 20}]


def test_hcr_anatomy_match_requires_a_known_label_z_order() -> None:
    conf, anat_pages = _two_depth_hcr_and_reversed_anatomy_labels()
    with pytest.raises(TypeError):
        build_hcr_anatomy_match_tables(conf, anat_pages, vox_anat_um={"dz": 2.0, "dy": 1.0, "dx": 1.0})
    with pytest.raises(ValueError, match="anatomy_label_z_order"):
        build_hcr_anatomy_match_tables(
            conf, anat_pages, vox_anat_um={"dz": 2.0, "dy": 1.0, "dx": 1.0}, anatomy_label_z_order="auto")


def test_infer_anatomy_label_volume_z_order_uses_every_page() -> None:
    # Each intensity page has one bright square at a page-specific position;
    # labels were segmented on the z-reversed stack.
    anatomy = np.zeros((4, 32, 32), dtype=np.float32)
    for z in range(4):
        anatomy[z, 4 + 5 * z:12 + 5 * z, 4 + 5 * z:12 + 5 * z] = 1.0
    labels = np.zeros((4, 32, 32), dtype=np.uint16)
    for z in range(4):
        labels[3 - z][anatomy[z] > 0] = z + 1

    assert infer_anatomy_label_volume_z_order(anatomy, labels) == "reverse"
    assert infer_anatomy_label_volume_z_order(anatomy, labels[::-1]) == "direct"
    assert infer_anatomy_label_volume_z_order(anatomy[:1], labels[:1]) == "direct"


def test_hcr_anatomy_radius_gate_retains_rejected_candidate_in_review() -> None:
    anatomy = np.zeros((1, 4, 6), dtype=np.uint16)
    conf = np.zeros_like(anatomy)
    anatomy[0, 1, 1] = 10
    conf[0, 1, 1] = 3
    conf[0, 1, 3] = 3
    matches, final, review, _ = build_hcr_anatomy_match_tables(
        conf, anatomy, vox_anat_um={"dz": 2.0, "dy": 1.0, "dx": 1.0},
        iou_min=0.0, anatomy_label_z_order="direct",
    )
    assert len(matches) == 1
    assert bool(matches.iloc[0]["within_geometry_gate"])
    assert not bool(matches.iloc[0]["passes_anatomy_radius_gate"])
    assert "anatomy_radius_plausibility" in matches.iloc[0]["analysis_exclusion_reason"]
    assert final.empty
    assert len(review) == 1


def test_hcr_low_confidence_segmentation_cannot_enter_final_pairs() -> None:
    anatomy = np.zeros((1, 4, 4), dtype=np.uint16)
    conf = np.zeros_like(anatomy)
    anatomy[0, 1, 1] = 10
    conf[0, 1, 1] = 3
    quality = pd.DataFrame([{
        "conf_label": 3, "is_small_speck": False,
        "is_low_confidence_segmentation": True, "analysis_eligible": False,
        "analysis_exclusion_reason": "low_confidence_segmentation",
    }])
    matches, final, review, _ = build_hcr_anatomy_match_tables(
        conf, anatomy, vox_anat_um={"dz": 2.0, "dy": 1.0, "dx": 1.0},
        label_quality_df=quality, anatomy_label_z_order="direct",
    )
    assert bool(matches.iloc[0]["within_geometry_gate"])
    assert bool(matches.iloc[0]["passes_anatomy_radius_gate"])
    assert not bool(matches.iloc[0]["passes_label_quality_gate"])
    assert final.empty
    assert len(review) == 1


def test_build_functional_anatomy_debug_stage_returns_debug_df_bindings() -> None:
    with TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        anat_labels_path = tmp_path / "anat_labels.tif"
        tifffile.imwrite(anat_labels_path, np.asarray([[[0, 1], [0, 1]]], dtype=np.uint16))

        plane_refs = [{"best_z": 0, "label": "plane0"}]

        def _load_func_labels_for_plane(_plane_idx: int):
            return np.asarray([[0, 1], [0, 1]], dtype=np.uint16), "func.tif", None

        result = build_functional_anatomy_debug_stage(
            plane_refs=plane_refs,
            anat_labels_path=anat_labels_path,
            vox_anat={"X": 1.0, "Y": 1.0},
            load_func_labels_for_plane_func=_load_func_labels_for_plane,
            config=FunctionalAnatomyDebugConfig(debug_enabled=True),
        )

        assert result["status"] == "ok"
        assert "df_f2a_debug" in result["bindings"]
        assert isinstance(result["debug_df"], pd.DataFrame)
        assert not result["debug_df"].empty


def test_resample_image_uses_plane_transform_for_intensity_exports() -> None:
    image = np.zeros((3, 3), dtype=np.float32)
    image[1, 1] = 5.0

    out = resample_image(image, SimilarityTransform(translation=(2, 1)), output_shape=(6, 6), order=1)

    assert out.shape == (6, 6)
    assert np.isclose(float(out[2, 3]), 5.0)


def test_functional_roi_master_persists_transformed_centroid_in_anatomy_space() -> None:
    anatomy_labels = np.zeros((1, 8, 8), dtype=np.uint16)
    anatomy_labels[0, 3:5, 4:6] = 7
    detail, _ = build_functional_roi_master_df(
        {
            0: {
                "stat": [{"ypix": np.asarray([1]), "xpix": np.asarray([1])}],
                "ops": {"Ly": 8, "Lx": 8},
                "iscell": np.asarray([[1.0, 1.0]]),
            }
        },
        [{"index": 0, "best_z": 0, "ncc_xy": {"x0": 3, "y0": 2}}],
        anatomy_labels,
        fish_id="L765_f04",
    )

    row = detail.iloc[0]
    assert row["centroid_x_func"] == 1.0
    assert row["centroid_y_func"] == 1.0
    assert row["centroid_x_func_anat"] == 4.0
    assert row["centroid_y_func_anat"] == 3.0
    assert row["centroid_x_anat"] == 4.5
    assert row["centroid_y_anat"] == 3.5


def test_resolve_anatomy_label_z_supports_reversed_label_stacks() -> None:
    assert resolve_anatomy_label_z({"best_z": 2}, 5) == 2
    assert resolve_anatomy_label_z({"best_z": 2, "anat_label_z_mode": "reverse"}, 5) == 2
    assert resolve_anatomy_label_z({"best_z": 3, "anat_label_z_mode": "reverse"}, 5) == 1
    assert resolve_anatomy_label_z({"best_z": 3, "anat_label_z": 4, "anat_label_z_mode": "reverse"}, 5) == 4


def test_infer_anatomy_label_z_mode_prefers_boundaries_matching_anatomy_edges() -> None:
    anatomy = np.zeros((3, 32, 32), dtype=np.float32)
    anatomy[2, 8:24, 8:24] = 1.0
    labels = np.zeros((3, 32, 32), dtype=np.uint16)
    labels[0, 8:24, 8:24] = 7
    labels[2, 2:18, 2:18] = 9

    mode, scores = infer_anatomy_label_z_mode(anatomy, labels, [{"best_z": 2}])

    assert mode == "reverse"
    assert scores["reverse"] > scores["direct"]


def test_infer_anatomy_label_z_mode_rejects_weak_margin(monkeypatch) -> None:
    import codeants_2pf_hcr.matching as matching_module

    scores = iter((0.001, 0.00105))
    monkeypatch.setattr(matching_module, "_label_boundary_edge_score", lambda *_args: next(scores))

    with pytest.raises(ValueError, match="too similar"):
        infer_anatomy_label_z_mode(
            np.ones((2, 8, 8), dtype=np.float32),
            np.ones((2, 8, 8), dtype=np.uint16),
            [{"best_z": 0}],
        )


def test_validate_anatomy_label_z_provenance_rejects_inconsistent_persisted_page() -> None:
    errors = validate_anatomy_label_z_provenance(
        [{"index": 0, "best_z": 3, "anat_label_z_mode": "reverse", "anat_label_z": 3}],
        5,
    )

    assert errors == ("plane 0 persists anat_label_z=3, expected 1 for reverse mode",)


def test_transform_points_between_spaces_uses_skimage_transform_directions() -> None:
    tform = SimilarityTransform(translation=(2, 1))

    xf, yf = transform_points_between_spaces([1.0], [2.0], tform, direction="moving_to_fixed")
    xm, ym = transform_points_between_spaces(xf, yf, tform, direction="fixed_to_moving")

    assert np.allclose(xf, [3.0])
    assert np.allclose(yf, [3.0])
    assert np.allclose(xm, [1.0])
    assert np.allclose(ym, [2.0])


def test_transform_points_between_spaces_uses_ants_point_inverse_flags(monkeypatch) -> None:
    calls = []

    class FakeAnts:
        @staticmethod
        def apply_transforms_to_points(dim, points, transformlist, whichtoinvert=None):
            calls.append(
                {
                    "dim": dim,
                    "points": points.copy(),
                    "transformlist": list(transformlist),
                    "whichtoinvert": list(whichtoinvert),
                }
            )
            return pd.DataFrame({"x": points["x"].astype(float) + 10.0, "y": points["y"].astype(float) + 20.0})

    import sys

    monkeypatch.setitem(sys.modules, "ants", FakeAnts)
    tform = {"type": "ants_transformlist", "transformlist": ["/tmp/example.mat"]}

    x, y = transform_points_between_spaces([1.0], [2.0], tform, direction="fixed_to_moving")

    assert np.allclose(x, [11.0])
    assert np.allclose(y, [22.0])
    assert len(calls) == 1
    assert calls[0]["dim"] == 2
    assert calls[0]["transformlist"] == ["/tmp/example.mat"]
    assert calls[0]["whichtoinvert"] == [True]
    pd.testing.assert_frame_equal(calls[0]["points"], pd.DataFrame({"x": [1.0], "y": [2.0]}))


def test_summarize_functional_anatomy_geometry_metrics_reports_match_fractions() -> None:
    master_df = pd.DataFrame(
        {
            "fish_id": ["F1", "F1", "F1"],
            "plane_idx": [0, 0, 0],
            "plane": ["plane0", "plane0", "plane0"],
            "has_unique_anat_match": [True, False, True],
            "selected_dist_um": [3.0, np.nan, 5.0],
            "selected_overlap_px": [10, np.nan, 20],
            "n_overlap_candidates_any": [1, 0, 2],
            "n_overlap_candidates_valid": [1, 0, 1],
            "has_identity_assigned": [True, False, False],
        }
    )

    out = summarize_functional_anatomy_geometry_metrics(master_df, method="ncc_xy")

    assert len(out) == 1
    row = out.iloc[0]
    assert row["method"] == "ncc_xy"
    assert int(row["n_rois"]) == 3
    assert int(row["n_unique_anat_match"]) == 2
    assert np.isclose(float(row["unique_match_frac"]), 2 / 3)
    assert float(row["median_selected_dist_um"]) == 4.0
    assert float(row["median_selected_overlap_px"]) == 15.0
    assert int(row["n_identity_assigned"]) == 1


def test_build_hcr_mask_fate_df_classifies_far_iou_and_good_rows() -> None:
    hcr_match_results = [
        {
            "mask_path": "channel0_sst1_1_cp_masks.tif",
            "df_conf": pd.DataFrame({"label": [1, 2, 3]}),
            "matches": pd.DataFrame(
                {
                    "conf_label": [1, 2, 3],
                    "twoP_label": [11, 22, 33],
                    "distance_um": [12.0, 3.0, 2.0],
                    "within_gate": [False, True, True],
                    "pair_type": ["rejected", "1-1", "1-1"],
                    "quality": ["rejected", "iffy", "good"],
                    "iou": [0.0, 0.02, 0.30],
                    "overlap_voxels": [0, 5, 9],
                }
            ),
        }
    ]

    out = build_hcr_mask_fate_df(hcr_match_results)

    assert list(out["conf_label"].astype(int)) == [1, 2, 3]
    assert list(out["gene"].astype(str)) == ["sst1.1", "sst1.1", "sst1.1"]
    assert list(out["conf_mask_name"].astype(str)) == ["channel0_sst1_1_cp_masks.tif"] * 3

    row_far = out.loc[out["conf_label"].astype(int) == 1].iloc[0]
    assert str(row_far["anat_unmatched_reason"]) == "too far / no overlap anatomy"
    assert bool(row_far["within_gate"]) is False

    row_iou = out.loc[out["conf_label"].astype(int) == 2].iloc[0]
    assert str(row_iou["anat_unmatched_reason"]) == "1-to-1 anatomy relation, IoU below threshold"
    assert bool(row_iou["within_gate"]) is True
    assert str(row_iou["pair_type"]) == "1-1"
    assert str(row_iou["quality"]) == "iffy"
    assert int(row_iou["twoP_label"]) == 22

    row_good = out.loc[out["conf_label"].astype(int) == 3].iloc[0]
    assert pd.isna(row_good["anat_unmatched_reason"])
    assert bool(row_good["within_gate"]) is True
    assert str(row_good["quality"]) == "good"
    assert int(row_good["twoP_label"]) == 33


def _dedup_row(session, plane, func, anat, overlap, dist, matched=True, **extra):
    return {
        "fish_id": "fishA",
        "session_label": session,
        "plane_idx": plane,
        "func_label": func,
        "selected_anat_label": anat,
        "has_unique_anat_match": matched,
        "selected_overlap_px": overlap,
        "selected_dist_um": dist,
        **extra,
    }


def _cell_outcomes(out: pd.DataFrame) -> list[tuple]:
    return list(
        zip(
            out["plane_idx"],
            out["func_label"],
            out["is_retained_one_per_anatomy_cell"].astype(bool),
            out["anatomy_cell_dedup_outcome"],
        )
    )


def test_one_roi_per_anatomy_cell_keeps_largest_overlap_across_planes_in_one_session() -> None:
    df = pd.DataFrame([_dedup_row("r1", 0, 1, 10, 4, 1.0), _dedup_row("r1", 1, 2, 10, 9, 3.0)])
    out = annotate_one_roi_per_anatomy_cell(df)
    assert _cell_outcomes(out) == [
        (0, 1, False, "duplicate anatomy cell within session"),
        (1, 2, True, "retained best geometry"),
    ]
    assert out["anatomy_cell_dedup_rank"].tolist() == [2, 1]


def test_one_roi_per_anatomy_cell_removes_second_session_match_of_same_cell() -> None:
    df = pd.DataFrame(
        [
            _dedup_row("r1", 2, 1, 20, 5, 1.0),
            _dedup_row("r2", 6, 1, 20, 7, 2.0),
            _dedup_row("r1", 3, 4, 30, 1, 4.0),
        ]
    )
    out = annotate_one_roi_per_anatomy_cell(df)
    assert _cell_outcomes(out) == [
        (2, 1, False, "duplicate anatomy cell across sessions"),
        (6, 1, True, "retained best geometry"),
        (3, 4, True, "retained unique"),
    ]
    # Session-level dedup keeps both (one per session); the cell level keeps one.
    session = annotate_session_anat_label_duplicates(df)
    assert session["is_retained_after_multiplane_dedup"].astype(bool).tolist() == [True, True, True]


def test_one_roi_per_anatomy_cell_breaks_overlap_ties_by_distance_then_plane() -> None:
    df = pd.DataFrame(
        [
            _dedup_row("r1", 0, 1, 40, 6, 2.0),
            _dedup_row("r1", 1, 1, 40, 6, 0.5),
            _dedup_row("r2", 5, 1, 50, 6, 1.0),
            _dedup_row("r1", 4, 1, 50, 6, 1.0),
        ]
    )
    out = annotate_one_roi_per_anatomy_cell(df)
    retained = out.loc[out["is_retained_one_per_anatomy_cell"].astype(bool), ["plane_idx", "func_label"]]
    assert retained.apply(tuple, axis=1).tolist() == [(1, 1), (4, 1)]


def test_one_roi_per_anatomy_cell_leaves_unmatched_rows_untouched_and_not_retained() -> None:
    df = pd.DataFrame(
        [
            _dedup_row("r1", 0, 1, 10, 4, 1.0),
            _dedup_row("r1", 0, 2, np.nan, np.nan, np.nan, matched=False),
            # A nearest label without a unique match is not an anatomy-cell match.
            _dedup_row("r1", 1, 3, 10, 50, 0.1, matched=False),
        ]
    )
    out = annotate_one_roi_per_anatomy_cell(df)
    assert len(out) == len(df)
    pd.testing.assert_frame_equal(out[df.columns], df)
    assert _cell_outcomes(out) == [
        (0, 1, True, "retained unique"),
        (0, 2, False, "not eligible"),
        (1, 3, False, "not eligible"),
    ]
    assert out["anatomy_cell_dedup_rank"].isna().tolist() == [False, True, True]


def test_one_roi_per_anatomy_cell_ignores_response_and_identity_columns() -> None:
    base = [
        _dedup_row("r1", 0, 1, 10, 4, 1.0),
        _dedup_row("r1", 1, 2, 10, 9, 3.0),
        _dedup_row("r2", 6, 3, 10, 2, 0.2),
    ]
    responsive_loser = pd.DataFrame(
        [
            {**row, "response_is_active": active, "response_class": cls, "bpi": bpi, "identity_label": "sst1.1"}
            for row, active, cls, bpi in zip(base, (True, False, True), ("responsive", "low activity", "responsive"), (0.9, np.nan, -0.8))
        ]
    )
    responsive_winner = responsive_loser.assign(
        response_is_active=[False, True, False], response_class=["low activity", "responsive", "low activity"], bpi=[np.nan, 0.5, np.nan]
    )
    added = ["anatomy_cell_dedup_rank", "is_retained_one_per_anatomy_cell", "anatomy_cell_dedup_outcome"]
    pd.testing.assert_frame_equal(
        annotate_one_roi_per_anatomy_cell(responsive_loser)[added],
        annotate_one_roi_per_anatomy_cell(responsive_winner)[added],
    )
    assert annotate_one_roi_per_anatomy_cell(responsive_loser)["is_retained_one_per_anatomy_cell"].tolist() == [False, True, False]


def test_geometry_first_roi_dedup_derives_sessions_from_planes_and_only_adds_columns() -> None:
    df = pd.DataFrame(
        [
            {"fish_id": "fishA", "plane_idx": 0, "func_label": 1, "selected_anat_label": 10, "has_unique_anat_match": True, "selected_overlap_px": 3, "selected_dist_um": 1.0},
            {"fish_id": "fishA", "plane_idx": 5, "func_label": 1, "selected_anat_label": 10, "has_unique_anat_match": True, "selected_overlap_px": 8, "selected_dist_um": 1.0},
            {"fish_id": "fishA", "plane_idx": 9, "func_label": 1, "selected_anat_label": 11, "has_unique_anat_match": True, "selected_overlap_px": 8, "selected_dist_um": 1.0},
        ]
    )
    out = annotate_geometry_first_roi_dedup(df, {0: "r1", 5: "r2"})
    pd.testing.assert_frame_equal(out[df.columns], df)
    assert out["session_label"].tolist() == ["r1", "r2", "unknown"]
    assert out["is_retained_after_multiplane_dedup"].astype(bool).tolist() == [True, True, True]
    assert out["is_retained_one_per_anatomy_cell"].astype(bool).tolist() == [False, True, True]
