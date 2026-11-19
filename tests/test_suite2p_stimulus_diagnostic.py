import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from codeants_2pf_hcr.suite2p import (
    Suite2pStimulusLockedDiagnosticConfig,
    build_suite2p_stimulus_locked_diagnostic,
    _remap_stimulus_tables_to_frame_grid,
    run_suite2p_stimulus_locked_diagnostic_stage,
)
from codeants_2pf_hcr.activity import ActivityConfig
from codeants_2pf_hcr.plots.analysis import _suite2p_stim_panel_layout, render_suite2p_full_session_heatmap, render_suite2p_stimulus_locked_trace_panels
from codeants_2pf_hcr.plots.qc_functional import load_early_response_trace_qc, render_early_response_stimulus_traces


class Suite2pStimulusDiagnosticTests(unittest.TestCase):
    def test_frame_grid_remap_places_blocks_from_trace_frame_count(self) -> None:
        df_evt = pd.DataFrame(
            {
                "event": [
                    "B1_start",
                    "B1_stim0_LLB",
                    "B1_end",
                    "B2_start",
                    "B2_stim0_RLC",
                    "B2_end",
                ],
                "time": [0.0, 2.0, 8.0, 8.0, 10.0, 16.0],
            }
        )
        df_stim = pd.DataFrame(
            {
                "block": ["B1", "B2"],
                "stim_idx": [0, 0],
                "type": ["LLB", "RLC"],
                "start": [2.0, 10.0],
                "end": [5.0, 13.0],
                "duration": [3.0, 3.0],
            }
        )

        evt, stim, meta = _remap_stimulus_tables_to_frame_grid(df_evt, df_stim, n_frames=40, fps=2.0)

        self.assertEqual(meta["frames_per_block"], 20)
        self.assertEqual(meta["block_start_frames"], {"B1": 0, "B2": 20})
        self.assertEqual(float(evt.loc[evt["event"] == "B2_start", "time"].iloc[0]), 10.0)
        self.assertEqual(float(stim.loc[stim["block"] == "B2", "start"].iloc[0]), 12.0)

    def test_frame_grid_remap_rejects_nondivisible_frame_count(self) -> None:
        df_evt = pd.DataFrame({"event": ["B1_start", "B2_start"], "time": [0.0, 8.0]})
        df_stim = pd.DataFrame({"block": ["B1", "B2"], "type": ["LLB", "RLC"], "start": [2.0, 10.0]})

        with self.assertRaisesRegex(RuntimeError, "not divisible"):
            _remap_stimulus_tables_to_frame_grid(df_evt, df_stim, n_frames=41, fps=2.0)

    def test_diagnostic_uses_session_specific_metadata_and_raw_stimulus_names(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            fish_id = "L758_f02"
            fish_dir = root / fish_id
            meta_dir = fish_dir / "01_raw" / "2p" / "metadata"
            preproc_dir = fish_dir / "02_reg" / "00_preprocessing" / "2p_functional" / "01_individualPlanes"
            meta_dir.mkdir(parents=True)
            preproc_dir.mkdir(parents=True)
            (preproc_dir / f"{fish_id}_preprocessing_metadata.json").write_text(
                json.dumps(
                    {
                        "sessions": [
                            {"session_label": "r1", "output_planes": [0]},
                            {"session_label": "r2", "output_planes": [1]},
                        ]
                    }
                )
            )
            (meta_dir / f"2026_f{fish_id}_metadata.csv").write_text("parameter,value\nframerate,2.0\n")
            (meta_dir / f"2026_f{fish_id}_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B1_start,0\n"
                "B1_prestim0_pause,0\n"
                "B1_stim0_WFCl,2\n"
                "B1_poststim0_pause,5\n"
                "B1_end,6\n"
            )
            (meta_dir / f"2026_f{fish_id}_trial_sequence.csv").write_text("stimulus\nWFCl\n")
            (meta_dir / f"2026_f{fish_id}_r2_metadata.csv").write_text("parameter,value\nframerate,2.0\n")
            (meta_dir / f"2026_f{fish_id}_r2_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B1_start,0\n"
                "B1_prestim0_pause,0\n"
                "B1_stim0_LAB_trajectory,2\n"
                "B1_poststim0_pause,5\n"
                "B1_end,6\n"
            )
            (meta_dir / f"2026_f{fish_id}_r2_trial_sequence.csv").write_text("stimulus\nLAB_trajectory\n")

            dff0 = np.vstack(
                [
                    np.linspace(0.0, 1.0, 20, dtype=np.float32),
                    np.linspace(1.0, 2.0, 20, dtype=np.float32),
                ]
            )
            dff1 = dff0 + 1.0
            suite2p_by_ref_idx = {
                0: {"dff": dff0, "iscell": np.asarray([[1, 0.9], [0, 0.1]], dtype=np.float32), "ops": {"fs": 2.0}},
                1: {"dff": dff1, "iscell": np.asarray([[1, 0.9], [1, 0.8]], dtype=np.float32), "ops": {"fs": 2.0}},
            }

            result = build_suite2p_stimulus_locked_diagnostic(
                fish_dir=fish_dir,
                fish_id=fish_id,
                suite2p_by_ref_idx=suite2p_by_ref_idx,
                config=Suite2pStimulusLockedDiagnosticConfig(
                    pre_sec=1.0,
                    post_sec=2.0,
                    zscore_min_baseline_points=2,
                    min_valid_frac=0.5,
                    suite2p_cells_only=True,
                ),
            )

            self.assertEqual(result["stim_order"], ["WFCl", "LAB_trajectory"])
            trace_df = result["trace_df"]
            self.assertEqual(set(trace_df["session_label"]), {"r1", "r2"})
            self.assertEqual(set(trace_df["stim_type"]), {"WFCl", "LAB_trajectory"})
            self.assertEqual(len(trace_df[trace_df["session_label"] == "r1"]), 1)
            self.assertEqual(len(trace_df[trace_df["session_label"] == "r2"]), 2)
            self.assertEqual(set(result["source_df"]["stimulus_types_source"]), {"metadata"})
            self.assertEqual(result["full_session_heatmap_matrix"].shape, (3, 20))
            self.assertEqual(result["full_session_heatmap_rows"]["session_label"].tolist(), ["r1", "r2", "r2"])
            spans = result["full_session_stimulus_spans"]
            self.assertEqual(set(spans["stim_type"]), {"WFCl", "LAB_trajectory"})
            self.assertEqual(spans.loc[spans["stim_type"] == "WFCl", "frame_start"].iloc[0], 4)
            self.assertEqual(spans.loc[spans["stim_type"] == "WFCl", "frame_end"].iloc[0], 10)
            self.assertEqual(spans.loc[spans["stim_type"] == "WFCl", "row_start"].iloc[0], 0)
            self.assertEqual(spans.loc[spans["stim_type"] == "WFCl", "row_end"].iloc[0], 1)
            block_starts = result["full_session_block_starts"]
            self.assertEqual(block_starts.loc[block_starts["session_label"] == "r1", "frame"].tolist(), [0])
            self.assertEqual(block_starts.loc[block_starts["session_label"] == "r2", "frame"].tolist(), [0])
            self.assertEqual(block_starts.loc[block_starts["session_label"] == "r1", "row_start"].iloc[0], 0)
            self.assertEqual(block_starts.loc[block_starts["session_label"] == "r1", "row_end"].iloc[0], 1)

    def test_diagnostic_infers_equal_split_sessions_when_preprocessing_metadata_is_missing(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            fish_id = "L758_f03"
            fish_dir = root / fish_id
            meta_dir = fish_dir / "01_raw" / "2p" / "metadata"
            meta_dir.mkdir(parents=True)
            (meta_dir / f"2026_f{fish_id}_r1_metadata.csv").write_text("parameter,value\nframerate,2.0\n")
            (meta_dir / f"2026_f{fish_id}_r1_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B1_start,0\n"
                "B1_prestim0_pause,0\n"
                "B1_stim0_WFCl,2\n"
                "B1_poststim0_pause,5\n"
                "B1_end,6\n"
            )
            (meta_dir / f"2026_f{fish_id}_r1_trial_sequence.csv").write_text("stimulus\nWFCl\n")
            (meta_dir / f"2026_f{fish_id}_r2_metadata.csv").write_text("parameter,value\nframerate,2.0\n")
            (meta_dir / f"2026_f{fish_id}_r2_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B1_start,0\n"
                "B1_prestim0_pause,0\n"
                "B1_stim0_LAB_trajectory,2\n"
                "B1_poststim0_pause,5\n"
                "B1_end,6\n"
            )
            (meta_dir / f"2026_f{fish_id}_r2_trial_sequence.csv").write_text("stimulus\nLAB_trajectory\n")

            dff0 = np.vstack(
                [
                    np.linspace(0.0, 1.0, 20, dtype=np.float32),
                    np.linspace(1.0, 2.0, 20, dtype=np.float32),
                ]
            )
            suite2p_by_ref_idx = {
                0: {"dff": dff0, "iscell": np.asarray([[1, 0.9], [0, 0.1]], dtype=np.float32), "ops": {"fs": 2.0}},
                1: {"dff": dff0 + 1.0, "iscell": np.asarray([[1, 0.9], [1, 0.8]], dtype=np.float32), "ops": {"fs": 2.0}},
            }

            result = build_suite2p_stimulus_locked_diagnostic(
                fish_dir=fish_dir,
                fish_id=fish_id,
                suite2p_by_ref_idx=suite2p_by_ref_idx,
                config=Suite2pStimulusLockedDiagnosticConfig(
                    pre_sec=1.0,
                    post_sec=2.0,
                    zscore_min_baseline_points=2,
                    min_valid_frac=0.5,
                    suite2p_cells_only=True,
                ),
            )

            self.assertEqual(result["source_df"]["session_label"].tolist(), ["r1", "r2"])
            self.assertEqual(set(result["source_df"]["session_mapping_source"]), {"inferred_equal_split"})
            self.assertEqual(set(result["trace_df"]["session_label"]), {"r1", "r2"})
            self.assertEqual(result["full_session_heatmap_rows"]["session_label"].tolist(), ["r1", "r2", "r2"])

    def test_diagnostic_ignores_planned_schedule_timing_and_uses_logged_onsets(self) -> None:
        # Presentation drifts behind the plan, so a schedule that
        # disagrees with the log (stimuli planned 1 s later here) must not move windows.
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            fish_id = "L758_f03"
            fish_dir = root / fish_id
            meta_dir = fish_dir / "01_raw" / "2p" / "metadata"
            meta_dir.mkdir(parents=True)
            (meta_dir / f"2026_f{fish_id}_metadata.csv").write_text("parameter,value\nframerate,1.0\n")
            (meta_dir / f"2026_f{fish_id}_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B0_start,0\n"
                "B0_end,10\n"
                "B0_interblock_pause,10\n"
                "B1_start,10\n"
                "B1_prestim0_pause,10\n"
                "B1_stim0_WFCl,12\n"
                "B1_poststim0_pause,14\n"
                "B1_end,20\n"
                "B1_interblock_pause,20\n"
                "B2_start,20\n"
                "B2_prestim1_pause,20\n"
                "B2_stim1_RLC,22\n"
                "B2_poststim1_pause,24\n"
                "B2_end,30\n"
            )
            (meta_dir / f"2026_f{fish_id}_planned_schedule.csv").write_text(
                "kind,label,start_sec,duration_sec,end_sec,trial_index,block_num,stimulus_name\n"
                "trigger,B0_start,0,0,0,,0,\n"
                "rest,Baseline rest,0,10,10,,0,\n"
                "trigger,B0_end,10,0,10,,0,\n"
                "trigger,B1_start,10,0,10,,1,\n"
                "prestim_pause,Trial 1 pre-pause,10,2,12,0,1,WFCl\n"
                "stimulus,WFCl,13,2,15,0,1,WFCl\n"
                "poststim_pause,Trial 1 post-pause,14,2,16,0,1,WFCl\n"
                "trigger,B1_end,20,0,20,,1,\n"
                "trigger,B2_start,20,0,20,,2,\n"
                "prestim_pause,Trial 2 pre-pause,20,2,22,1,2,RLC\n"
                "stimulus,RLC,23,2,25,1,2,RLC\n"
                "poststim_pause,Trial 2 post-pause,24,2,26,1,2,RLC\n"
                "trigger,B2_end,30,0,30,,2,\n"
            )

            dff = np.vstack(
                [
                    np.linspace(0.0, 1.0, 30, dtype=np.float32),
                    np.linspace(1.0, 2.0, 30, dtype=np.float32),
                ]
            )
            suite2p_by_ref_idx = {
                0: {"dff": dff, "iscell": np.asarray([[1, 0.9], [1, 0.8]], dtype=np.float32), "ops": {"fs": 1.0}},
            }

            result = build_suite2p_stimulus_locked_diagnostic(
                fish_dir=fish_dir,
                fish_id=fish_id,
                suite2p_by_ref_idx=suite2p_by_ref_idx,
                config=Suite2pStimulusLockedDiagnosticConfig(
                    pre_sec=1.0,
                    post_sec=2.0,
                    zscore_min_baseline_points=1,
                    min_valid_frac=0.5,
                    suite2p_cells_only=True,
                ),
            )

            source = result["source_df"].iloc[0]
            self.assertEqual(source["stimulus_timing_source"], "experiment_log")
            self.assertEqual(source["n_blocks"], 3)
            self.assertEqual(source["frames_per_block"], 10)
            block_starts = result["full_session_block_starts"]
            self.assertEqual(block_starts["block"].tolist(), ["B0", "B1", "B2"])
            self.assertEqual(block_starts["frame"].tolist(), [0, 10, 20])
            spans = result["full_session_stimulus_spans"]
            self.assertEqual(spans["stim_type"].tolist(), ["WFCl", "RLC"])
            self.assertEqual(spans["frame_start"].tolist(), [12, 22])
            self.assertTrue((spans["frame_start"] >= 10).all())
            self.assertFalse((spans["frame_start"] < 10).any())

    def test_two_column_stimulus_layout_groups_side_and_whole_field_stimuli(self) -> None:
        rows, slots = _suite2p_stim_panel_layout(["LLB", "RLB", "LLC", "RLC", "WFCl", "WFCo", "LAB_trajectory", "RAB_trajectory"])

        self.assertEqual(rows, ["LB", "LC", "WF", "AB_trajectory"])
        self.assertEqual(slots["LLB"], (0, 0))
        self.assertEqual(slots["RLB"], (0, 1))
        self.assertEqual(slots["WFCl"], (2, 0))
        self.assertEqual(slots["WFCo"], (2, 1))
        self.assertEqual(slots["LAB_trajectory"], (3, 0))
        self.assertEqual(slots["RAB_trajectory"], (3, 1))

    def test_stage_filters_trace_panels_to_response_active_but_keeps_heatmap_rows(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            fish_id = "L758_f02"
            fish_dir = root / fish_id
            meta_dir = fish_dir / "01_raw" / "2p" / "metadata"
            meta_dir.mkdir(parents=True)
            (meta_dir / f"2026_f{fish_id}_metadata.csv").write_text("parameter,value\nframerate,1.0\n")
            (meta_dir / f"2026_f{fish_id}_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B1_start,0\n"
                "B1_prestim1_pause,0\n"
                "B1_stim1_LLB,2\n"
                "B1_poststim1_pause,4\n"
                "B1_prestim2_pause,5\n"
                "B1_stim2_RLC,7\n"
                "B1_poststim2_pause,9\n"
                "B1_end,10\n"
            )

            base = np.linspace(1.0, 1.2, 12, dtype=np.float32)
            dff0 = base.copy()
            dff0[2:4] = 8.0
            dff0[7:9] = 8.0
            dff1 = base.copy()
            dff = np.vstack([dff0, dff1]).astype(np.float32)
            suite2p_by_ref_idx = {
                0: {"dff": dff, "iscell": np.asarray([[1, 0.9], [1, 0.8]], dtype=np.float32), "ops": {"fs": 1.0}},
            }

            result = run_suite2p_stimulus_locked_diagnostic_stage(
                fish_dir=fish_dir,
                fish_id=fish_id,
                suite2p_by_ref_idx=suite2p_by_ref_idx,
                out_qa=root / "qa",
                config=Suite2pStimulusLockedDiagnosticConfig(
                    pre_sec=1.0,
                    post_sec=2.0,
                    zscore_min_baseline_points=1,
                    min_valid_frac=0.5,
                    min_trials_per_stimulus=1,
                    save_figures=True,
                    show_figures=False,
                ),
                activity_config=ActivityConfig(
                    min_trials_per_class=1,
                    stim_onset_delay_sec=0.0,
                    response_window_sec=2.0,
                    response_min_auc=5.0,
                    response_null_q=0.5,
                    response_null_min_windows=1,
                    response_null_bootstrap_n=5,
                    zscore_min_points=1,
                ),
            )

            self.assertEqual(set(result["trace_df"]["func_label"]), {1, 2})
            self.assertEqual(set(result["trace_panel_df"]["func_label"]), {1})
            self.assertEqual(set(result["full_session_heatmap_rows"]["func_label"]), {1, 2})
            self.assertEqual(result["scored_heatmap_spans"]["frame_start"].tolist(), [2, 7])
            self.assertEqual(result["scored_heatmap_spans"]["frame_end"].tolist(), [4, 9])
            self.assertTrue(Path(result["out_paths"]["trace_payload_npz"]).is_file())
            bundle = load_early_response_trace_qc(fish_id=fish_id, diagnostic_root=root / "qa")
            self.assertEqual(set(bundle["trace_df"]["func_label"]), {1})
            self.assertEqual(set(bundle["nonresponsive_trace_df"]["func_label"]), {2})
            fig = render_early_response_stimulus_traces(bundle)
            self.assertTrue(fig.axes)
            plt.close(fig)
            summary_path = root / "qa" / "suite2p_stimulus_locked_summary_23b.csv"
            summary = pd.read_csv(summary_path)
            self.assertTrue({"mean_z_pre", "mean_z_post", "mean_dff_post", "peak_z_post"}.isdisjoint(summary))
            self.assertTrue({"mean_z_pre", "mean_z_post", "mean_dff_post", "peak_z_post"}.isdisjoint(result["trace_df"]))
            summary_path.write_text(summary_path.read_text() + "\n")
            with self.assertRaisesRegex(RuntimeError, "different runs"):
                load_early_response_trace_qc(fish_id=fish_id, diagnostic_root=root / "qa")

    def test_any_presented_response_keeps_wf_only_cells_and_separates_nonresponders(self) -> None:
        with TemporaryDirectory() as tmpdir:
            fish_id = "L758_f02"
            fish_dir = Path(tmpdir) / fish_id
            meta_dir = fish_dir / "01_raw" / "2p" / "metadata"
            meta_dir.mkdir(parents=True)
            (meta_dir / f"2026_f{fish_id}_metadata.csv").write_text("parameter,value\nframerate,1.0\n")
            (meta_dir / f"2026_f{fish_id}_experiment_log.csv").write_text(
                "event,timestamp\n"
                "B1_start,0\nB1_prestim0_pause,0\nB1_stim0_LLB,3\nB1_poststim0_pause,5\n"
                "B1_prestim1_pause,6\nB1_stim1_RLC,9\nB1_poststim1_pause,11\n"
                "B1_prestim2_pause,12\nB1_stim2_WFCl,15\nB1_poststim2_pause,17\nB1_end,20\n"
            )
            dff = np.vstack([np.linspace(0.1, 0.2, 24, dtype=np.float32) for _ in range(3)])
            dff[0, 3:5] = 8.0
            dff[1, 15:17] = 8.0
            result = run_suite2p_stimulus_locked_diagnostic_stage(
                fish_dir=fish_dir,
                fish_id=fish_id,
                suite2p_by_ref_idx={0: {"dff": dff, "iscell": np.ones((3, 2)), "ops": {"fs": 1.0}}},
                config=Suite2pStimulusLockedDiagnosticConfig(
                    pre_sec=1.0, post_sec=3.0, zscore_min_baseline_points=1,
                    save_figures=False, show_figures=False,
                ),
                activity_config=ActivityConfig(
                    min_trials_per_class=1, stim_onset_delay_sec=0.0,
                    response_window_sec=2.0,
                    response_min_auc=5.0, response_null_min_windows=1,
                    response_null_bootstrap_n=100, zscore_min_points=1,
                ),
            )
            calls = result["presented_stimulus_response_df"]
            any_calls = result["any_presented_response_df"].set_index("func_label")
            self.assertEqual(len(calls), 9)
            self.assertAlmostEqual(float(calls["null_upper_quantile_familywise"].iloc[0]), 1 - 0.01 / (2 * 3))
            self.assertAlmostEqual(float(calls["null_lower_quantile_familywise"].iloc[0]), 0.01 / (2 * 3))
            self.assertEqual(set(result["trace_panel_df"]["func_label"]), {1, 2})
            self.assertEqual(any_calls.loc[3, "any_presented_response_state"], "nonresponsive")
            self.assertTrue(calls[(calls["func_label"] == 2) & (calls["stim_type"] == "WFCl")]["response_pass"].iloc[0])
            self.assertFalse(result["trace_df"].loc[result["trace_df"]["func_label"] == 2, "response_is_active"].any())
            self.assertEqual(set(result["full_session_heatmap_rows"]["func_label"]), {1, 2, 3})

    def test_trace_panels_keep_appearance_zero_and_mark_motion_onset(self) -> None:
        tvec = np.asarray([-1.0, 0.0, 10.0, 20.0], dtype=np.float32)
        common = {"plane_idx": 0, "session_label": "r1", "stim_type": "WFCl", "n_valid_trials": 4, "blocks_used": "B1, B2"}
        responsive = pd.DataFrame([{**common, "func_label": 1, "mean_trace": np.asarray([0.0, 0.0, 2.0, 3.0])}])
        nonresponsive = pd.DataFrame([{**common, "func_label": 2, "mean_trace": np.asarray([0.0, 0.0, 0.1, 0.1])}])
        fig = render_suite2p_stimulus_locked_trace_panels(
            trace_df=responsive, nonresponsive_trace_df=nonresponsive,
            tvec=tvec, stim_order=["WFCl"], session_colors={"r1": "blue"},
            duration_by_stim={"WFCl": 30.0}, motion_onset_delay_sec=10.0,
        )
        try:
            ax = fig.axes[0]
            self.assertEqual(ax.get_title(), "WFCl")
            self.assertEqual(ax.get_xlabel(), "Time from stimulus appearance (s)")
            self.assertTrue(any(line.get_color() == "#a32626" and np.allclose(line.get_xdata(), [10.0, 10.0]) for line in ax.lines))
            self.assertFalse(any(line.get_color() == "#777777" for line in ax.lines))
            self.assertEqual(sum(line.get_color() == "blue" for line in ax.lines), 1)
        finally:
            plt.close(fig)

    def test_full_session_heatmap_renderer_uses_frame_axis_gray_r_and_stimulus_spans(self) -> None:
        matrix = np.asarray([[0.0, 1.0, 5.0], [np.nan, 2.0, 4.0]], dtype=np.float32)
        row_df = pd.DataFrame(
            {
                "session_label": ["r1", "r2"],
                "plane_idx": [0, 1],
                "func_label": [1, 1],
            }
        )
        spans = pd.DataFrame(
            {
                "stim_type": ["LLB", "WFCl", "LAB_trajectory"],
                "session_label": ["r1", "r1", "r2"],
                "plane_idx": [0, 0, 1],
                "frame_start": [1, 0, 2],
                "frame_end": [2, 1, 3],
                "row_start": [0, 0, 1],
                "row_end": [1, 1, 2],
            }
        )
        block_starts = pd.DataFrame(
            {
                "session_label": ["r1", "r2"],
                "plane_idx": [0, 1],
                "block": ["B1", "B2"],
                "frame": [0, 2],
                "row_start": [0, 1],
                "row_end": [1, 2],
            }
        )

        fig = render_suite2p_full_session_heatmap(
            matrix=matrix,
            row_df=row_df,
            stimulus_spans=spans,
            block_starts=block_starts,
            session_colors={"r1": "#111111", "r2": "#222222"},
            vmin=0.0,
            vmax=5.0,
            stim_alpha=Suite2pStimulusLockedDiagnosticConfig().stim_bar_alpha,
        )
        try:
            ax = fig.axes[0]
            self.assertEqual(ax.get_xlabel(), "Frame")
            self.assertIn("colored spans are all presented stimuli", ax.get_title())
            self.assertIn("BPI uses LB/RB vs LC/RC only", ax.get_title())
            self.assertEqual(len(ax.images), 1)
            cmap = ax.images[0].cmap
            low_rgb = np.asarray(cmap(0.0)[:3])
            high_rgb = np.asarray(cmap(1.0)[:3])
            self.assertGreater(float(low_rgb.sum()), float(high_rgb.sum()))
            self.assertGreaterEqual(len(ax.patches), 1)
            patch_colors = [tuple(np.round(patch.get_facecolor(), 3)) for patch in ax.patches]
            self.assertEqual(len(set(patch_colors)), 3)
            self.assertAlmostEqual(ax.patches[0].get_alpha(), 0.28)
            block_lines = [line for line in ax.lines if line.get_linestyle() == "--"]
            self.assertEqual(len(block_lines), 2)
            self.assertEqual([tuple(line.get_xdata()) for line in block_lines], [(0.0, 0.0), (2.0, 2.0)])
        finally:
            plt.close(fig)

    def test_full_session_heatmap_marks_b0_as_no_stimulus_context(self) -> None:
        fig = render_suite2p_full_session_heatmap(
            matrix=np.ones((1, 6), dtype=np.float32),
            row_df=pd.DataFrame({"session_label": ["r1"], "plane_idx": [0], "func_label": [1]}),
            stimulus_spans=pd.DataFrame(),
            block_starts=pd.DataFrame(
                {
                    "block": ["B0", "B1", "B2"],
                    "frame": [0, 2, 4],
                    "row_start": [0, 0, 0],
                    "row_end": [1, 1, 1],
                }
            ),
            session_colors={"r1": "#111111"},
        )
        try:
            ax = fig.axes[0]
            self.assertIn("B0 is baseline context", ax.get_title())
            self.assertTrue(any("B0: no visual stimuli" in text.get_text() for text in ax.texts))
        finally:
            plt.close(fig)


if __name__ == "__main__":
    unittest.main()
