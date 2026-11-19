from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import tifffile

from codeants_2pf_hcr.stimulus import map_stimulus_context_to_trace_grid
from codeants_2pf_hcr.stimulus_timing import (
    build_recorded_stimulus_timing,
    load_recorded_stimulus_timing,
    plane_frame_times,
    recorded_timing_paths,
)

# Synthetic acquisition: 2 planes x 2 repeats + 1 flyback page = 5 pages per volume,
# 0.1 s per page, so 0.5 s per volume. With the first repeat dropped, plane 0 is
# page 1 (+0.1 s) and plane 1 is page 3 (+0.3 s): the volume centre is +0.2 s.
PREPROC = dict(n_planes=2, n_frames_per_plane=2, volume_flyback_frames=1, remove_first_frame=True)
PAGE_S = 0.1
PAGES_PER_VOLUME = 5


def _log_clock(scanimage_s: float) -> float:
    # Stimulus computer clock: arbitrary origin and a 10 ppm rate difference.
    return 100.0 + scanimage_s * (1.0 - 1e-5)


def _write_block(path: Path, *, first_page_s: float, n_volumes: int, aux_s: list[float]) -> None:
    with tifffile.TiffWriter(path) as tif:
        for page in range(n_volumes * PAGES_PER_VOLUME):
            t = first_page_s + page * PAGE_S
            aux = ", ".join(f"{a:.6f}" for a in aux_s) if page == 0 else ""
            desc = (
                f"frameNumbers = {page + 1}\n"
                f"frameTimestamps_sec = {t:.6f}\n"
                f"acqTriggerTimestamps_sec = {first_page_s - 0.0001:.6f}\n"
                f"auxTrigger0 = [{aux}]\n"
            )
            tif.write(np.zeros((2, 2), dtype=np.uint16), description=desc, metadata=None)


def _session(root: Path, aux_b1: list[float]) -> tuple[list[Path], pd.DataFrame]:
    b0, b1 = root / "f_00001.tif", root / "f_00002.tif"
    _write_block(b0, first_page_s=0.0, n_volumes=20, aux_s=[-3.0])  # a pre-trigger pulse is ignored
    _write_block(b1, first_page_s=15.0, n_volumes=40, aux_s=aux_b1)
    events = [("B0_start", 0.0), ("B0_end", 10.0), ("B1_start", 15.05)]
    for idx, onset in enumerate([18.2, 25.2]):
        events += [
            (f"B1_prestim{idx}_pause", onset - 2.0),
            (f"B1_stim{idx}_LAB_trajectory", onset),
            (f"B1_poststim{idx}_pause", onset + 2.0),
        ]
    log = pd.DataFrame([(e, _log_clock(t)) for e, t in events], columns=["event", "time"])
    return [b0, b1], log


class StimulusTimingTests(unittest.TestCase):
    def test_plane_frame_times_follow_resonant_averaging(self) -> None:
        pages = np.arange(2 * PAGES_PER_VOLUME) * PAGE_S
        times = plane_frame_times(pages, **PREPROC)
        np.testing.assert_allclose(times, [[0.1, 0.3], [0.6, 0.8]])

    def test_recorded_onsets_land_on_the_volume_acquired_at_aux_time(self) -> None:
        with TemporaryDirectory() as tmpdir:
            tiffs, log = _session(Path(tmpdir), aux_b1=[18.2, 25.2])
            tables = build_recorded_stimulus_timing(tiffs, log, **PREPROC)
        stim = tables["stimuli"]
        # B1 starts at trace frame 20; volume v of B1 is centred at 15.2 + 0.5 v s.
        np.testing.assert_allclose(stim["onset_trace_frame"], [26.0, 40.0], atol=1e-6)
        np.testing.assert_allclose(stim["end_trace_frame"], [30.0, 44.0], atol=1e-3)
        self.assertEqual(tables["blocks"]["first_trace_frame"].tolist(), [0, 20])

        context = {"df_evt_full": log, "recorded_stimulus_timing": tables, "session_label": "r1"}
        mapped = map_stimulus_context_to_trace_grid(context, n_frames=60, fps=2.0, onset_delay_sec=1.0)
        np.testing.assert_allclose(mapped["df_stim"]["start"], [13.0, 20.0], atol=1e-6)
        self.assertEqual(set(mapped["df_stim"]["trace_grid_timing_source"]), {"scanimage_recorded"})
        prestim = mapped["df_evt"].set_index("event")["time"]
        self.assertAlmostEqual(prestim["B1_prestim0_pause"], 11.0, places=3)

    def test_mismatched_aux_and_log_trials_raise(self) -> None:
        with TemporaryDirectory() as tmpdir:
            tiffs, log = _session(Path(tmpdir), aux_b1=[18.2])
            with self.assertRaisesRegex(RuntimeError, "1 aux onsets but 2 logged stimuli"):
                build_recorded_stimulus_timing(tiffs, log, **PREPROC)

    def test_trace_length_must_match_recorded_volumes(self) -> None:
        with TemporaryDirectory() as tmpdir:
            tiffs, log = _session(Path(tmpdir), aux_b1=[18.2, 25.2])
            tables = build_recorded_stimulus_timing(tiffs, log, **PREPROC)
        context = {"df_evt_full": log, "recorded_stimulus_timing": tables, "session_label": "r1"}
        with self.assertRaisesRegex(RuntimeError, "61 frames but recorded timing has 60 volumes"):
            map_stimulus_context_to_trace_grid(context, n_frames=61, fps=2.0, onset_delay_sec=1.0)

    def test_tables_from_a_different_log_are_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            tiffs, log = _session(Path(tmpdir), aux_b1=[18.2, 25.2])
            tables = build_recorded_stimulus_timing(tiffs, log, **PREPROC)
        shifted = log.copy()
        shifted.loc[shifted["event"] == "B1_stim0_LAB_trajectory", "time"] += 1.0
        context = {"df_evt_full": shifted, "recorded_stimulus_timing": tables, "session_label": "r1"}
        with self.assertRaisesRegex(RuntimeError, "disagree with recorded aux onsets"):
            map_stimulus_context_to_trace_grid(context, n_frames=60, fps=2.0, onset_delay_sec=1.0)

    def test_fit_must_anchor_logged_block_start_just_after_trigger(self) -> None:
        # Same trial intervals, but the logged B1_start is 5 s earlier than the trials
        # imply: the interval fit alone would accept it; the block-start anchor must not.
        with TemporaryDirectory() as tmpdir:
            tiffs, log = _session(Path(tmpdir), aux_b1=[18.2, 25.2])
            log.loc[log["event"] == "B1_start", "time"] -= 5.0
            with self.assertRaisesRegex(RuntimeError, "after the acquisition trigger"):
                build_recorded_stimulus_timing(tiffs, log, **PREPROC)

    def test_incomplete_timing_tables_raise(self) -> None:
        with TemporaryDirectory() as tmpdir:
            paths = recorded_timing_paths(tmpdir, "fish", "r1")
            paths["stimuli"].parent.mkdir(parents=True)
            paths["stimuli"].write_text("block\n")
            with self.assertRaisesRegex(FileNotFoundError, "incomplete recorded timing"):
                load_recorded_stimulus_timing(tmpdir, "fish", "r1")
            paths["stimuli"].unlink()
            self.assertIsNone(load_recorded_stimulus_timing(tmpdir, "fish", "r1"))

    def test_disk_tables_require_hashes_and_unchanged_log_and_preprocessing(self) -> None:
        import hashlib

        sha = lambda path: hashlib.sha256(Path(path).read_bytes()).hexdigest()  # noqa: E731
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            tiffs, log = _session(root, aux_b1=[18.2, 25.2])
            tables = build_recorded_stimulus_timing(tiffs, log, **PREPROC)
            log_path, preproc = root / "log.csv", root / "preprocessing_metadata.json"
            log.rename(columns={"time": "timestamp"}).to_csv(log_path, index=False)
            preproc.write_text('{"remove_first_frame": true}')
            context = {"df_evt_full": log, "log_path": log_path, "recorded_stimulus_timing": tables, "session_label": "r1"}

            tables["provenance"] = {"experiment_log_sha256": sha(log_path)}
            with self.assertRaisesRegex(RuntimeError, "predates hashed provenance"):
                map_stimulus_context_to_trace_grid(context, n_frames=60, fps=2.0, onset_delay_sec=1.0)

            tables["provenance"] = {"experiment_log_sha256": sha(log_path), "preprocessing_metadata": str(preproc),
                                    "preprocessing_metadata_sha256": sha(preproc)}
            map_stimulus_context_to_trace_grid(context, n_frames=60, fps=2.0, onset_delay_sec=1.0)

            # A changed pause (onsets untouched) is caught by the log hash.
            edited = log.rename(columns={"time": "timestamp"})
            edited.loc[edited["event"] == "B1_poststim0_pause", "timestamp"] += 1.0
            edited.to_csv(log_path, index=False)
            with self.assertRaisesRegex(RuntimeError, "is not the log"):
                map_stimulus_context_to_trace_grid(context, n_frames=60, fps=2.0, onset_delay_sec=1.0)
            log.rename(columns={"time": "timestamp"}).to_csv(log_path, index=False)

            # The session's current preprocessing metadata is what must match, not the
            # extraction-time path: an altered current copy fails even if the original is intact.
            current = root / "current_preprocessing_metadata.json"
            current.write_text('{"remove_first_frame": false}')
            with self.assertRaisesRegex(RuntimeError, "preprocessing metadata"):
                map_stimulus_context_to_trace_grid({**context, "preprocessing_metadata": current}, n_frames=60, fps=2.0, onset_delay_sec=1.0)
            current.write_text(preproc.read_text())  # relocated, same content: accepted
            map_stimulus_context_to_trace_grid({**context, "preprocessing_metadata": current}, n_frames=60, fps=2.0, onset_delay_sec=1.0)

            # Same-length preprocessing change (frame averaging) is caught by its hash.
            preproc.write_text('{"remove_first_frame": false}')
            with self.assertRaisesRegex(RuntimeError, "preprocessing metadata"):
                map_stimulus_context_to_trace_grid(context, n_frames=60, fps=2.0, onset_delay_sec=1.0)


if __name__ == "__main__":
    unittest.main()
