"""Extract ScanImage-recorded stimulus timing for every imaging session of one fish.

Writes <fish>/03_analysis/functional/stimulus_timing/<fish>_<session>_recorded_stimulus_timing_*.
Response scoring uses these tables instead of the planned schedule.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from codeants_2pf_hcr.stimulus_timing import write_recorded_stimulus_timing


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fish-id", required=True)
    parser.add_argument("--fish-dir", required=True, type=Path)
    parser.add_argument("--raw-functional-dir", type=Path, help="raw ScanImage TIFF folder (default <fish>/01_raw/2p/functional)")
    parser.add_argument("--overwrite", action="store_true", help="replace existing timing tables")
    args = parser.parse_args()
    print(json.dumps(write_recorded_stimulus_timing(
        args.fish_dir, args.fish_id, raw_functional_dir=args.raw_functional_dir, overwrite=args.overwrite
    ), indent=2))


if __name__ == "__main__":
    main()
