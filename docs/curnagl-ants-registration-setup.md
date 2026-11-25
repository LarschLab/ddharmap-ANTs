# ANTs Registration on Curnagl: Setup and Workflow

This guide covers how to:

1. Copy (stage) registration inputs from your Mac to the UNIL Curnagl cluster.
2. Run ANTs registrations there as Slurm jobs.
3. Monitor the jobs and copy (retrieve) the results back.

It covers two kinds of registration:

| Workflow | Moving image | Fixed image | Where results go |
|---|---|---|---|
| **A. DAPI → average DAPI** | `<subject>_DAPI_740nm_preprocessed.nrrd` | Lab average DAPI reference (`average_dapi_jl.tif`) | `subjects/<subject>/reg_to_avgDAPI/<run stamp>/` |
| **B. Cross-fish 2P anatomy** | One fish's in vivo 2P anatomy | Another fish's in vivo 2P anatomy (no atlas) | Fish folder `02_reg/09_2pa-2pa_<fixed fish>/` |

Throughout, replace:

- `<you>`: your UNIL / DCSR username.
- `<you@unil.ch>`: your email address, used for Slurm notifications.

---

## 0. What you need

- A **DCSR account** with access to Curnagl, and membership of the `jlarsch` project so you can reach the lab NAS from the cluster.
- The UNIL network, or the UNIL VPN when you are off campus.
- On your Mac: `bash`, `ssh`, `tar`, and Python 3 with `numpy` and `pynrrd` (`pip install numpy pynrrd`). You only need the Python packages for Workflow B.
- The registration wrapper **`ants_toRef.sh`**, which you get from Danin (see §1.4).

---

## 1. One-time setup

### 1.1 SSH key and alias

On your Mac:

```bash
ssh-keygen -t ed25519 -f ~/.ssh/id_dcsr_cluster -C "curnagl"
```

```bash
ssh-copy-id -i ~/.ssh/id_dcsr_cluster.pub <you>@curnagl.dcsr.unil.ch
```

Add this to `~/.ssh/config`. The rest of this guide uses the alias `curnagl`:

```text
Host curnagl
  HostName curnagl.dcsr.unil.ch
  User <you>
  IdentityFile ~/.ssh/id_dcsr_cluster
  IdentitiesOnly yes
  ServerAliveInterval 60
```

Test it:

```bash
ssh curnagl 'hostname && echo SCRATCH_OK && ls -d /scratch/$USER'
```

### 1.2 Build ANTs on Curnagl (≈1–2 h, once)

The wrapper looks for ANTs at `$HOME/ANTs/antsInstallExample/install/bin`. That is the layout created by the official ANTs build script. Run the build in a compute job, not on the login node:

```bash
ssh curnagl
```

```bash
mkdir -p ~/ANTs && cd ~/ANTs && git clone https://github.com/cookpa/antsInstallExample.git && cd antsInstallExample
```

```bash
module load gcc cmake
```

```bash
sbatch -p cpu -c 8 --mem=16G -t 04:00:00 --wrap="module load gcc cmake && cd $HOME/ANTs/antsInstallExample && bash installANTs.sh"
```

When the job is done, check the install:

```bash
ssh curnagl 'test -x "$HOME/ANTs/antsInstallExample/install/bin/antsRegistration" && echo ANTS_OK && $HOME/ANTs/antsInstallExample/install/bin/antsRegistration --version'
```

The memory numbers in this guide were measured with ANTs 2.6.2. If you install ANTs somewhere else, `export ANTSPATH=/path/to/bin` before you run the wrapper.

### 1.3 Scratch folder layout

Everything runs under your scratch space. Create the folders once:

```bash
ssh curnagl 'mkdir -p /scratch/$USER/experiments/{subjects,_scripts,_manifests,_jobs} /scratch/$USER/refBrains'
```

The finished layout on Curnagl looks like this:

```text
/scratch/<you>/
├── refBrains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif     (DAPI reference)
└── experiments/
    ├── _scripts/ants_toRef.sh
    ├── _manifests/<manifest>.csv
    ├── _jobs/                       (generated job scripts, resolved manifests, .out/.err logs)
    └── subjects/<subject>/
        ├── raw/DAPI/<subject>_DAPI_740nm_preprocessed.nrrd          (Workflow A input)
        ├── raw/2pA/<fish>_anatomy_2P_GCaMP.nrrd                     (Workflow B input)
        ├── reg_to_avgDAPI/<YYYYmmdd_HHMMSS>/                        (Workflow A output)
        └── reg/2pA_to_2pA/<YYYYmmdd_HHMMSS>/                        (Workflow B output)
```

`/scratch` is **not backed up**, and old files there may be purged. Treat it as a working area only, and always bring accepted results back to the fish folder.

### 1.4 The wrapper `ants_toRef.sh`

Get the current `ants_toRef.sh` from Danin, together with its git commit hash. Use the version that has `--mem=auto` support and the `dapi` / `avg_dapi` roles. Save it locally (for example to `~/curnagl/ants_toRef.sh`) and check that it parses:

```bash
bash -n ~/curnagl/ants_toRef.sh && echo SYNTAX_OK
```

**Two defaults inside the wrapper must not be left as they are.** Both can be overridden with environment variables, so you don't need to edit the file. Just export these every time you run it (as the commands below do):

| Variable | Why |
|---|---|
| `MAIL_USER=<you@unil.ch>` | Otherwise Slurm sends job emails to Danin. |
| `REF_AVG_DAPI=/scratch/<you>/refBrains/...` | Its default points at Danin's scratch. |

What the wrapper does:

- It reads a CSV manifest.
- It asks which partition to use. `test` runs each row interactively on the login node with 1 CPU, 8 GB and up to 30 min. Any other name submits one Slurm job per manifest row.
- It writes timestamped outputs.
- Supported flags: `--dry-run` / `-n` and `--mem=<auto|NNG>`. **Unknown flags are silently ignored**, so check your spelling.

The registration profile is the same for every row:

- Centre-of-mass initialisation.
- Rigid, then Affine, with MI.
- `SyN[0.25,6,0.1]` with CC radius 4.
- Histogram matching, 5th–95th percentile winsorisation, and WelchWindowedSinc interpolation.

There are no options for masks or a different profile.

### 1.5 Helper scripts (save these on your Mac)

Save the three scripts below into `~/curnagl/`.

<details><summary><code>make_dapi_manifest.py</code>: Workflow A manifest</summary>

```python
#!/usr/bin/env python3
"""Create an ants_toRef.sh DAPI-to-average-DAPI manifest from preprocessed folders."""

from __future__ import annotations

import argparse
import csv
import getpass
from pathlib import Path

USER = getpass.getuser()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_root", type=Path, help="Directory containing *_preprocessed folders")
    parser.add_argument("manifest", type=Path, help="Output manifest CSV path")
    parser.add_argument("--scratch", default=f"/scratch/{USER}", help="Remote scratch root (set if your cluster username differs)")
    parser.add_argument("--reference", default=None, help="Remote average DAPI reference path")
    parser.add_argument("--expected", type=int, default=None, help="Fail unless this many DAPI files are found")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    reference = args.reference or f"{args.scratch}/refBrains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif"
    dapi_files = sorted(args.input_root.glob("*_preprocessed/*DAPI_740nm_preprocessed.nrrd"))
    if args.expected is not None and len(dapi_files) != args.expected:
        raise SystemExit(f"expected {args.expected} DAPI files, found {len(dapi_files)}")

    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    with args.manifest.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["moving_fish_id", "moving_role", "fixed_fish", "fixed_role", "mov_override", "fix_override"])
        for src in dapi_files:
            subject = src.parent.name.removesuffix("_preprocessed")
            remote = f"{args.scratch}/experiments/subjects/{subject}/raw/DAPI/{src.name}"
            writer.writerow([subject, "dapi", "", "avg_dapi", remote, reference])

    print(f"wrote {len(dapi_files)} rows to {args.manifest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```
</details>

<details><summary><code>make_2pa_manifest.py</code>: Workflow B manifest + staging list</summary>

```python
#!/usr/bin/env python3
"""Create an ants_toRef.sh manifest for cross-fish in vivo 2P anatomy registration (role anatomy_2p on both sides).

Reads <fish_root>/<fish>/02_reg/00_preprocessing/2p_anatomy/<fish>_anatomy_2P_GCaMP.nrrd for the fixed and every moving
fish, prints size, spacing, sidecar orientation flags and md5 for the run ledger, and writes the manifest plus a
staging list (local path -> scratch-relative path). Read-only on the inputs.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path

import numpy as np
import nrrd


def anatomy_path(root: Path, fish: str) -> Path:
    return root / fish / "02_reg/00_preprocessing/2p_anatomy" / f"{fish}_anatomy_2P_GCaMP.nrrd"


def md5(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 24), b""):
            h.update(block)
    return h.hexdigest()


def describe(path: Path) -> dict:
    header = nrrd.read_header(str(path))
    sidecar = path.with_name(path.name + ".json")
    if not sidecar.exists():
        raise SystemExit(f"missing sidecar (orientation provenance): {sidecar}")
    meta = json.loads(sidecar.read_text())
    orient = {k: v for k, v in meta.items() if any(s in k.lower() for s in ("flip", "rot", "orient", "polarity"))}
    dirs = header.get("space directions")
    spacing = ([float(np.linalg.norm(d)) for d in dirs] if dirs is not None
               else np.asarray(header["spacings"], float).tolist())
    return {"path": str(path), "sizes": list(map(int, header["sizes"])), "type": header["type"],
            "spacing_um": spacing, "sidecar_orientation": orient, "md5": md5(path)}


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("fish_root", type=Path, help="Folder holding the fish folders")
    p.add_argument("manifest", type=Path, help="Output manifest CSV")
    p.add_argument("--fixed", required=True, help="Reference fish id")
    p.add_argument("--moving", nargs="+", required=True, help="Moving fish ids")
    args = p.parse_args()

    moving = list(dict.fromkeys(m for m in args.moving if m != args.fixed))
    if not moving:
        raise SystemExit("no moving fish left after removing the fixed fish and duplicates")
    fishes = [args.fixed] + moving
    info = {}
    for fish in fishes:
        path = anatomy_path(args.fish_root, fish)
        if not path.exists():
            raise SystemExit(f"missing anatomy for {fish}: {path}")
        info[fish] = describe(path)
        print(json.dumps({fish: info[fish]}))

    for out in (args.manifest, args.manifest.with_suffix(".staging.tsv"), args.manifest.with_suffix(".inputs.json")):
        if out.exists():
            raise SystemExit(f"refusing to overwrite {out}")
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    with args.manifest.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["moving_fish_id", "moving_role", "fixed_fish", "fixed_role", "mov_override", "fix_override"])
        for fish in fishes[1:]:
            w.writerow([fish, "anatomy_2p", args.fixed, "anatomy_2p", "", ""])
    staging = args.manifest.with_suffix(".staging.tsv")
    with staging.open("w") as f:
        for fish in fishes:
            f.write(f"{info[fish]['path']}\texperiments/subjects/{fish}/raw/2pA/{fish}_anatomy_2P_GCaMP.nrrd\n")
    (args.manifest.with_suffix(".inputs.json")).write_text(json.dumps(info, indent=1))
    print(f"wrote {len(fishes) - 1} rows to {args.manifest}; staging list {staging}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```
</details>

<details><summary><code>list_timestamp_pull_paths.py</code>: output paths for one run (Workflow A)</summary>

```python
#!/usr/bin/env python3
"""List subject/reg_to_avgDAPI/<timestamp> paths to pass to remote tar."""

import argparse
import csv
from pathlib import Path


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("manifest", type=Path, help="Manifest CSV used for registration")
    p.add_argument("timestamp", help="Run timestamp, e.g. 20260525_182803")
    args = p.parse_args()
    with args.manifest.open(newline="") as f:
        for row in csv.DictReader(f):
            if row.get("moving_fish_id"):
                print(f"{row['moving_fish_id']}/reg_to_avgDAPI/{args.timestamp}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```
</details>

### 1.6 Run ledger

Keep one Markdown file, for example `~/registration_runs.md`, as the lasting record of every registration you submit. Write one section per request. Edit an existing section only to update its status; never rewrite history. Template:

```markdown
## 2026-11-12 — DAPI batch 3 (12 fish)
- input root: /Volumes/.../preprocessed
- manifest (local / remote): ~/curnagl/manifests/dapi_batch3.csv / /scratch/<you>/experiments/_manifests/dapi_batch3.csv
- rows: 12
- wrapper commit: <hash> (dirty: yes/no)
- dry-run stamp: 20261112_101500 — OK 12 / non-OK 0
- run stamp: 20261112_103000 — job IDs: 1234567–1234578
- job script: /scratch/<you>/experiments/_jobs/ants_to_avg2p_20261112_103000.sh
- output root: /scratch/<you>/experiments/subjects/*/reg_to_avgDAPI/20261112_103000
- status: RUNNING — last checked 2026-11-12 14:00 — COMPLETED 8 / RUNNING 4
- peak RAM (seff): 27 GiB
- retrieval: pending → pulled to <local path>, counts verified 12/12
```

If you lose track of a run, rebuild its state from the ledger first. Then check that state against `sacct` and the output folders on scratch.

---

## 2. Common pieces (both workflows)

### 2.1 Manifest format

The manifest is a CSV file. Its header must be exactly this (the wrapper only skips the header when the first field is `moving_fish_id`):

```csv
moving_fish_id,moving_role,fixed_fish,fixed_role,mov_override,fix_override
```

The roles the wrapper understands are:

- `dapi`
- `avg_dapi`
- `anatomy_2p`
- `avg_2p`
- `confocal_r1`, `confocal_r2`, … (round 1 is read from `raw/Rbest/`; later rounds from `raw/Rn/`)

The `*_override` columns hold explicit paths. Leave them empty to let the wrapper find the file from the scratch layout.

**An empty `fixed_fish` means "same fish as the moving fish".** For cross-fish rows, always fill it in.

### 2.2 Staging: copy inputs to scratch

Stage files by building a temporary tree of symlinks that mirrors the scratch layout, then streaming it with `tar`. `-h` follows the symlinks, so the real files are sent. Only stage what the manifest needs.

```bash
stage=$(mktemp -d)
# ... create symlinks inside $stage (examples in sections 3 and 4) ...
tar -chf - -C "$stage" . | ssh curnagl 'tar -xf - -C /scratch/$USER'
rm -rf "$stage"
```

### 2.3 Slurm safety check: run before every real submission

If either command below hangs or fails, the Slurm controller is unreachable. **Do not submit.**

```bash
ssh curnagl 'timeout 20 squeue -u $USER && timeout 20 sbatch --test-only -p cpu -N 1 -n 1 -c 1 --mem=1G -t 00:01:00 --wrap=true'
```

### 2.4 Memory sizing

Jobs that use more memory than their `--mem` request are killed. With `--mem=auto`, the wrapper sizes each row on its own:

- It reads the larger of the fixed and moving voxel counts.
- It assumes about 0.3 GiB of peak memory per million voxels, then multiplies by 1.5.
- It rounds up to the next of 32, 48, 64, 96, 128, 192, 256 or 384 GB.
- It prints `Row N: … -> --mem=XG` for each row.

It can only read sizes from NRRD and NIfTI headers. **The average DAPI reference is a `.tif`, so `--mem=auto` falls back to 256G for every DAPI row.** For 750-px DAPI stacks, pass `--mem=48G` instead.

Never request less than the lowest safe request for the matching job type below:

| Job type | Highest peak seen | Lowest safe request |
|---|---|---|
| 2P / ex vivo → 2P anatomy (750 px) | 14.5 GiB | 32G |
| DAPI → average DAPI (750 px) | 27.6 GiB | 48G |
| Same-fish confocal (1500–1750 px) | 85 GiB | 128G |
| Multi-fish / large stacks | 125 GiB | 192G |

Peak memory does not depend on the thread count. Keep `CPUS=48`. After a run, check the peak with `seff <jobid>` and record it in the ledger.

### 2.5 Monitoring

Check job states:

```bash
ssh curnagl 'sacct -j <id1>,<id2>,... --format=JobID,State,ExitCode,Elapsed,MaxRSS,JobName%80 -n'
```

See your running and queued jobs:

```bash
ssh curnagl 'squeue -u $USER'
```

Each row's logs are in `/scratch/<you>/experiments/_jobs/ants_to_avg2p_<stamp>_r<N>.{out,err}`. The ANTs log is in `<run dir>/logs/`. After each check, update the ledger: last-checked time, number of jobs in each Slurm state, and number of completed outputs.

---

## 3. Workflow A: DAPI → average DAPI

### A1. Check local inputs

There must be exactly one `*DAPI_740nm_preprocessed.nrrd` per `<subject>_preprocessed` folder:

```bash
INPUT_ROOT=/path/to/preprocessed
find "$INPUT_ROOT" -mindepth 2 -maxdepth 2 -type f -name '*DAPI_740nm_preprocessed.nrrd' | sort | tee /dev/stderr | wc -l
```

### A2. Build the manifest

```bash
python3 ~/curnagl/make_dapi_manifest.py "$INPUT_ROOT" ~/curnagl/manifests/dapi_batch1.csv --scratch /scratch/<you> --expected <N>
```

Each row has the form `subject,dapi,,avg_dapi,<scratch DAPI path>,<scratch reference path>`. The subject ID is the folder name with `_preprocessed` removed. Only stage marker channels if you also want to transform those channels.

### A3. Stage

The reference is on the lab NAS. On the Mac it is under `/Volumes/jlarsch/default/D2c/03_Common_Use/reference brains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif`.

```bash
MANIFEST=~/curnagl/manifests/dapi_batch1.csv
REF_LOCAL="/Volumes/jlarsch/default/D2c/03_Common_Use/reference brains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif"
stage=$(mktemp -d)
mkdir -p "$stage/experiments/_scripts" "$stage/experiments/_manifests" "$stage/refBrains/ref_03_LB_Merrheim_dapi_19dpf"
ln -s ~/curnagl/ants_toRef.sh "$stage/experiments/_scripts/ants_toRef.sh"
ln -s "$MANIFEST" "$stage/experiments/_manifests/$(basename "$MANIFEST")"
ln -s "$REF_LOCAL" "$stage/refBrains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif"
for f in "$INPUT_ROOT"/*_preprocessed/*DAPI_740nm_preprocessed.nrrd; do
  s=$(basename "$(dirname "$f")"); s=${s%_preprocessed}
  mkdir -p "$stage/experiments/subjects/$s/raw/DAPI"
  ln -s "$f" "$stage/experiments/subjects/$s/raw/DAPI/$(basename "$f")"
done
tar -chf - -C "$stage" . | ssh curnagl 'tar -xf - -C /scratch/$USER && chmod +x /scratch/$USER/experiments/_scripts/ants_toRef.sh'
rm -rf "$stage"
```

If the NAS is slow on your Mac, the reference can be copied on the cluster side instead. Curnagl sees the NAS at `/nas/FAC/FBM/CIG/jlarsch/default/...`:

```bash
ssh curnagl 'cp "/nas/FAC/FBM/CIG/jlarsch/default/D2c/03_Common_Use/reference brains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif" /scratch/$USER/refBrains/ref_03_LB_Merrheim_dapi_19dpf/'
```

### A4. Dry-run on the `test` partition (required)

```bash
ssh curnagl '
  set -euo pipefail
  export SCRATCH=/scratch/$USER
  export MANIFEST_CSV=$SCRATCH/experiments/_manifests/dapi_batch1.csv
  export REF_AVG_DAPI=$SCRATCH/refBrains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif
  printf "test\n" | $SCRATCH/experiments/_scripts/ants_toRef.sh --dry-run
'
```

Note the dry-run stamp it prints (`ants_to_avg2p_<stamp>.sh`). Every row must resolve to `OK`. Each row writes its own `manifest_resolved_row<N>_<time>_local.csv`, and that time can be a few seconds later than the stamp. So select the files by "newer than the job script" rather than by the stamp. This prints the OK count, then the non-OK count; they must be N and 0:

```bash
ssh curnagl 'cd /scratch/$USER/experiments/_jobs && find . -name "manifest_resolved_row*_local.csv" -newer ants_to_avg2p_<dryrun-stamp>.sh -exec awk -F, '\''FNR>1{ if($9=="OK") ok++; else bad++ } END{print "OK", ok+0, "non-OK", bad+0}'\'' {} +'
```

Write the dry-run stamp and the OK / non-OK counts in the ledger. The dry-run creates empty output folders, so **delete them before the real run**:

```bash
ssh curnagl 'rm -rf /scratch/$USER/experiments/subjects/*/reg_to_avgDAPI/<dryrun-stamp>'
```

### A5. Submit

First run the Slurm safety check (§2.3). Then submit:

```bash
ssh curnagl '
  set -euo pipefail
  export SCRATCH=/scratch/$USER
  export MANIFEST_CSV=$SCRATCH/experiments/_manifests/dapi_batch1.csv
  export REF_AVG_DAPI=$SCRATCH/refBrains/ref_03_LB_Merrheim_dapi_19dpf/average_dapi_jl.tif
  export MAIL_USER=<you@unil.ch>
  export CPUS=48
  printf "cpu\n" | $SCRATCH/experiments/_scripts/ants_toRef.sh --mem=48G
'
```

Straight away, copy these into the ledger: the job IDs (`Submitted batch job …`), the run stamp, and the job-script path `/scratch/<you>/experiments/_jobs/ants_to_avg2p_<run-stamp>.sh`.

A 750-px DAPI stack takes a few hours. The wall-time limit is 24 h.

### A6. Retrieve

Pull only the folders for this run stamp:

```bash
MANIFEST=~/curnagl/manifests/dapi_batch1.csv; STAMP=<run-stamp>; DEST=~/dataProcessing/brainMapping_registered
mkdir -p "$DEST"
paths=$(python3 ~/curnagl/list_timestamp_pull_paths.py "$MANIFEST" "$STAMP" | tr '\n' ' ')
ssh curnagl "cd /scratch/\$USER/experiments/subjects && tar -cf - $paths" | tar -xf - -C "$DEST"
```

Verify: each of the counts below must equal N.

```bash
for f in DAPI_in_avgDAPI.nrrd DAPI_to_avgDAPI__aligned.nrrd DAPI_to_avgDAPI_0GenericAffine.mat \
         DAPI_to_avgDAPI_1Warp.nii.gz DAPI_to_avgDAPI_1InverseWarp.nii.gz logs/DAPI_to_avgDAPI.log; do
  printf '%-40s %s\n' "$f" "$(find "$DEST" -path "*/reg_to_avgDAPI/$STAMP/$f" -type f | wc -l)"
done
```

Write the retrieval status and counts in the ledger. Check a few results by eye before you accept the batch.

---

## 4. Workflow B: Cross-fish in vivo 2P anatomy → 2P anatomy

Use this workflow to register one fish's in vivo 2P anatomy onto another fish's, with no atlas. Infrastructure, ledger, safety check and monitoring are the same as for Workflow A.

### B1. Inputs and pilot

- Each fish needs `<fish folder>/02_reg/00_preprocessing/2p_anatomy/<fish>_anatomy_2P_GCaMP.nrrd`, which must be registration-ready uint8. It also needs the `.nrrd.json` sidecar next to it.
- Before staging, check the header and sidecar of every stack: spacing, size, orientation flags (`flipX`, `rot180`, …) and md5. Orientation often differs between fish.
- **Run a pilot first.** Register two moving fish, one easy and one hard. Check them by eye (§B6). Only then run the rest.

### B2. Manifest and staging list

```bash
FISH_ROOT=/Volumes/jlarsch/default/D2c/07_Data/<owner>/Microscopy
python3 ~/curnagl/make_2pa_manifest.py "$FISH_ROOT" ~/curnagl/manifests/2pa_to_<FIXED>.csv \
  --fixed <FIXED> --moving <FISH1> <FISH2>
```

This writes three files:

- `2pa_to_<FIXED>.csv`, the manifest. Each row has the form `FISH1,anatomy_2p,FIXED,anatomy_2p,,`.
- `.staging.tsv`, the staging list (local path → scratch path).
- `.inputs.json`, which records size, spacing, orientation and md5 for the ledger.

The script refuses to overwrite existing files.

### B3. Stage

Stage the fixed fish and every moving fish, plus the wrapper and the manifest:

```bash
MANIFEST=~/curnagl/manifests/2pa_to_<FIXED>.csv
stage=$(mktemp -d)
mkdir -p "$stage/experiments/_scripts" "$stage/experiments/_manifests"
ln -s ~/curnagl/ants_toRef.sh "$stage/experiments/_scripts/ants_toRef.sh"
ln -s "$MANIFEST" "$stage/experiments/_manifests/$(basename "$MANIFEST")"
while IFS=$'\t' read -r src rel; do
  mkdir -p "$stage/$(dirname "$rel")"; ln -s "$src" "$stage/$rel"
done < "${MANIFEST%.csv}.staging.tsv"
tar -chf - -C "$stage" . | ssh curnagl 'tar -xf - -C /scratch/$USER && chmod +x /scratch/$USER/experiments/_scripts/ants_toRef.sh'
rm -rf "$stage"
```

Write the wrapper's commit hash in the ledger, and note whether you changed it locally.

### B4. Dry-run, then submit

These steps are the same as A4 and A5, with two differences: there is no `REF_AVG_DAPI`, and `--mem=auto` works here because both inputs are NRRD. A 750×750×~75 stack selects 32G.

Dry-run:

```bash
ssh curnagl '
  set -euo pipefail
  export SCRATCH=/scratch/$USER
  export MANIFEST_CSV=$SCRATCH/experiments/_manifests/2pa_to_<FIXED>.csv
  printf "test\n" | $SCRATCH/experiments/_scripts/ants_toRef.sh --dry-run
'
```

Check OK / non-OK counts as in A4. Then delete the dry-run folders:

```bash
ssh curnagl 'rm -rf /scratch/$USER/experiments/subjects/*/reg/2pA_to_2pA/<dryrun-stamp>'
```

Run the Slurm safety check (§2.3), then submit:

```bash
ssh curnagl '
  set -euo pipefail
  export SCRATCH=/scratch/$USER
  export MANIFEST_CSV=$SCRATCH/experiments/_manifests/2pa_to_<FIXED>.csv
  export MAIL_USER=<you@unil.ch>
  export CPUS=48
  printf "cpu\n" | $SCRATCH/experiments/_scripts/ants_toRef.sh --mem=auto
'
```

The outputs for each moving fish are written to `subjects/<moving>/reg/2pA_to_2pA/<RUN_STAMP>/`:

```text
2pA_to_2pA_<FIXED>_0GenericAffine.mat
2pA_to_2pA_<FIXED>_1Warp.nii.gz
2pA_to_2pA_<FIXED>_1InverseWarp.nii.gz
2pA_to_2pA_<FIXED>__aligned.nrrd        (note the double underscore)
logs/main.log
```

### B5. Retrieve and file into the fish folder

Pull each moving fish's run-stamp folder:

```bash
STAMP=<run-stamp>; WORKDIR=~/curnagl/retrieved; mkdir -p "$WORKDIR"
ssh curnagl "cd /scratch/\$USER/experiments/subjects && tar -cf - <FISH1>/reg/2pA_to_2pA/$STAMP <FISH2>/reg/2pA_to_2pA/$STAMP" | tar -xf - -C "$WORKDIR"
```

Before writing anything into the lab NAS fish folder, agree with the fish's owner which copy is the destination, and never overwrite existing files there. Then copy each moving fish's files into `<moving fish>/02_reg/09_2pa-2pa_<FIXED>/`, renaming them:

| Cluster file | Fish-folder file |
|---|---|
| `2pA_to_2pA_<FIXED>_0GenericAffine.mat` | `transMatrices/<fish>_2p_GCaMP_to_<FIXED>_2p_0GenericAffine.mat` |
| `2pA_to_2pA_<FIXED>_1Warp.nii.gz` | `transMatrices/<fish>_2p_GCaMP_to_<FIXED>_2p_1Warp.nii.gz` |
| `2pA_to_2pA_<FIXED>_1InverseWarp.nii.gz` | `transMatrices/<fish>_2p_GCaMP_to_<FIXED>_2p_1InverseWarp.nii.gz` |
| `2pA_to_2pA_<FIXED>__aligned.nrrd` | `aligned/<fish>_2p_GCaMP_in_<FIXED>_2p.nrrd` |
| `logs/main.log` | `logs/<fish>_2p_GCaMP_to_<FIXED>_2p.log` |

Also write `registration_manifest.json` next to these folders. It should record:

- Moving and fixed paths and their md5.
- The sidecar orientation flags.
- The wrapper commit, and whether it had local changes.
- The registration parameters.
- The run stamp, job ID and retrieval date.
- `"qc_status": "pending"`.

Check that the aligned stack has the same size and spacing as the fixed stack. Update the ledger.

### B6. Visual check before acceptance

Do not accept a registration until you have checked it by eye:

- Look at **single planes, not projections**: the aligned moving stack over the fixed stack, at the fixed fish's functional-plane depths, plus orthogonal views. Label the rows and columns of every tiled figure.
- Check left/right with an asymmetric landmark.
- Where landmarks can be placed, report landmark error in µm. Also report coverage: how much of the moving tissue falls outside the fixed field of view.
- Fields of view or depths that differ a lot may need masks or a different profile, and the wrapper offers neither. Judge from the pilot.

Set `qc_status` to `accepted` only after this review.

---

## 5. Lab fish-folder layout (where results belong)

The lab microscopy root is at these paths:

- Mac: `/Volumes/jlarsch/default/D2c/07_Data/<owner>/Microscopy/<fish>/`
- Curnagl: `/nas/FAC/FBM/CIG/jlarsch/default/D2c/07_Data/<owner>/Microscopy/<fish>/`

Main folders:

- `01_raw/`: acquisition files. Never modified.
- `02_reg/00_preprocessing/`: registration-ready inputs (`2p_anatomy/`, `rbest/`, `rn/`).
- `02_reg/NN_<moving>-<fixed>/{transMatrices,aligned,logs}`: one folder per registration. The ones relevant here:

  | Folder | Registration |
  |---|---|
  | `01_rbest-2p` | Best HCR round → in vivo 2P |
  | `03_rbest-exvivo` + `04_exvivo-2p` | Bridge route via the ex vivo 2P stack |
  | `08_2pa-ref` | In vivo 2P → atlas |
  | `09_2pa-2pa_<fixed fish>` | Cross-fish 2P → 2P |

- `03_analysis/`, `04_plots/`: analyses and figures.

Scratch on Curnagl and local `dataProcessing` folders are working locations only. Record the full path of every place a result was written, and move accepted results into the fish folder.

---

## 6. Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `ERROR: SCRATCH env not set.` | You forgot `export SCRATCH=/scratch/$USER` in the ssh command. |
| `Manifest: NOT FOUND` and it asks for fish IDs | `MANIFEST_CSV` path is wrong. Press Ctrl-C; don't type fish IDs. |
| Resolved row says `ERROR_MOVING` / `ERROR_FIXED` | File not staged at the path the role expects (§1.3), or the subject ID doesn't match the folder name. |
| First data row ignored | The header's first field isn't exactly `moving_fish_id`, or the file has a BOM or CRLF line endings (the wrapper handles BOM and CRLF; check the header). |
| Cross-fish row registered to itself | `fixed_fish` column left empty. |
| Job `OUT_OF_MEMORY` | Raise `--mem` to the next tier and resubmit only that row. Write the peak in the ledger. |
| `--mem=auto` gives 256G | One of the inputs is a `.tif`, which can't be sized. Pass `--mem=NNG` explicitly. |
| `squeue` / `sbatch --test-only` hangs | Slurm controller is down. Wait; don't submit. |
| Emails go to the wrong person | `MAIL_USER` not exported. |
| Option seems to have no effect | The wrapper silently ignores unknown flags. Check the spelling (`--dry-run`, `--mem=…`). |
