# Fish Folder Layout

Every fish has one folder in the lab microscopy root:

- Mac: `/Volumes/jlarsch/default/D2c/07_Data/Danin/Microscopy/<fish>/`
- Curnagl: `/nas/FAC/FBM/CIG/jlarsch/default/D2c/07_Data/Danin/Microscopy/<fish>/`
- Helga keeps a working copy of some fish under `F:\Data\Danin\canonical\<fish>\` (pipeline runs). The NAS fish folder is the place Danin checks by hand.

Outputs go into this structure. Agent scratch folders (`/private/tmp/...`), Helga `_review`/`_jobs` folders, Curnagl `/scratch`, and `~/dataProcessing/...` are working locations only. Don't leave a result there without recording where it is and moving it into the fish folder once it is accepted.

## Top level

| Folder | Contents |
|---|---|
| `01_raw/2p/{anatomy,functional,metadata}` | Acquisition files as recorded. Never modified. |
| `02_reg/` | Registration inputs (`00_preprocessing`) and registrations (`NN_<moving>-<fixed>`). |
| `03_analysis/{structural,functional,confocal}` | Analyses. The staged functional pipeline writes under `03_analysis/functional` (`run_specs`, `run_state`, `pipeline_manifests`, `review_gallery`, functional-to-anatomy transforms, ROI labels, QC). |
| `04_plots` | Figures. |

## Naming in `02_reg`

- `rbest`: the best/reference confocal HCR round (usually round 1).
- `rn`: another HCR round (e.g. a delayed round 2).
- `2p`: the in vivo two-photon anatomy coordinate system.
- `exvivo`: the ex vivo two-photon anatomy, used as a bridge.
- `ref`: a shared atlas/reference-brain coordinate system.

The folder numbers are historical, not one uninterrupted pipeline. Some folders are alternative routes to the same target:

```
Best HCR round ──────────────► in vivo 2P anatomy
       │
       └──► ex vivo 2P anatomy ───► in vivo 2P anatomy

Later HCR round ───► ex vivo 2P anatomy ───► in vivo 2P anatomy

in vivo 2P anatomy ───► shared atlas/reference
```

## `02_reg/00_preprocessing`

Images prepared for registration, before any registration transform is applied.

- `2p_anatomy/`: registration-ready in vivo 2P anatomy (`<fish>_anatomy_2P_GCaMP.nrrd`). This is the main target space for same-fish matching.
- `2p_anatomy/ex_vivo/`: the ex vivo 2P anatomy stack, including the manually oriented version used as the bridge-registration target.
- `2p_functional/01_individualPlanes/`: separated functional planes.
- `2p_functional/02_motionCorrected/`: motion-corrected functional movies. An empty folder in one mounted root does not prove the step was never run elsewhere.
- `rbest/`: cropped, registration-ready channels of the best HCR round (GCaMP plus marker channels).
- `rbest_fullBrain/`: stitched whole-brain version of the best round. It is atlas/full-brain context, separate from the cropped same-fish input.
- `rn/`: registration-ready channels of a later HCR round.
- JSON/CSV manifests record how files were produced. QC PNGs are for visual checking.

## Registration folders

Each `02_reg/NN_<moving>-<fixed>/` holds:

- `transMatrices/`: how to move data between the two spaces (affine, warp, inverse warp).
- `aligned/`: what the transformed image looks like in the target space.
- `logs/`: how the registration was run.
- Manifests record provenance. QC images and file presence show only that something was computed. Acceptance comes from the recorded visual/scientific review in the logbook.

| Folder | Registration |
|---|---|
| `01_rbest-2p` | Cropped best HCR round → in vivo 2P anatomy (direct route). |
| `01_rbest_fullBrain-2p` | Alternative test: stitched full-brain HCR → in vivo 2P. Keep as provenance even when rejected. |
| `03_rbest-exvivo` | Best HCR round → ex vivo 2P (first half of the bridge). `aligned/` holds GCaMP and marker channels; a CSV manifest records which transform was applied to which channel. |
| `04_exvivo-2p` | Ex vivo 2P → in vivo 2P (second half of the bridge). With `03_rbest-exvivo`: best round → ex vivo → in vivo. |
| `05_rn-exvivo` | Later HCR round → ex vivo 2P. The same transform is applied to that round's marker channels. |
| `03_rn-2p` | Later HCR rounds all the way into in vivo 2P, directly or composed through another round or the bridge. |
| `06_total-ref` | All confocal/HCR channels in a shared atlas/reference space, usually by round. For cross-fish/atlas work only. |
| `07_2pf-a` | Legacy placeholder for functional planes → 2P anatomy. Not authoritative: current functional-to-anatomy transforms live in `03_analysis/functional`. |
| `08_2pa-ref` | In vivo 2P anatomy → shared atlas/reference space. |
| `09_2pa-2pa_<fixed fish>` | In vivo 2P anatomy of this fish → in vivo 2P anatomy of another fish (cross-fish, no atlas). Added 2026-11-05 for L989 (fixed `L989_f04`). Files `<fish>_2p_GCaMP_to_<fixed>_2p_{0GenericAffine.mat,1Warp.nii.gz,1InverseWarp.nii.gz}`, `aligned/<fish>_2p_GCaMP_in_<fixed>_2p.nrrd`, plus `registration_manifest.json`. |

Which route was accepted for a given fish is a fish-specific fact recorded in the wikiLogbook, not here.

## Analysis packages

An exploratory analysis lives in `03_analysis/<structural|functional|confocal>/<analysis>/` with `README.md` (question, inputs, step table), `config.json` (every parameter), `scripts/`, `derived/` and `provenance.json` (sha256 of every file, package versions). Its figures and a self-contained HTML report go to `04_plots/<analysis>/`. A comparison across fish goes in one fish's package under `cohort_comparison/`. Examples: `L989_f01/03_analysis/structural/pth2_projections/`, `L989_f0{4,5,6}/03_analysis/functional/pth2_projection_r3/`.

## Rules for agents

1. Before writing any output, decide its fish-folder destination from this page. Don't write into the NAS fish folder without the user's go-ahead, and never overwrite an existing file there.
2. Downstream registration code finds inputs by their canonical names (e.g. `<fish>_anatomy_2P_GCaMP.nrrd`), so never add variant suffixes there. Replace a canonical input only on the user's instruction, keep a copy of the old file outside the fish folder, and describe the change in a sidecar `<file>.json` (method, parameters, hashes of new and replaced files). Pipeline-owned manifests (e.g. `spatial_preprocessing_manifest.json`) are not edited; the sidecar states what it supersedes.
3. If no folder fits (e.g. a cross-fish registration that is not to a shared atlas), ask the user rather than inventing a folder.
4. Whenever results live outside the fish folder, give the user the full path of every location (local, Helga, Curnagl, NAS).
