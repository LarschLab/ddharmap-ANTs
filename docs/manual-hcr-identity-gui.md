# cellMatcher: manual HCR identity on ex-vivo masks

cellMatcher records one marker at a time on fixed ex-vivo Cellpose masks in ex-vivo space. Multiple markers can be positive for one cell. Historical identity and functional data are not shown while reviewing.

Design history: [specification](manual-hcr-identity-gui-spec.md). The correspondence-based ROI-only export described there was replaced by the pipeline-integrated flow below.

## Launch

On Linnaeus: Cmd+Space → **cellMatcher**. Run it in the native desktop session (Screen Sharing is fine); napari needs a real display.

Install or reinstall the app (after moving the repository or environment):

```bash
tools/install_cellmatcher_app.sh ~/miniforge3/envs/manualIdentity/bin/python
```

The app runs whatever is checked out in this repository. After a code update, quit and relaunch cellMatcher to reload the Python modules; reopening a fish in an already running app does not reload them. Logs: `~/Library/Logs/cellMatcher/`. Without the app: `python tools/manual_hcr_identity.py app`.

## Workflow

1. **Pick the fish** in the launcher (data root defaults to `/Volumes/dataDrive/dataProcessing/2p_processing`) and enter your reviewer name once.
2. **Prepare dataset** (once per mask set). Discovers, by pipeline convention:
   - ex-vivo anatomy `02_reg/00_preprocessing/2p_anatomy/ex_vivo/<fish>_exvivo_anatomy_2P_GCaMP_uint8_manual_oriented.nrrd`;
   - the single mask TIFF in `03_analysis/structural/ex_vivo/cp_masks/`, bound to that grid by `structural/ex_vivo/manifests/segment-ex-vivo-anatomy-cellpose_manifest.json` (segmentation may run on another machine; bring the manifest along). Since 2026-10-14 these are the Hessian-input masks (`*_hessian2d_s1p5_b0p50_8bit_cp_masks.tif`); dataset IDs follow the mask hash, so sessions on the earlier raw-input masks do not carry over. A `*.binding.json` next to the mask records the Cellpose input it came from: bring it along with the mask and manifest when segmenting elsewhere. If canonical masks change again, also retire any `manual_identity/gate.json`: continuation does not re-check the gate against the current mask;
   - every registered HCR stack `02_reg/03_rbest-exvivo/aligned/*_in_exvivo.nrrd` and `02_reg/05_rn-exvivo/aligned/*_in_exvivo.nrrd`, its source intensity in `00_preprocessing/{rbest,rn}`, and its transform chain (direct or via rbest).

   For each stack it writes a coverage mask (source acquisition domain warped with the same chain) and refuses the stack unless re-warping the source reproduces the registered image (Pearson r ≥ 0.99). The review queue is restricted per fish to cells whose ex-vivo masks, warped into in-vivo anatomy, intersect at least one inclusive `best_z ±10` slab from that fish’s accepted geometry plane references (`plane_refs_summary_geometry.json`, falling back to registration references before geometry is available). All eligible global planes, including later sessions, contribute to the union. The plane inventory comes from the accepted geometry table when present (for R2-only L765_f05, planes 5–9 of ten acquired), otherwise from the Suite2p plane folders; gaps between slabs remain outside scope. Scope provenance, IDs and a hash-bound ZYX region volume with ex-vivo grid metadata are cached under `manual_identity/functional_review_scopes/`, bound to the mask dataset, reference summary, anatomy inputs, and transform hashes. Preparation and reopening review refresh stale scope caches and refuse missing/incomplete plane references. The complete annotation inventory remains unchanged. Output: `03_analysis/structural/ex_vivo/manual_identity/<fish>_exvivo_<mask-hash>/`.
3. **Open review.** Pick a marker stack. Over the image, **scroll to move through ex-vivo Z** and **Cmd+scroll to zoom around the pointer**, **right-drag to pan** (the left button only marks, so a slightly moving click still counts), then **click every cell that contains HCR signal**; it turns orange (pending). Click again to unmark (the cell then loses its yellow outline); Option/Alt-click only selects. Marking also works with the *Ex-vivo masks* layer hidden (**X**, or the eye icon in the layer list), so you can judge nuclei without the outlines; marked cells still turn orange. The view never moves on its own (use *Go to selected cell* or *Follow selection*). The selected cell has a yellow outline and is named in the header; recorded positives are green. **Approve marked…** records all marks of the stack as positive in one journaled, undoable step (a marked cell that is already positive goes back to unreviewed instead, so a positive is removed by clicking it and approving; additions and removals are separate undo steps) and asks whether the remaining unreviewed, fully imaged cells within this fish’s functional review scope should become negative (leave them unreviewed unless you checked every cell in the current functional review scope). Marks survive closing the app. The left *HCR contrast* panel shows the intensity histogram inside the imaged area: drag the red line to hide background, the blue line to saturate signal, and use the brightness slider. Both lines stay within the stacks' 0–255 intensity range. *Single-cell call* (collapsed) records uncertain/unassessable calls, issues, and notes (keys 1–5; N/P step through the list; M toggles the mark). **C shows/hides the HCR channel**, **X the ex-vivo mask outlines** (same as the *Show HCR* box under the histogram). Every control has a tooltip. Positive/negative require complete coverage of the mask. Work is saved continuously (every approval, call and undo is journaled; pending marks and view settings go to `session.json`), so just close the window and reopen the fish to resume; *Snapshot* is an optional extra frozen revision. The layout favours the image: napari's layer controls and layer list are tabs behind *HCR contrast* on the left, and the XZ/YZ side views (modelled on the brainAtlas orthogonal viewer) show the full stack depth over a fixed 200 µm around the cut, at physical aspect ratio, stacked one above the other. They do not rescale with zoom; panning redraws them only when the cut has to move back into the visible area. Red lines in the side views mark the current Z slice and where the other view cuts; in the image a faint crosshair with an open centre (about one cell diameter) marks the same point without covering the cell (toggle below the views). Clicking or dragging in a side view jumps to that Z slice and moves the cut; **right-clicking a cell** in the image cuts both views through its centre without marking it or moving the image (marking a cell does the same). The side views outline the selected cell (yellow), marked cells (orange) and recorded positives (green), so cells missed in the current slice stand out. If a panel disappears, use **cellMatcher → Restore all panels** (Ctrl+Shift+R).
4. **Finish & export identity** (review window). Freezes a snapshot, shows what will be written or replaced, and asks before touching existing outputs. Then:
   - warps every ex-vivo mask into in-vivo 2P space with `02_reg/04_exvivo-2p` (nearest neighbour, IDs kept) and matches all of them to the in-vivo anatomy masks with the HCR matching code (identity-independent geometry);
   - writes a per-gene aligned bundle with the HCR file contract to `exports/<rev>/aligned/` (`conf_label` = ex-vivo mask ID);
   - writes **only** `functional_roi_activity_identity.csv` and `anatomy_identity_lookup.csv` to the assign-hcr-identity location (`03_analysis/functional/derived/assign-hcr-identity/registration/` for native fish), built with the pipeline's own functions and gene order;
   - moves the five HCR-centric assign tables aside (backed up) and writes `pipeline_manifests/assign-hcr-identity_manifest.json` with status `warn`, `identity_source=manual_exvivo`, `identity_gate=awaiting_continuation`.

   **The pipeline stops here.** `manual_identity_audit.csv` in the export folder records every label × gene outcome (exported, negative, blocking_issue, replicate_conflict, positive_unmatched_geometry, …).
5. **Continue pipeline** (launcher). Requires the gate tables to be unchanged, then runs, with the fish run-spec commands and interpreter: assign-hcr-identity (`--identity-source manual_exvivo`, must reproduce the gate tables byte for byte, also writes the HCR-centric tables) → export-canonical-tables → make-qa-report → make-motion-auc-tables → make-figures. For native fish each stage runs in `03_analysis/functional/run_state/<stamp>_manual_identity/transaction_graph` (seeded from the last committed graph, binaries hash-verified) and is promoted with the production journal/backup mechanism.

Replacements are journaled under `03_analysis/functional/run_state/manual_identity/` (gate) and `run_state/<stamp>_manual_identity/history/` (continuation); `native_run.rollback_promotion` restores a journal.

## Scientific notes

- The ±10 margin is measured in in-vivo anatomy slices, not functional plane indices or ex-vivo slices. Eligibility uses any warped cell voxel inside the union, not its centroid. This is spatial review scope, not a guarantee of a usable calcium trace. The slider and side-view captions explicitly show **ex-vivo Z**. **Show functional region** draws a blue boundary and faint blue shading outside the slab union, mapped back onto the original ex-vivo grid with the saved inverse registration. The same overlay appears in XZ/YZ; toggling it preserves annotation eligibility. The panel separately lists the **in-vivo Z** bands. Whole-cell context and unrestricted ex-vivo Z navigation remain available: mapped regions can occur on every native slice.
- Existing annotations and pending marks outside the scope are preserved when reopening. New calls, selection, marking, and bulk negatives are limited to scoped cells; excluded cells are never automatically negative. Previously recorded identities remain in exports. Geometry and mask-quality statistics still use all masks.

- Geometry is matched once for all ex-vivo masks; identity only selects which matched pairs carry a gene.
- HCR label-quality gates (small-speck floor of 200 native voxels, per-gene q95 large-mask flag) currently apply to ex-vivo masks; a correctly matched positive that fails them is reported as `positive_unmatched_geometry` in the audit.
- Repeated stacks of one gene need `primary_stack_by_gene` in the dataset manifest; conflicting positive/negative replicates are withheld.
- **Channel offsets.** A channel acquired on its own scan track can sit offset from the GCaMP bridge channel that the round was registered with (L765_f02 rbest pth2: 6 µm in Z). A reviewed correction is an ANTs affine next to the preprocessed source, `<source stem>_channel_offset_0GenericAffine.mat` with a JSON sidecar of its measurement; discovery applies it first in that stack's chain. After adding one, regenerate the stack's `*_in_exvivo.nrrd` with the full chain and run `prepare-fish --refresh`.
- **Refresh.** `--refresh` rebuilds the manifest from the current stacks, keeps the old manifest and input config under `superseded/<UTC>/`, and moves a closed session onto the new manifest. Calls carry over because they are keyed by stack and ex-vivo label; the refresh refuses if anything but marker stacks changed or a changed stack already has calls (the dataset is then rebuilt but the session keeps its old manifest and will not open until resolved).

## CLI

```bash
python tools/manual_hcr_identity.py prepare-fish --fish-id L765_f04 --local-root /Volumes/dataDrive/dataProcessing/2p_processing
python tools/manual_hcr_identity.py prepare-fish --fish-id L765_f02 --local-root <root> --refresh   # after a marker stack was regenerated
python tools/manual_hcr_identity.py gate --manifest <dataset_manifest.json> --snapshot <session/annotations-rNNNNNN.json> --local-root <root> [--confirm-replace]
python tools/manual_hcr_identity.py continue --fish-id L765_f04 --local-root <root>
python tools/manual_hcr_identity.py recover-lock --session <session> --expected-pid <pid>
```

## Verification

```bash
PYTHONPATH=src:tests ~/miniforge3/envs/manualIdentity/bin/python -m pytest \
  tests/test_manual_identity.py tests/test_manual_identity_pipeline.py tests/test_manual_identity_gui.py -q
```

Staging validation (2026-10-06, copy of L765_f04 under `/Volumes/dataDrive/dataProcessing/_cellmatcher_staging`, stand-in ex-vivo masks = in-vivo masks inverse-warped to ex vivo, test calls replaying production identity): all six transform chains reproduced their registered stacks (r = 1.000); ROI master columns identical to production with 99.8 % identity agreement over 3553 ROIs; all five continuation stages passed; all eight canonical tables column-identical to production; `conf_label == anat_label` for every HCR-status row (exact round trip).

Z scrolling reuses the XZ/YZ image sections and cell outlines, moving their position indicators. Changes to the XY cut, display settings or annotations rebuild those sections; the image crosshair is rebuilt only when the XY cut changes. See `docs/cellmatcher-scroll-performance.md` for the measured comparison and reproducible benchmark.


Functional-scope validation (2026-10-12, real L765_f04): accepted references
cover all ten global planes; the union retains 11,196 of 20,858 ex-vivo masks.
A repeat application reused the hash-bound cache. This check used a temporary
cache location; production annotations and pipeline outputs were untouched.


Mapped-region display requires the saved `1InverseWarp.nii.gz` paired with the
forward ex-vivo→2P transform. Existing scope caches are refreshed automatically
to add the display volume; missing or corrupted region volumes are regenerated.
The display uses `[affine, inverse warp]` with affine inversion and nearest-neighbour
sampling. It does not change forward-warped cell eligibility or geometry exports.


Overlay verification (2026-10-12): 24 manual-identity, pipeline and native Qt GUI
tests passed. Physical-grid regression uses non-unit spacing, non-zero origin,
flipped X direction, a translated affine and disjoint Z bands. Real L765_f04
renders were inspected at ex-vivo Z 0, 35 and 71, plus overlay-hidden Z 71;
11,196 review cells and the complete session inventory were retained. Rendered
evidence is under `/tmp/cellmatcher-region-z{0,35,71}.png` and
`/tmp/cellmatcher-region-z71-hidden.png`; validation used temporary caches and
sessions, leaving production annotations and pipeline outputs untouched.


Wheel navigation is handled directly on the image canvas: mouse-wheel notches
step Z, fractional trackpad pixel movement accumulates at 20 pixels per slice,
and large deltas update the target Z once per event. Natural-scroll direction
and the Z-arrow controls are preserved. Cmd+scroll uses the existing
cursor-centered camera zoom; the side-panel scroll area retains normal scrolling.


Wheel-mapping validation (2026-10-12): all six native GUI tests passed; an
additional off-centre zoom assertion then passed with Qt’s integer pointer
coordinates. Tests inject native QWheelEvents and check single Z updates,
natural scrolling, fractional/pixel-only input, endpoints, cursor anchoring,
and unchanged Z-arrow/annotation behavior. A synthetic fine-input replay
against commit `79abd3b` used identical one-pixel/one-angle-unit vertical
packets paced at 5 ms, alternating implementation order in three pairs. First
Z movement required 121 packets previously versus 20 now; median elapsed time
was 892.2 ms versus 149.3 ms. These are input-threshold/first-model-response
measurements on a small GUI fixture, not real-fish frame-rendering benchmarks
or physical mouse/trackpad latency. Exact trials:
`docs/cellmatcher-wheel-input-results.json`. The settled rendered fixture was
inspected at `/tmp/cellmatcher-wheel-navigation.png`; temporary sessions only.
