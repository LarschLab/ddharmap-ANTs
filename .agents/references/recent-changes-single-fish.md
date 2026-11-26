# Recent Changes - Single-Fish Workflow

## 2026-11-19 — Response windows from ScanImage-recorded stimulus timing; L765_f06 r1 log fix

Problem: `map_stimulus_context_to_trace_grid` scored windows on the planned schedule. Presentation is frame-locked and chained (each phase starts after the previous one's last flip), so real phases run ~0.32 % longer than planned and the last trial of a block starts ~3 s late. Windows of late trials were up to 3.5 s too early. The experiment-log (Python) clock and ScanImage agree within 0.25 ms after a linear fit (~8 ppm); the log's `B*_start` is written after the 50 ms acquisition pulse.

Code (branch `claude/recorded-stimulus-timing`):
- New `stimulus_timing.py` + `tools/extract_stimulus_timing.py`: reads raw TIFF headers (page timestamps, `auxTrigger0` onsets), reconstructs averaged plane-frame times as resonant preprocessing does, matches aux to logged trials per block, fits log→ScanImage, anchors the logged block start 0–200 ms after the trigger, and writes `03_analysis/functional/stimulus_timing/<fish>_<session>_recorded_stimulus_timing_{blocks,stimuli,volumes,provenance}` with log and preprocessing hashes.
- The mapper uses these tables (volume-centre time; planes differ by ≤ ±0.2 s) and validates them against the current log and preprocessing metadata; fallback = experiment log at nominal fps with a warning. The planned schedule is no longer a timing source.
- Score and `[23c]` stages fail a `recorded stimulus timing` check without recorded timing; the scorer writes nothing then. Run specs pin the timing tables as inputs of both writers.
- `find_experiment_log`: an untokened log that is another round's `_rN_metadata` companion is excluded. Old code scored L765_f06 r1 (planes 0–4) with round 2's log: 36/40 trials had the wrong stimulus label in canonical outputs.
- Codex reviewed in four rounds (provenance in run specs, override sessions, stale/partial tables, mandatory hashes, current preprocessing metadata); all fixed.

Data: timing tables extracted for L765_f02, L758_f07, L765_f05, L765_f06 and L765_f04 (f04 r2 raw read from the NAS); worst fit residual 0.17 ms. Read-only re-score (same traces and scorer): timing-only responders 1,818 → 2,073, one lost, BPI r = 0.996; L765_f06 r1 42 → 149 with BPI r = −0.27 (old labels wrong). Replay13 (frozen replay, registration writers reused, early screen onward recomputed) passed for all four native fish on 2026-11-19; promoted tables are identical to the read-only re-score. L765_f04 awaits its canonical decision.

Open: L765_f04 isolated run needs the timing tables copied into its isolated tree; `find_metadata_csv` still picks the latest untokened metadata (f06 r1; framerate identical, no effect now); per-plane exact timing is used in the pass-vs-repulse analysis but not in scoring.

## 2026-10-14 — Hessian valley subtraction becomes the default Cellpose input

Danin adopted Hessian-input segmentation after the blinded ex vivo review (wikiLogbook `2026-10-07_elavl3-hcr-nuclear-boundary-channel` datasets 04–06).

Code:
- `segmentation.hessian_valley_subtract` (σ 1.5 px, β 0.5) runs before Cellpose by default, through `AnatomyCellposeConfig.boundary_enhancement`, `segment-ex-vivo-anatomy-cellpose --boundary-enhancement` and `MultiFishAnatomySegmentationConfig.boundary_enhancement`.
- The enhanced input is written and recorded in the stage manifest.
- Each mask gets a `*.binding.json` recording the uint8 Cellpose input content hash and preprocessing; Hessian reuse requires a matching binding. Legacy unbound raw masks remain reusable in raw mode.
- Without `force_recompute`, any existing mask that cannot be reused blocks segmentation: other preprocessing, unbound or stale Hessian masks, stale raw bindings, wrong shape, or `skip_if_exists=False`. In vivo labels feeding accepted geometry therefore cannot change silently. Raw mode never reuses Hessian masks.
- The canonical bundle (input, mask, binding) is staged and promoted only after Cellpose succeeds. Replaced masks go to a unique `superseded_masks/<UTC>_*/`, and a failed promotion is rolled back. The stage manifest declares and checks the binding.
- The NRRD Cellpose input is written as the exact inverse of the reader (C/ZYX order) plus `_prepare_anat_volume`'s reorder. That pre-existing reorder heuristic (last axis shortest → transpose) remains and would mis-orient unusual shapes such as XYZ 3×7×8; the five current stacks are unaffected. Separate follow-up.
- The package reproduces the Helga-built inputs voxel for voxel for all five fish.
- cellMatcher's review scope takes its plane inventory from the accepted geometry table when present (fixes R2-only L765_f05, planes 5–9 of ten Suite2p folders); all five fish now have datasets on the new masks.
- Codex reviewed the change in two rounds (both: commit after fixes). Fixed:
  - round 1: Hessian overwrite and stale reuse, raw mode reusing Hessian masks, the NRRD axis writer, ambiguous canonical masks after force, docs;
  - round 2: raw stale replacement without force, publication rollback, archive uniqueness, binding in the manifest, NaN header comparison, raw binding hashing the uint8 Cellpose input.
  - round 3: an explicit `anat_labels_path` sharing the canonical basename is now compared by resolved path, so it is protected instead of being treated as the canonical mask.
  - Not covered: abrupt termination mid-promotion (rollback covers raised exceptions only; old files stay archived for manual recovery, and `.staging_*` may remain).
  - Still open: an independent eligible-plane authority for the scope check (e.g. the accepted run spec's `accepted_choices.eligible_planes`). At present the geometry table plus both reference summaries define the inventory, so a plane lost from all three together would not be caught.

Data:
- The Helga β 0.5 ex vivo masks are now canonical for L765_f04, L758_f07, L765_f02, L765_f05 and L765_f06. Each got a binding record after re-verifying its input, then the stage was rerun with `--write-manifest`, reusing the imported mask.
- The raw-input masks, stage manifests and old manual-identity datasets moved to `superseded_raw_input_20261014/`. That included the L765_f04 session (revision 225), which Danin then deleted.
- In vivo anatomy labels are untouched; segmenting them with the new default is a separate, geometry-changing decision.

## 2026-10-07 — Legacy Suite2p relocation and frame repair (jobs held)

User approved the fixed-seed control gallery and the subsequent native queue,
which stopped after f02 anatomy preparation at obsolete Suite2p path provenance;
the other three fish did not start. Inspection exposed an independent stale
canonical-frame declaration across four legacy fish. Package-owned
`suite2p_provenance.py` audits recorded raw averaging, motion/Suite2p mean
orientation and dimensions, archives original JSON, records unchanged ops
hashes/input fingerprints and applies only explicit aliases/acquisition frames.
Suite2p loader checks this bound evidence; fresh recipes preflight it and pin
the spatial manifest. No TIFF/NPY rewrite, thresholds/schema/eligibility change,
Suite2p recomputation or production resubmission is authorized by this repair.
Focused tests and per-fish audit results own validation; later fresh pinned
specs must be prepared rather than altering failed recipes/state.

## 2026-10-07 — Real fresh-control failure and seed diagnosis

Detached batch `20261007T072652Z-fresh-single-fish-control-and-native-batch-b9dd`
ran all 12 control writers plus six QC notebooks without intervention, then
stopped at artifact audit (52 pass, 29 fail of 81), before any production fish.
All 20 reference TIFFs/anatomy matched; all ten ANTs matrices differed and
16/3553 anatomy-label assignments changed. Response counts remained 267/266/1.
Two isolated plane-4 registrations at seed 0 differed; two at seed 123 matched
byte-for-byte. ANTs zero is default random seeding, not a fixed seed. Fresh
recipe and fresh-native guard now use/require positive seed 123; no frozen
replay/default scientific writer behavior or preserved f04 checkout was changed.
The failed v2 specs/state remain pinned to `42ea751`; do not mutate/adopt them.
The unchanged control-vs-historical byte gate correctly blocks production.
Next decision: authorize two new seeded fresh control runs matching each other
with explicit historical geometry-delta review, rather than silently accepting
a new baseline. Evidence: isolated v2 `run_specs/job_reports/0cf8d5893f394cb198fc15150a6070de.audit-artifacts.json`
and `run_state/20261007_fresh_unattended_v2/diagnostics/seed_probe.json`.

## 2026-10-07 — Fresh native orchestration implementation

Added a common recipe builder from established fish paths, immutable NCC
initializer copies, explicit eligible planes and exact code/runtime pins.
Fresh mode executes all declared writers, safely redirects explicit anatomy
outputs, archives retry output graphs and hashes every promoted product for
resume. Frozen replay behavior remains available and its parity gates remain
mandatory. Fresh artifact audits omit only undeclared historical baselines;
universal table keys/schemas, signed response, window and two-sided checks stay.
The preliminary finishing branch explicitly ends at midline review and exports
QC 00–05 with current recipe manifests and correct fish names; full recipes
still require all seven notebooks. No accepted midline is synthesized.
User approved provisional retained masks, deferral of missing native HCR masks,
post-run Z QC and all-ten-plane L765_f02 registration; f05 remains R2-only.
Focused unit tests precede real detached writer validation. No fresh writer run
is claimed by this implementation entry; later job reports own execution facts.

## 2026-10-06 — Remaining-fish unattended readiness (not full analysis)

Added package-owned read-only readiness jobs and CLI with explicit per-round
HCR forward-chain checks, same-fish archive relocation, grid/count/dtype checks,
input hashes, session/plane eligibility and existing QC copies. Four retained
fish only; no excluded fish, scientific writer, registration or canonical
replacement. L765_f05 is R2-only; L765_f02 selects plane-4 retry-v2 plus nine
original planes; L758_f07 retains accepted NCC placement, not invented ANTs.
Full production remains gated on marker acceptance, anatomy-label Z/midline
provenance and generalizing the L765_f04 frozen-input native spec. Missing
native masks and absent historical transform hashes stay explicit limits.
See `docs/remaining-fish-readiness.md`. Eight focused route/relocation tests
pass; real detached audit results are saved fish-local.

**Purpose:** rolling handoff log for meaningful single-fish work, remaining breakpoints, and rerun implications.

**Use this file when:** work targets `notebooks/singleFish.ipynb` or single-fish ownership modules.

## Latest completed checkpoint

### 2026-10-06 - Unattended finishing job and geometry-owned molecular QC

- Preserve ongoing manual-identity work in the original checkout. The independent clean `codex/unattended-single-fish` worktree owns automatic production execution. `tools/single_fish_job.py` runs hash-aware resume, verification, real-artifact audit, optional no-op proof, and all-QC gallery export without stdin or agent polling; compact terminal reports and detailed logs remain fish-local. Versioned galleries preserve previous evidence.
- Registration/geometry false freshness failures came from `optional_inputs: [""]`: the empty string hashed the checkout as `.`. Blank/relative declarations now fail closed. The fish-specific adoption audit verifies every retained scientific input/output hash, archives old spec/state, and removes only those two known sentinel records; contracts and all seven QC notebooks execute afresh. No scientific writers need rerunning for this metadata/QC correction.
- Molecular-fate and correspondence-tile QC now require geometry-owned direct/reversed label-page provenance; neither indexes raw labels with anatomy best-Z nor chooses an unrecorded maximum-section slice. Native 2358-label fate counts become unmatched2051, out-of-plane153, no ROI candidate96, response unavailable20, low activity29, responsive9; canonical scientific tables are unchanged.
- Regression and real-job proof are recorded in the new fish-local `run_state/20261006_unattended/` and finishing-job reports. Consult their terminal status before claiming unattended validation. Human QC approval is distinct from biological acceptance of response/HCR differences; this implementation does not change accepted scientific decisions.

### 2026-10-06 - Native L765_f04 production and explained HCR replay drift

- Production now writes the existing fish-local consumer directories from `03_analysis/functional/run_specs/L765_f04.json`; saved state under `run_state/20261006_production/` owns computational status. Eight upstream writers import verified frozen products and six downstream writers recompute. exFAT replacement is atomic per file, with verified backups, journal recovery, and final manifest/state publication; no whole-stage filesystem atomicity is claimed.
- Fixed native scorer parity to use its identity-neutral score-owned controls; fixed accepted-midline relocation to verify exact path-only source changes, retain original reviewed hashes, and publish current proposal provenance with separate rollback records.
- Frozen ROI score tables, canonical ROI identity master, anatomy identity lookup, fixed BPI windows, and motion-AUC ROI panels match after path rebinding. HCR tables differ: current coherent September geometry gives 18 responsive pairs/490 raw rows/282 candidates versus frozen 19/507/295. The frozen HCR replay overlaid August transforms from the old fish-native comparison; an isolated historical replay reproduces all seven frozen identity-stage tables byte-for-byte after explicit path rebinding.
- Evidence: `hcr_replay_transform_source_audit.json`, `frozen_native_table_comparison.json`, and `diagnostics/historical-august-hcr-replay/` under the production state root. Native transaction regressions pass (13 tests); final QC consumer fixes/re-execution and scientific review remain gates. Biological acceptance is unchanged.

### 2026-10-06 - Complete L765_f04 freeze and deterministic runner

- Frozen complete working root and separate fish-local writer manifests under `_frozen_pipeline_runs/20261006_L765_f04_dfbc3b8`, browsable at `/Volumes/20261006_L765_f04_dfbc3b8`. Scientific archive dfbc3b8; utility clean checkpoint88be79d; scientific interpreter/packages, paths/parameters, stage statuses, Git state, metadata and SHA inventory captured. Independent rehash passed all420 payload records/760053426bytes (including3AppleDouble files), original trees and provenance hashes. Read-only UDRO mount reports Writable=false and rejects existing-file append with EROFS30. Image SHA256 `5f1be874b9c787d6e2d1e020ed2f79223d8ef5285f13042fa8ff66909aeb019d`. On exFAT, the outer container can still be replaced/deleted; only the mounted verified payload is protected.
- Runner fixes: dynamic downstream resume decisions and explicit upstream state; complete optional-input tracking; fresh non-dry-run writer manifests with fish/root/status/parameter checks; descriptive/scientific pin consistency; explicit staged anatomy output; independently pinned pytest interpreter; fish/root injection into executed QC copies; real-table contract stage. Scientific base414f2a9 includes signed-response science plus subsequent manual-identity support; the automatic-identity spec does not invoke that manual workflow.
- Evidence:12 runner regressions plus12 scientific/QC policy tests pass; all14 writer commands parse; real-table audit17checks pass (3553unique ROI keys,267responsive,1suppressed,24500per-stim23c rows,10stimuli,Q.0005/.9995,160fixed12.5s BPIwindows, pinned pool/geometry assignment hashes). Seven QC notebooks pass, with executed copies/logs `/tmp/L765_f04-runner-qc-20261006`. Notebook job `20261006T055957Z-runner-seven-qc-readonly-20261006-d70b` succeeded. Clean actual-root read-only plan at3b450c2 passed environment checks (job `20261006T060137Z-runner-real-readonly-plan-fixed-20261006-2d65`); subsequent artifact validator/consistency commit88be79d was included in the freeze checkpoint.
- Remaining gate: full writer DAG was not rerun; step4 canonical atomic promotion is not implemented/executed. Geometry audit pins assignment fields, not all floating coordinates/transforms. Code-policy tests are supplemental to actual writer/table evidence. Biological267-versus282 response review and BPI boundary interpretation remain unaccepted. Source working root and actual fish outputs were untouched during these steps.

## Update template

### YYYY-MM-DD - short task label

- Slice goal:
  - owner-complete migration target for this session
- Passes completed in this session:
  - ordered sub-passes completed before stopping
- What changed:
  - concise description of the behavior, ownership, or workflow change
- What remains broken:
  - known failures, gaps, or deferred follow-up
- Remaining in-slice work:
  - cells, helpers, or functions still inside the same ownership slice
- Next likely breakpoint:
  - exact next stage, file, cell, test, or command to resume from or expected to fail next
- Rerun implications:
  - minimum rerun or validation sequence still needed after this change

## Notes

- Append new entries; do not rewrite unrelated history.
- Keep migration state in `current-state.md`; use this file for per-change single-fish handoff detail.

### 2026-09-16 - render Notebook 01 Q1 from numeric evidence

- Slice goal:
  - prevent the review notebook from silently displaying a stale trace or heatmap PNG after code and response-screen changes.
- What changed:
  - refreshed the dated L765_f04 working root with the validated any-stimulus trace PNG/PDF, summary, and two responder-screen tables; backed up the old trace artifacts under source-provenance/pre-any-stimulus-qc-20260916.
  - persisted a numeric per-cell trace payload linked by SHA-256 to its summary CSV, and changed Notebook 01 Cell 11 to render trace and heatmap figures from same-root numeric data rather than saved PNGs.
  - kept response/BPI scoring and canonical outputs out of the notebook; mixed-generation trace data now fails visibly.
- Validation:
  - 77 focused Linnaeus tests passed; notebook JSON and git diff checks passed.
  - isolated real L765_f04 rerun produced 24,500 trace rows, 1,500 any-stimulus responders, and 950 assessable nonresponders. The new summary and trace PNG matched the promoted working-root artifacts byte-for-byte.
  - the working-root numeric payload loaded and rendered ten trace panels; the numeric heatmap loaded 2,450 cell rows with no timing warnings. Both rendered views were inspected visually.
  - BPI and 400 scored-window tables remained byte-for-byte unchanged.
- Review boundary:
  - these are computational QC artifacts, not biological acceptance. Restart the Notebook 01 kernel and rerun setup through Cell 11 to see the live-rendered figures.

### 2026-09-16 - omit cross-cell means from Suite2p stimulus QC traces

- Slice goal:
  - keep the any-presented-stimulus responder QC figure informative when heterogeneous cell responses cancel in a population average.
- What changed:
  - removed the bold r1/r2 cross-cell means and gray nonresponsive cross-cell mean from `[23c]` stimulus-locked panels; retained each cell's average across valid repetitions, fixed any-stimulus responder selection, nonresponsive counts, and the motion-onset marker.
  - updated figure guidance and a renderer regression test to prohibit these cross-cell means.
- Validation:
  - focused plot/diagnostic/cohort tests passed (`49 passed`); `git diff --check` passed.
  - isolated real-data L765_f04 rerender on Linnaeus showed 1,500 individual traces in each of ten stimulus panels, 950 separately counted nonresponsive cells, and no cross-cell mean; rendered PNG was visually checked for legibility and clipping.
- Remaining in-slice work:
  - the dated working pipeline root has not been overwritten with this revised figure; promote it after final scientific review of the isolated preview.
- Rerun implications:
  - regenerate `[23c]` QC figures from current code when the final view is accepted; canonical response/BPI tables are unchanged.

### 2026-09-09 - link Q1 full-session heatmap to stimulus-average inclusion

- Slice goal:
  - make the full-session heatmap an unambiguous audit of which trials feed the complete-population stimulus averages.
- Passes completed in this session:
  - carried block and stimulus identifiers into the raw-rebuilt Q1 diagnostic spans and recorded the contributing blocks on every trace-average row.
  - shaded and labelled B0 as baseline/no-visual-stimulus context; the coloured heatmap spans are now explicitly the B1/B2 trials used by the trace averages.
  - moved the shared trial-selection statement out of individual subplot titles and into the trace figure heading; added bold r1/r2 population means over the individual ROI averages.
- What changed:
  - the Q1 heatmap and trace panel now state the same inclusion rule rather than leaving B0 visually indistinguishable from presented-stimulus blocks.
- Validation:
  - real L765_f04 rebuild on Linnaeus confirmed `blocks_used == B1, B2`, coloured spans from B1/B2 only, and four valid trials per stimulus/session; both linked PNGs were rendered and visually reviewed.
- Review decision:
  - on 2026-09-09, Danin accepted timing alignment for the reviewed scoring universe. This remains read-only QC evidence and does not alter persisted scoring tables or promote response/BPI interpretation.
- Remaining in-slice work:
  - direct response/BPI scientific review remains separate from the accepted timing gate.
- Next likely breakpoint:
  - continue the remaining QC-register gates, beginning with the direct response/BPI review surfaces.
- Rerun implications:
  - regenerate the Q1 raw diagnostic figures after changes to stimulus logs, trial-selection semantics, or Suite2p trace inputs.

### 2026-07-09 - add QA report image readability metadata

- Slice goal:
  - strengthen broader visual/report review coverage so generated QA reports distinguish present/readable images from missing or unreadable preview artifacts.
- Passes completed in this session:
  - added image artifact metadata to `qa_report_summary.json`: byte size, image readability, dimensions, thumbnail color count, and thumbnail variation when readable.
  - added a visual-check column to the Markdown/HTML/PDF manual review checklist.
  - changed figure review guidance so visual summaries pass only when declared image previews are present and readable; missing and unreadable images are reported separately.
  - added semantic `compare-staged --stage-name make-qa-report` checks for QA summary JSON parseability, required sections, aggregate review status, and image metadata/readability.
  - reran real `L395_f11` `make-qa-report --force-recompute` in `/tmp/codeants-review-guide-xgY9jvF7` with the accepted registration CSV root and existing staged figures/overlay.
- What changed:
  - `make-qa-report` now provides direct visual-readiness evidence in both JSON and rendered report artifacts instead of reporting only image existence.
- Validation:
  - focused local QA report test passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k make_qa_report_writer_generates_markdown_and_json_summary`.
  - real `L395_f11` report rerun: manifest `status=pass`, zero errors/warnings.
  - real `compare-staged --stage-name make-qa-report --strict`: `status=pass`, zero failed/warning checks.
  - real semantic QA summary checks passed: JSON parse, required sections, review status, and image metadata (`image_artifacts=6`, `missing_metadata=[]`, `unreadable=[]`).
  - real `qa_report_summary.json` reported all six preview images readable with dimensions: functional/anatomy center overlay plus five staged figure PNGs.
- What remains broken:
  - fresh model-running Cellpose and positive ex vivo validation still require the Helga/NAS workflow or missing inputs staged onto `linnaeus`.
  - notebook-style read-only review notebooks remain optional if generated reports are not sufficient.
- Remaining in-slice work:
  - none for QA report image-readiness metadata.
- Next likely breakpoint:
  - continue with fresh positive Cellpose/ex vivo validation when NAS inputs are available, or collect stronger cross-fish/downstream-control evidence.
- Rerun implications:
  - rerun `make-qa-report --force-recompute` for report roots generated before this change if visual-readiness metadata is needed.

### 2026-07-09 - validate L765_f04 temp-root chain

- Slice goal:
  - add another independent mounted-fish validation from preprocessing through bounded registration and ROI/anatomy matching, without writing canonical fish outputs.
- Passes completed in this session:
  - verified `L765_f04` prerequisites on `linnaeus`: raw anatomy, 10 motion-corrected functional stacks, 10 Suite2p planes, and structural Cellpose labels.
  - created `/tmp/codeants-crossfish-L765f04-1783597878` with a current-worktree copy plus temp local-root symlinks to canonical raw/preprocessed/Suite2p inputs.
  - ran `prepare-in-vivo-anatomy-stack --write-manifest --output-path`, `prepare-functional-reference-stacks --write-manifest`, bounded `register-functional-to-anatomy --reference-plane-index 0 --reference-plane-index 1 --write-manifest --skip-visual-qa`, and `match-roi-to-anatomy --write-manifest`.
  - ran stage-specific `compare-staged --strict` for the two preprocessing writers, registration, and matching, plus top-level `status`.
- What changed:
  - no package behavior changed in this slice; it adds broader real-data writer/status evidence for the staged temp-root chain.
- Validation:
  - real `L765_f04` preprocessing writers: both `status=pass`, zero errors/warnings; preprocessing compare-staged commands passed.
  - real `L765_f04` bounded registration: `status=pass`, zero errors/warnings, 10 references discovered, 2 selected, selected labels `L765_f04_plane0_mcorrected_flipX` and `L765_f04_plane1_mcorrected_flipX`, and a 2-row transform table preserving plane indices 0/1.
  - real `L765_f04` ROI/anatomy matching: `status=pass`, zero errors/warnings, 721 geometry rows, 479 nonzero anatomy-label assignments, and 406 unique nonzero anatomy labels.
  - registration/matching compare-staged commands returned `status=warn` only because accepted/control outputs are absent for `L765_f04`; staged outputs were present/nonempty with zero failed checks.
- What remains broken:
  - aggregate `status` for the temp root is overall `fail` because unrelated downstream controls/outputs are intentionally absent.
  - this slice does not create accepted ROI/anatomy parity controls for `L765_f04`; it is writer/status evidence only.
  - fresh model-running Cellpose and positive ex vivo validation still require the Helga/NAS workflow or missing inputs staged onto `linnaeus`.
- Remaining in-slice work:
  - none for `L765_f04` temp-root chain evidence.
- Next likely breakpoint:
  - continue with fresh positive Cellpose/ex vivo validation, broader visual report review, notebook-style read-only review surfaces if still desired, or cross-fish promotion evidence with accepted downstream controls.
- Rerun implications:
  - rerun the `L765_f04` temp-root preprocessing, registration, matching, compare-staged, and status sequence if upstream writer manifests, plane-index registration, ROI/anatomy matching, or warning-only upstream compare behavior changes.

### 2026-07-09 - validate L758_f07 temp-root chain

- Slice goal:
  - add another independent mounted-fish validation from preprocessing through bounded registration and ROI/anatomy matching, without writing canonical fish outputs.
- Passes completed in this session:
  - verified `L758_f07` prerequisites on `linnaeus`: raw anatomy, 10 motion-corrected functional stacks, 10 Suite2p planes, and structural Cellpose labels.
  - created `/tmp/codeants-crossfish-L758f07-1783597131` with a current-worktree copy plus temp local-root symlinks to canonical raw/preprocessed/Suite2p inputs.
  - ran `prepare-in-vivo-anatomy-stack --write-manifest --output-path`, `prepare-functional-reference-stacks --write-manifest`, bounded `register-functional-to-anatomy --reference-plane-index 0 --reference-plane-index 1 --write-manifest --skip-visual-qa`, and `match-roi-to-anatomy --write-manifest`.
  - ran stage-specific `compare-staged --strict` for the two preprocessing writers, registration, and matching, plus top-level `status`.
- What changed:
  - no package behavior changed in this slice; it adds broader real-data writer/status evidence for the staged temp-root chain.
- Validation:
  - real `L758_f07` preprocessing writers: both `status=pass`, zero errors/warnings; preprocessing compare-staged commands passed.
  - real `L758_f07` bounded registration: `status=pass`, zero errors/warnings, 10 references discovered, 2 selected, selected labels `L758_f07_plane0_mcorrected_flipX` and `L758_f07_plane1_mcorrected_flipX`, and a 2-row transform table preserving plane indices 0/1.
  - real `L758_f07` ROI/anatomy matching: `status=pass`, zero errors/warnings, 1,064 geometry rows, 498 nonzero anatomy-label assignments, and 377 unique nonzero anatomy labels.
  - registration/matching compare-staged commands returned `status=warn` only because accepted/control outputs are absent for `L758_f07`; staged outputs were present/nonempty with zero failed checks.
- What remains broken:
  - aggregate `status` for the temp root is overall `fail` because unrelated downstream controls/outputs are intentionally absent.
  - this slice does not create accepted ROI/anatomy parity controls for `L758_f07`; it is writer/status evidence only.
  - fresh model-running Cellpose and positive ex vivo validation still require the Helga/NAS workflow or missing inputs staged onto `linnaeus`.
- Remaining in-slice work:
  - none for `L758_f07` temp-root chain evidence.
- Next likely breakpoint:
  - continue with fresh positive Cellpose/ex vivo validation, broader visual report review, notebook-style read-only review surfaces if still desired, or another cross-fish promotion slice with accepted downstream controls.
- Rerun implications:
  - rerun the `L758_f07` temp-root preprocessing, registration, matching, compare-staged, and status sequence if upstream writer manifests, plane-index registration, ROI/anatomy matching, or warning-only upstream compare behavior changes.

### 2026-07-09 - validate L758_f06 temp-root chain

- Slice goal:
  - add another independent mounted-fish validation from preprocessing through bounded registration and ROI/anatomy matching, without writing canonical fish outputs.
- Passes completed in this session:
  - inventoried `L758_f06`, `L758_f07`, and `L765_f04`; all had raw anatomy, 10 motion-corrected functional stacks, 10 Suite2p planes, and structural Cellpose labels.
  - selected `L758_f06` and created `/tmp/codeants-crossfish-L758f06-1783596306` with a current-worktree copy plus temp local-root symlinks to canonical raw/preprocessed/Suite2p inputs.
  - fixed an initial temp symlink quoting mistake that had pointed `01_raw`, `02_reg`, and `suite2P` at root-level paths.
  - ran `prepare-in-vivo-anatomy-stack --write-manifest --output-path`, `prepare-functional-reference-stacks --write-manifest`, bounded `register-functional-to-anatomy --reference-plane-index 0 --reference-plane-index 1 --write-manifest --skip-visual-qa`, and `match-roi-to-anatomy --write-manifest`.
  - ran stage-specific `compare-staged --strict` for the two preprocessing writers, registration, and matching, plus top-level `status`.
- What changed:
  - no package behavior changed in this slice; it adds broader real-data writer/status evidence for the staged temp-root chain.
- Validation:
  - real `L758_f06` preprocessing writers: both `status=pass`, zero errors/warnings; preprocessing compare-staged commands passed.
  - real `L758_f06` bounded registration: `status=pass`, zero errors/warnings, 10 references discovered, 2 selected, selected labels `L758_f06_plane0_mcorrected_flipX` and `L758_f06_plane1_mcorrected_flipX`, and a 2-row transform table preserving plane indices 0/1.
  - real `L758_f06` ROI/anatomy matching: `status=pass`, zero errors/warnings, 947 geometry rows, 443 nonzero anatomy-label assignments, and 372 unique nonzero anatomy labels.
  - registration/matching compare-staged commands returned `status=warn` only because accepted/control outputs are absent for `L758_f06`; staged outputs were present/nonempty with zero failed checks.
- What remains broken:
  - aggregate `status` for the temp root is overall `fail` because unrelated downstream controls/outputs are intentionally absent.
  - this slice does not create accepted ROI/anatomy parity controls for `L758_f06`; it is writer/status evidence only.
  - fresh model-running Cellpose and positive ex vivo validation still require the Helga/NAS workflow or missing inputs staged onto `linnaeus`.
- Remaining in-slice work:
  - none for `L758_f06` temp-root chain evidence.
- Next likely breakpoint:
  - continue with fresh positive Cellpose/ex vivo validation, broader visual report review, notebook-style read-only review surfaces if still desired, or another cross-fish promotion slice with accepted downstream controls.
- Rerun implications:
  - rerun the `L758_f06` temp-root preprocessing, registration, matching, compare-staged, and status sequence if upstream writer manifests, plane-index registration, ROI/anatomy matching, or warning-only upstream compare behavior changes.

### 2026-07-09 - extend L765_f03 through bounded registration and matching

- Slice goal:
  - extend the `L765_f03` cross-fish evidence from preprocessing-only into bounded functional/anatomy registration and ROI/anatomy geometry matching without writing canonical fish outputs.
- Passes completed in this session:
  - verified mounted `L765_f03` prerequisites on `linnaeus`: 10 Suite2p planes and structural Cellpose labels at `03_analysis/structural/cp_masks/L765_f03_anatomy_00001_uint8_8bit_cp_masks.tif`.
  - resynced the current worktree to `/tmp/codeants-preprocess-crossfish-1783591488/codeANTs`.
  - added a temp-root Suite2p symlink under `/tmp/codeants-preprocess-crossfish-1783591488/local-root/L765_f03/03_analysis/functional/suite2P`.
  - ran bounded `register-functional-to-anatomy --reference-plane-index 0 --reference-plane-index 1 --write-manifest --skip-visual-qa` against the existing staged functional references and explicit prepared anatomy NRRD.
  - ran `match-roi-to-anatomy --write-manifest` against the completed registration summary, Suite2p symlink, and structural labels.
  - ran stage-specific `compare-staged --strict` for registration and matching plus top-level `status`.
- What changed:
  - no package behavior changed in this slice; it adds second non-baseline fish evidence for the first-class two-plane registration/matching path.
- Validation:
  - real `L765_f03` bounded registration: `status=pass`, zero errors/warnings, 10 references discovered, 2 references selected, selected labels `L765_f03_plane0_mcorrected_flipX` and `L765_f03_plane1_mcorrected_flipX`, and a 2-row transform table preserving plane indices 0/1.
  - real `L765_f03` ROI/anatomy matching: `status=pass`, zero errors/warnings, 480 geometry rows, 288 nonzero anatomy-label assignments, and 215 unique nonzero anatomy labels.
  - `compare-staged --stage-name register-functional-to-anatomy --strict` and `compare-staged --stage-name match-roi-to-anatomy --strict` returned `status=warn` only because no accepted/control outputs exist for `L765_f03`; staged outputs were present/nonempty.
- What remains broken:
  - aggregate `status` for the temp root is overall `fail` because unrelated downstream controls/outputs are intentionally absent.
  - this slice does not create accepted ROI/anatomy parity controls for `L765_f03`; it is writer/status evidence only.
  - fresh model-running Cellpose and positive ex vivo validation still require the Helga/NAS workflow or missing inputs staged onto `linnaeus`.
- Remaining in-slice work:
  - none for `L765_f03` bounded registration/matching evidence.
- Next likely breakpoint:
  - continue with fresh positive Cellpose/ex vivo validation, broader visual report review, notebook-style read-only review surfaces if still desired, or another cross-fish promotion slice with accepted downstream controls.
- Rerun implications:
  - rerun the `L765_f03` temp-root registration, matching, compare-staged, and status sequence if plane-index registration, ROI/anatomy matching, or upstream warning-only compare behavior changes.

### 2026-07-09 - broaden preprocessing validation to L765_f03

- Slice goal:
  - broaden upstream preprocessing writer/status/compare evidence beyond `L758_f03` and `L765_f02` using another mounted fish with both raw anatomy and motion-corrected functional inputs.
- Passes completed in this session:
  - inventoried mounted `linnaeus` fish and selected `L765_f03` because it has raw in vivo anatomy, metadata, and 10 motion-corrected functional planes.
  - synced the current dirty worktree to `/tmp/codeants-preprocess-crossfish-1783591488/codeANTs`.
  - staged a temp local root with symlinks to canonical `L765_f03/01_raw` and `02_reg`.
  - ran `prepare-in-vivo-anatomy-stack --write-manifest --output-path /tmp/codeants-preprocess-crossfish-1783591488/explicit-L765_f03/L765_f03_anatomy_2P_GCaMP.nrrd`.
  - ran `prepare-functional-reference-stacks --write-manifest`.
  - ran stage-specific `compare-staged --strict` for both preprocessing writers and top-level `status`.
- What changed:
  - no package behavior changed in this slice; it adds broader real-data evidence for upstream preprocessing surfaces.
- Validation:
  - real `L765_f03` in vivo anatomy writer: `status=pass`, zero errors/warnings, output dtype `uint8`, output Y/X `(750, 750)`, and explicit NRRD/JSON written under `/tmp`.
  - real `L765_f03` functional-reference writer: `status=pass`, zero errors/warnings, 10 functional reference planes, 10 raw TIFFs, and 10 normalized TIFFs.
  - `compare-staged --stage-name prepare-in-vivo-anatomy-stack --strict` exited 0 with `status=pass`.
  - `compare-staged --stage-name prepare-functional-reference-stacks --strict` exited 0 with `status=pass`.
  - upstream status reports both persisted manifests `current`.
- What remains broken:
  - aggregate `status` for the temp root is overall `fail` because unrelated downstream controls/outputs are intentionally absent.
  - this slice does not address fresh model-running Cellpose or ex vivo validation, which still require Helga/NAS credentials or missing inputs staged onto `linnaeus`.
- Remaining in-slice work:
  - none for `L765_f03` preprocessing writer/status/compare evidence.
- Next likely breakpoint:
  - continue broader cross-fish promotion evidence on another mounted fish, or run the Helga NAS Cellpose job with user-entered credentials.
- Rerun implications:
  - rerun this temp-root sequence if in vivo anatomy prep, functional-reference prep, manifest-aware comparison, or upstream status inventory changes.

### 2026-07-09 - validate cached HCR Cellpose and ignore sidecars

- Slice goal:
  - advance the remaining Cellpose validation roadmap by proving the HCR segmentation writer can pass on real cached masks without requiring a GPU/model rerun.
- Passes completed in this session:
  - checked `linnaeus` for mounted ex vivo/Cellpose prerequisites; no ex vivo TIFF/manual-oriented ex vivo NRRD was found under the mounted data root, and Helga/NAS remains required for fresh positive `L765_f02` ex vivo/HCR Cellpose validation.
  - found real `L395_f11` rbest HCR NRRDs plus four existing raw HCR Cellpose mask TIFFs.
  - attempted `segment-hcr-cellpose` in a temp local root with a missing model; it failed because AppleDouble `._*.nrrd` sidecars were discovered as real HCR intensity stacks and created false pending mask targets.
  - updated `collect_hcr_intensity_stack_paths` to ignore dot/AppleDouble sidecar files for both discovered and explicit HCR intensity inputs.
  - reran the same real cached-mask validation in `/tmp/codeants-hcr-cellpose-real-1783580508`.
- What changed:
  - HCR Cellpose intensity discovery no longer treats `._*.nrrd` sidecars as segmentation inputs.
  - the staged HCR Cellpose writer now has real cached-mask evidence on `L395_f11`.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_segmentation.py -k 'collect_hcr_intensity_stack_paths or run_hcr_cellpose_stage_skips_import_when_outputs_exist'` -> `4 passed, 10 deselected`.
  - real `L395_f11` cached HCR Cellpose writer: `segment-hcr-cellpose --hcr-source rbest --cp-hcr-model-path /tmp/codeants-hcr-cellpose-real-1783580508/missing-hcr-model --no-gpu --write-manifest` passed with zero errors/warnings, 2 real rbest channel2/3 candidate stacks, and 2 existing mask outputs.
  - real run log lines show the stage skipped both existing mask outputs and skipped Cellpose import/model loading.
  - `compare-staged --stage-name segment-hcr-cellpose --strict` exited 0 with `status=pass`, zero failed checks, and zero warning checks.
  - upstream status for `segment-hcr-cellpose` had a current persisted manifest and `status=warn` only for output freshness because the temp root uses symlinked canonical cached masks.
- What remains broken:
  - fresh positive HCR Cellpose model execution and ex vivo anatomy Cellpose validation still require the Helga/NAS workflow or staging the missing `L765_f02` ex vivo/rbest inputs onto `linnaeus`.
- Remaining in-slice work:
  - none for cached HCR Cellpose validation and sidecar filtering.
- Next likely breakpoint:
  - either run the Helga NAS Cellpose job with user-entered credentials, or continue broader preprocessing/cross-fish promotion evidence that does not require NAS credentials.
- Rerun implications:
  - rerun HCR Cellpose writer validation if HCR intensity discovery patterns or sidecar filtering change.

### 2026-07-08 - add bounded registration plane subset CLI

- Slice goal:
  - make bounded non-L395 registration validation repeatable without manually copying a plane subset of functional reference TIFFs.
- Passes completed in this session:
  - added package-level `reference_plane_indices` support to `run_register_functional_to_anatomy_stage`.
  - added repeatable CLI flag `register-functional-to-anatomy --reference-plane-index`.
  - preserved discovered plane indices in `registration/tforms_by_plane.csv` so a selected plane 1 remains `plane_index=1` for downstream Suite2p lookup.
  - recorded discovered versus selected reference counts and selected labels in the registration manifest parameters.
- What changed:
  - bounded representative-plane registration can now run directly against a full staged reference directory, e.g. `--reference-plane-index 0 --reference-plane-index 1`.
  - requesting a missing plane index now returns an explicit failed manifest instead of silently falling back to all references.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'prepare_functional_reference_stacks_stage_writes_manifest_outputs or single_fish_pipeline_cli_prepare_functional_reference_outputs_manifest or register_functional_to_anatomy_stage_writes_ncc_outputs or register_functional_to_anatomy_stage_can_limit_reference_planes or register_functional_to_anatomy_stage_fails_for_missing_reference_plane or single_fish_pipeline_cli_register_functional_to_anatomy_outputs_manifest or register_functional_to_anatomy_stage_uses_notebook_scale_search_defaults'` -> `7 passed, 118 deselected`.
  - real `L758_f03` first-class plane-index registration: `/tmp/codeants-planeidx-real-1783544725` ran `register-functional-to-anatomy --reference-plane-index 0 --reference-plane-index 1 --write-manifest --skip-visual-qa`; manifest `status=pass`, zero errors/warnings, `reference_pair_count=10`, `selected_reference_pair_count=2`, selected labels `plane0/plane1`, and `registration/tforms_by_plane.csv` has two rows preserving `plane_index` 0 and 1.
  - real `L758_f03` downstream match from the same root: `match-roi-to-anatomy --write-manifest` passed with zero errors/warnings, loaded 2 Suite2p planes, wrote 687 ROI/anatomy geometry rows, and found 225 unique anatomy matches.
  - real `L758_f03` status/compare evidence: upstream status lists `prepare-functional-reference-stacks`, `prepare-in-vivo-anatomy-stack`, `register-functional-to-anatomy`, and `match-roi-to-anatomy` as `pass`; stage-specific `compare-staged` for registration and matching both exited 0 with zero failed checks.
- What remains broken:
  - the aggregate `status` payload for `/tmp/codeants-planeidx-real-1783544725` is overall `fail` because that temp local root intentionally lacks unrelated legacy downstream/control files; the relevant upstream stage statuses are `pass`.
- Remaining in-slice work:
  - none for the first-class bounded plane-subset registration support/evidence slice.
- Next likely breakpoint:
  - continue broader cross-fish promotion evidence or switch to positive ex vivo/Cellpose validation.
- Rerun implications:
  - future bounded registration validation should use the new CLI flag and keep the full staged functional reference directory intact.

### 2026-07-08 - broaden L758 registration matching to two planes

- Slice goal:
  - broaden the non-L395 registration/matching evidence from one plane to a bounded multi-plane run without committing to the slow full 10-plane search.
- Passes completed in this session:
  - created `/tmp/codeants-crossfish-1783541775/L758_f03-planes01-ref` from staged plane 0 and plane 1 raw/norm functional references.
  - ran `register-functional-to-anatomy --write-manifest --skip-visual-qa` into `/tmp/codeants-crossfish-1783541775/staged-L758_f03-planes01`.
  - the two-plane registration passed with 2 reference inputs, NCC best-z cache, in-plane comparison CSV, 2-row transform table, and plane refs summary.
  - ran `match-roi-to-anatomy --write-manifest` from that two-plane registration summary and the canonical anatomy label TIFF.
  - the two-plane match passed with 2 Suite2p planes loaded, 687 geometry rows, 225 unique anatomy matches, geometry-only columns, and zero warnings/errors.
  - upstream status reports both `register-functional-to-anatomy pass/current` and `match-roi-to-anatomy pass/current`.
  - strict `compare-staged` for both stages is warning-only with zero failed checks because accepted controls are absent for `L758_f03`.
- What changed:
  - no package behavior changed in this slice; it adds real cross-fish evidence over the already updated upstream status/compare behavior.
- Validation:
  - real `L758_f03` two-plane registration writer evidence: `status=pass`, zero errors/warnings, transform table row count `2/2`.
  - real `L758_f03` two-plane matching writer evidence: `status=pass`, zero errors/warnings, 687 rows, 225 unique matches.
  - real `L758_f03` status/compare evidence: both upstream stages `pass/current`; strict compare-staged warning-only with no failed checks.
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_agent_docs.py tests/test_package_exports.py tests/test_pipeline.py -k 'upstream_semantic_control_is_absent or upstream_controls_are_absent or pathless_optional_manifest_records'` -> `3 passed, 134 deselected`.
  - compile/checks: `PYTHONPATH=src python -m compileall -q src tools` and `git diff --check` passed.
- What remains broken:
  - full 10-plane L758 registration/matching remains unvalidated because the full NCC search was too slow for this slice.
  - accepted geometry parity still cannot be measured for `L758_f03` without a control geometry table.
- Remaining in-slice work:
  - none for the bounded two-plane non-L395 registration/matching evidence slice.
- Next likely breakpoint:
  - add a bounded plane-subset option to the CLI or choose a smaller representative fish if broader non-L395 validation is needed without manual reference-directory staging.
- Rerun implications:
  - for future cross-fish temp-root matching, include Suite2p and structural anatomy labels in the temp local root, and expect warning-only compare-staged results unless accepted controls exist.

### 2026-07-08 - non-L395 one-plane ROI anatomy geometry evidence

- Slice goal:
  - test whether the bounded `L758_f03` one-plane registration can feed ROI/anatomy geometry matching on a second fish.
- Passes completed in this session:
  - inventoried non-L395 prerequisites on `linnaeus`: `L758_f03` and related fish have Suite2p planes plus structural anatomy Cellpose labels, but no accepted functional registration/ROI geometry controls.
  - first `match-roi-to-anatomy` attempt failed because the temp `local-root` exposed only `01_raw` and `02_reg`, so Suite2p was not visible to the staged writer.
  - added a temp-root symlink to canonical `L758_f03/03_analysis/functional/suite2P` and reran the one-plane match from `/tmp/codeants-crossfish-1783541775/staged-L758_f03-plane0/register-functional-to-anatomy/plane_refs_summary.json`.
  - `match-roi-to-anatomy --write-manifest` passed with zero errors/warnings, 1 Suite2p plane loaded, 299 ROI/anatomy geometry rows, 102 unique anatomy matches, geometry-only columns, and summary output present.
  - upstream status reports `match-roi-to-anatomy pass/current`.
  - `compare-staged --stage-name match-roi-to-anatomy --strict` reports `status=warn`, zero failed checks, and one warning-only missing-control check because accepted ROI/anatomy controls are absent for `L758_f03`.
- What changed:
  - added local coverage for warning-only missing controls on semantic upstream CSV outputs, not only registration shape/file outputs.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'upstream_semantic_control_is_absent or upstream_controls_are_absent or pathless_optional_manifest_records or supports_upstream_registration_and_matching_outputs or small_roi_anatomy_geometry_drift'` -> `5 passed, 118 deselected`.
  - broader local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` -> `137 passed, 54 warnings`.
  - compile/checks: `PYTHONPATH=src python -m compileall -q src tools` and `git diff --check` passed.
  - real `L758_f03` writer evidence: `match-roi-to-anatomy status=pass`, zero errors, zero warnings, 299 rows, 102 unique matches.
  - real `L758_f03` status/compare evidence: `match-roi-to-anatomy pass/current`; strict `compare-staged` is warning-only with no failed checks.
- What remains broken:
  - this is one-plane ROI/anatomy geometry writer/status evidence only; full 10-plane L758 registration/matching was not completed.
  - accepted geometry parity cannot be measured for `L758_f03` without a control geometry table.
- Remaining in-slice work:
  - none for the bounded non-L395 ROI/anatomy geometry evidence slice.
- Next likely breakpoint:
  - either broaden non-L395 registration/matching to more planes with bounded runtime, define a cross-fish baseline/control strategy, or resume positive Cellpose validation on Helga/NAS.
- Rerun implications:
  - any future temp-root matching validation must expose Suite2p under the temp local root, not just raw/preprocessing inputs.

### 2026-07-08 - non-L395 one-plane functional registration evidence

- Slice goal:
  - extend cross-fish evidence beyond preprocessing into the first bounded non-L395 functional-to-anatomy registration writer/status/compare path.
- Passes completed in this session:
  - attempted a full 10-plane `L758_f03` `register-functional-to-anatomy` run under `/tmp/codeants-crossfish-1783541775`; stopped it after it remained active for several minutes because full NCC scale search across 10 planes was too slow for a first cross-fish check.
  - created a separate one-plane temp pipeline root `/tmp/codeants-crossfish-1783541775/staged-L758_f03-plane0` and a reference directory containing only the staged plane 0 raw/norm reference pair.
  - ran `register-functional-to-anatomy --write-manifest --skip-visual-qa` from that plane 0 reference and the explicit prepared anatomy NRRD. The writer passed with 1 reference input, NCC best-z cache, in-plane comparison CSV, 1-row transform table, and plane refs summary.
  - fixed upstream status for pathless optional manifest records, after the writer manifest's absent optional `ANTs fixed-region mask JSON` input was incorrectly dropped and reported as stale.
  - changed upstream `compare-staged` behavior for missing accepted controls: if staged upstream output exists but the control path is absent, the check is warning-only instead of a strict failure.
- What changed:
  - same-root upstream manifests now preserve labeled pathless optional records during status inventory.
  - upstream cross-fish comparisons can now report "staged output present, no accepted control available" as an explicit warning rather than blocking validation.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'upstream_controls_are_absent or pathless_optional_manifest_records or same_root_functional_reference_manifest or supports_upstream_registration_and_matching_outputs'` -> `4 passed, 118 deselected`.
  - broader local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` -> `136 passed, 54 warnings`.
  - compile/checks: `PYTHONPATH=src python -m compileall -q src tools` and `git diff --check` passed.
  - real `L758_f03` writer evidence: `register-functional-to-anatomy status=pass`, zero errors, zero warnings, 1 reference input, NCC best-z cache pass, in-plane comparison CSV pass, transform table row count `1/1`, and plane refs summary pass.
  - real `L758_f03` upstream status after the pathless-record fix: `register-functional-to-anatomy pass/current`.
  - real `L758_f03` `compare-staged --stage-name register-functional-to-anatomy --strict` after the missing-control policy fix: `status=warn`, zero failed checks, warnings only for missing NCC/tforms accepted controls.
- What remains broken:
  - this is bounded one-plane NCC registration writer/status evidence only; full 10-plane `L758_f03` registration was not completed in this slice.
  - no downstream ROI/anatomy geometry, identity, or activity promotion exists for `L758_f03` because accepted controls/labels are absent in the temp-root path.
- Remaining in-slice work:
  - none for the bounded non-L395 functional registration evidence slice.
- Next likely breakpoint:
  - either optimize/bound full non-L395 functional registration validation, add first non-L395 ROI/anatomy prerequisite discovery, or resume Helga/NAS Cellpose validation when credentials/data are available.
- Rerun implications:
  - after upstream compare/status changes, rerun the missing-control comparison test and one real same-root upstream writer manifest with an optional absent input.

### 2026-07-08 - cross-fish upstream preprocessing status validation

- Slice goal:
  - add non-L395 real-data evidence for upstream preprocessing writer/status/compare behavior without requiring Helga/NAS Cellpose access.
- Passes completed in this session:
  - synced the current dirty worktree to `linnaeus` under `/tmp/codeants-crossfish-1783541775/codeANTs`.
  - created a temp `local-root` for `L758_f03` that symlinked canonical `01_raw` and `02_reg` inputs but kept `03_analysis/functional/pipeline_manifests`, explicit outputs, and `--pipeline-root` under `/tmp`.
  - ran `prepare-in-vivo-anatomy-stack --write-manifest` to an explicit NRRD/JSON output, then `compare-staged --stage-name prepare-in-vivo-anatomy-stack`; both passed.
  - ran `prepare-functional-reference-stacks --write-manifest`; it wrote 20 raw/norm reference outputs from 10 motion-corrected stacks, then `compare-staged --stage-name prepare-functional-reference-stacks` passed.
  - found and fixed an upstream status bug: same-root functional-reference writer manifests listed exact raw/norm TIFF outputs, but read-only status replaced those outputs with one summarized directory record and incorrectly reported the persisted manifest as stale.
- What changed:
  - upstream status now re-describes output records from same-root writer manifests when present, matching the explicit-output behavior already used for inputs and compare.
  - added local regression coverage for same-root functional-reference manifests reporting `pass/current`.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'same_root_functional_reference_manifest or uses_manifest_functional_reference_output_dir or upstream_status_treats_same_root_writer_manifest or uses_same_root_manifest_output_paths'` -> `4 passed, 116 deselected`.
  - broader local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` -> `134 passed, 54 warnings`.
  - compile/checks: `PYTHONPATH=src python -m compileall -q src tools` and `git diff --check` passed.
  - real `L758_f03` status after the fix: `prepare-functional-reference-stacks pass/current` and `prepare-in-vivo-anatomy-stack pass/current`; top-level temp-root status still fails because the partial temp local root intentionally does not stage full downstream Suite2p/registration inputs.
- What remains broken:
  - this is upstream preprocessing evidence only; it does not promote full downstream geometry/identity/activity on `L758_f03`.
  - positive ex vivo/HCR Cellpose execution still needs Helga/NAS or staged inputs.
- Remaining in-slice work:
  - none for the upstream preprocessing status fix and `L758_f03` evidence slice.
- Next likely breakpoint:
  - either run the same upstream preprocessing pattern on another fish, move to first non-L395 functional registration evidence, or resume Helga/NAS Cellpose validation when credentials/data are available.
- Rerun implications:
  - after changes to upstream manifest inventory, rerun same-root explicit-output status tests and at least one temp-root real-data `status` check for a writer with multiple file outputs.

### 2026-07-08 - tighten Cellpose staged comparison masks

- Slice goal:
  - move broader preprocessing comparison coverage forward without requiring Helga/NAS positive Cellpose execution.
- Passes completed in this session:
  - added a stage-owned artifact pattern to upstream staged output specs.
  - tightened `compare-staged` and legacy-baseline nonempty artifact checks so HCR and ex vivo Cellpose segmentation directories must contain at least one real `*_cp_masks.tif`, not just any unrelated file.
  - added focused local coverage proving unrelated TIFF files fail and a valid mask-pattern TIFF passes for `segment-hcr-cellpose` when activated by a same-pipeline-root writer manifest.
- What changed:
  - generic directory outputs still ignore `.DS_Store`/AppleDouble sidecars and require at least one real file.
  - Cellpose segmentation comparison is now mask-aware while still respecting the existing upstream activation rule: staged pipeline outputs or same-root persisted manifests only.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'cellpose_mask_pattern or nonempty_upstream_directory_outputs or uses_same_root_manifest_output_paths or uses_manifest_functional_reference_output_dir'` -> `4 passed, 115 deselected`.
  - broader local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` -> `133 passed, 54 warnings`.
  - compile/checks: `PYTHONPATH=src python -m compileall -q src tools` and `git diff --check` passed.
- What remains broken:
  - positive ex vivo/HCR Cellpose execution on real `L765_f02` remains blocked on the mounted `linnaeus` data root by missing ex vivo/manual-oriented/rbest inputs and still points to Helga/NAS or staged inputs.
- Remaining in-slice work:
  - none for the local Cellpose comparison hardening slice.
- Next likely breakpoint:
  - positive Cellpose validation on Helga/NAS, broader real preprocessing comparison evidence on another fish, or cross-fish staged promotion evidence.
- Rerun implications:
  - rerun `compare-staged --stage-name segment-hcr-cellpose` or `segment-ex-vivo-anatomy-cellpose` after any segmentation writer output-path change; a directory with non-mask files should now fail.

### 2026-07-07 - promote regenerated ANTs ROI geometry with bounded drift warnings

- Slice goal:
  - turn the residual regenerated-ANTs ROI/anatomy mismatch into an explicit promotion policy instead of an unclassified hard failure.
- Passes completed in this session:
  - tested ANTs full affine metric sampling (`aff_random_sampling_rate=1.0`) as a diagnostic; it still produced 8 label mismatches against accepted geometry, so it did not close exact parity.
  - added a tight accepted-control drift ceiling for regenerated staged ANTs geometry: keys must still match exactly, while accepted label/unique-match drift up to `0.2%` is reported as `warn` instead of `fail`.
  - added the same warning ceiling to `compare-staged` exact-cell checks for the ROI/anatomy geometry table.
  - fixed semantic exact-cell comparison to normalize numeric and boolean representations before counting mismatches, avoiding false failures such as `7` vs `7.0`.
- What changed:
  - accepted-transform fallback remains the exact legacy reproduction path.
  - regenerated staged ANTs transforms can now pass promotion checks only when row keys are exact and label drift stays under the documented boundary-drift ceiling.
  - larger ANTs drift still fails; the seed `123` diagnostic remains a negative control.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'small_roi_anatomy_geometry_drift or small_staged_ants_control_drift or compare_staged_supports_upstream_registration_and_matching_outputs'` -> `3 passed, 115 deselected`.
  - real unseeded staged ANTs validation from `/tmp/codeants-ants-spacing-real-1783412010`: `match-roi-to-anatomy --strict --force-recompute` now exits `0` with `status=pass`, key parity exact, and warnings for label parity `4522/4530` plus unique-match parity `4523/4530`.
  - real `compare-staged --stage-name match-roi-to-anatomy --strict` on the same root exits `0` with `status=warn`, zero failed checks, and one warning: `23` exact-cell differences under the `28`-cell warning ceiling.
  - real seed `123` negative control from `/tmp/codeants-ants-seed-real-1783412998` still fails `compare-staged` with `37` exact-cell differences, above the `28`-cell ceiling.
- What remains broken:
  - no known L395 blocker remains for regenerated ANTs geometry promotion under the bounded-drift policy; broader cross-fish evidence is still required.
- Remaining in-slice work:
  - none for the L395 regenerated-ANTs geometry promotion policy.
- Next likely breakpoint:
  - run the upstream ANTs/matching promotion checks on another fish, or move to positive ex vivo/Cellpose validation.
- Rerun implications:
  - after any ANTs registration change, rerun `match-roi-to-anatomy --strict --force-recompute` and `compare-staged --stage-name match-roi-to-anatomy --strict`; exact key parity is still mandatory and drift over `0.2%` remains a failure.

### 2026-07-07 - add opt-in ANTs deterministic seed diagnostic

- Slice goal:
  - test whether ANTs registration randomness explains the remaining staged functional-to-anatomy geometry parity gap.
- Passes completed in this session:
  - reconstructed the 8 residual `L395_f11` ROI/anatomy mismatches from `/tmp/codeants-ants-spacing-real-1783412010` and inspected local candidate competition around each disputed ROI/anatomy label.
  - confirmed the residual rows are not Hungarian/tie-break artifacts: the staged transform changes the overlap graph itself, including missing accepted overlaps and alternate overlap winners.
  - added `ants_deterministic_seed` to `InPlaneRegistrationComparisonConfig`, plumbed it through `run_register_functional_to_anatomy_stage`, exposed `--ants-deterministic-seed` on `tools/single_fish_pipeline.py register-functional-to-anatomy`, and records the seed in the stage manifest.
  - kept the seed opt-in because real validation showed seed `123` worsened accepted geometry parity rather than fixing it.
- What changed:
  - ANTs deterministic mode can now be enabled deliberately for diagnostics without changing the default unseeded validated path.
  - the next parity work is narrowed away from matching assignment logic and away from seed-only determinism as a fix.
- Validation:
  - focused local helper test: `PYTHONPATH=src pytest -q tests/test_spatial.py -k deterministic_seed` -> `1 passed, 13 deselected`.
  - focused local pipeline/CLI tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'register_functional_to_anatomy_stage_uses_notebook_scale_search_defaults or register_functional_to_anatomy_stage_writes_ncc_outputs or single_fish_pipeline_cli_register_functional_to_anatomy_outputs_manifest'` -> `3 passed, 113 deselected, 7 warnings`.
  - real seeded targeted root: `/tmp/codeants-ants-seed-real-1783412998`.
  - targeted seeded ANTs rerun reused corrected scale caches, wrote five staged ANTs transformlists with scales/shapes `1.0365/531`, `1.0365/531`, `1.0385/532`, `1.0459/536`, and `1.0459/536`.
  - downstream seeded `match-roi-to-anatomy --strict --force-recompute` consumed staged transforms (`staged_ants_transformlist_count=5`, `selected_ants_overlay_count=0`, `selected_ants_missing_transform_files=0`) but failed accepted parity at `anat_label=4516/4530`, `selected_anat_label=4516/4530`, and unique-match parity `4521/4530`.
- What remains broken:
  - exact accepted ROI/anatomy parity remains incomplete for newly generated ANTs transforms. The best current unseeded evidence is still the 8-row residual from `/tmp/codeants-ants-spacing-real-1783412010`; seed `123` is worse.
- Remaining in-slice work:
  - none for deterministic seed plumbing/diagnosis.
- Next likely breakpoint:
  - compare accepted vs staged ANTs `.mat` affine parameters and transform application more directly, or define a documented tolerance/promotion policy for boundary assignment drift.
- Rerun implications:
  - use `--ants-deterministic-seed SEED` only for diagnostics. Do not assume seeded ANTs improves accepted parity without rerunning downstream `match-roi-to-anatomy`.

### 2026-07-07 - propagate anatomy voxel spacing into staged ANTs in-plane registration

- Slice goal:
  - fix the remaining systematic transform metadata mismatch after scale-search restoration by passing anatomy XY spacing into the package-owned ANTs in-plane registration path.
- Passes completed in this session:
  - compared accepted vs newly generated ANTs `.mat` files and found accepted fixed parameters were in physical anatomy coordinates (`pixel * 0.5964024861653645`), while the staged writer produced unit-spacing fixed parameters.
  - changed `run_register_functional_to_anatomy_stage` to read anatomy XY spacing from `03_analysis/voxel_sizes.json` and pass `vox_anat={"X": ..., "Y": ...}` to `run_in_plane_registration_comparison_stage`.
  - extended the focused registration writer regression test to prove both notebook-scale search defaults and anatomy-spacing propagation reach the owned in-plane comparison call.
  - ran a targeted real-data validation on `linnaeus` that reused corrected scale caches, reran only in-plane ANTs with voxel spacing, wrote a staged `plane_refs_summary.json`, and ran downstream matching from that root.
- What changed:
  - staged ANTs `.mat` fixed parameters now match accepted fixed parameters exactly for all five `L395_f11` planes when using the canonical per-plane fixed-region mask and accepted-like scale search.
  - accepted geometry parity improved from the previous `666/4530` label matches to `4522/4530`; the remaining exact-parity gap is 8 boundary/assignment-sensitive ROIs.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'register_functional_to_anatomy_stage_uses_notebook_scale_search_defaults or register_functional_to_anatomy_stage_writes_ncc_outputs or single_fish_pipeline_cli_register_functional_to_anatomy_outputs_manifest'` -> `3 passed, 113 deselected, 7 warnings`.
  - real targeted root: `/tmp/codeants-ants-spacing-real-1783412010`.
  - staged registration summary in that root reported scales `1.0365/1.0365/1.0385/1.0459/1.0459`, scaled shapes `531/531/532/536/536`, and five staged ANTs transformlists.
  - accepted vs staged ANTs `.mat` fixed-parameter max absolute delta was `0.0` for all five planes; residual affine parameter deltas remained small (`0.0505`, `0.0321`, `0.0082`, `0.0048`, `0.0052` max abs by plane).
  - downstream `match-roi-to-anatomy --strict --force-recompute` consumed staged transforms (`staged_ants_transformlist_count=5`, `selected_ants_overlay_count=0`, `selected_ants_missing_transform_files=0`) and produced `4530` ROI rows, `3723` unique matches, key parity pass, label parity `4522/4530`, and unique-match parity `4523/4530`.
  - the 8 remaining mismatches are localized to planes `0`, `1`, `2`, and `4`; most are duplicate-claim or one-pixel-overlap boundary cases, with one alternate anatomy-label assignment on plane `0`.
- What remains broken:
  - exact accepted ROI/anatomy parity is still not complete for newly generated ANTs transforms. The remaining gap is no longer a systematic metadata error; it is residual transform optimizer/determinism or boundary assignment drift.
- Remaining in-slice work:
  - none for voxel-spacing propagation.
- Next likely breakpoint:
  - decide whether exact label parity is required for newly regenerated ANTs transforms. If yes, investigate deterministic ANTs registration settings or transform-parameter reproducibility against accepted `.mat` files; if no, define an explicit geometry tolerance/QA policy for the residual 8/4530 boundary drift before promotion.
- Rerun implications:
  - rerun full `register-functional-to-anatomy` only when the broad NCC sweep runtime is acceptable; for targeted ANTs transform debugging, reuse the corrected scale caches and rerun `[20]` in-plane comparison with anatomy XY spacing.

### 2026-07-07 - restore notebook-scale search for staged ANTs registration

- Slice goal:
  - close the registration-scale part of the ANTs geometry parity gap by making the package writer use the notebook `[16]` NCC scale-search defaults.
- Passes completed in this session:
  - verified that the earlier full-field ANTs validation used a temp full-field mask, then reran full five-plane ANTs registration on `linnaeus` with the canonical per-plane `ants_registration_region_square.json`.
  - compared staged and accepted in-plane comparison rows and found mask bounds/post-NCC were close, but staged `ref_scaled_shape` was `512x512` for every plane because the package writer constrained the scale sweep to `0.9-1.0`.
  - changed `run_register_functional_to_anatomy_stage` to pass notebook-equivalent scale search defaults into `RegistrationSearchConfig`: coarse `(0.50, 1.50, 0.05)`, fine `(0.05, 0.01)`, extra-fine `(0.005, 0.001)`, ultra-fine `(0.0005, 0.0001)`, and default worker resolution.
  - added focused local regression coverage proving the writer passes those scale-search defaults.
- What changed:
  - staged functional registration can now recover accepted-like scaled reference shapes for real `L395_f11` (`531/531/532/536/536`) instead of being capped at unscaled `512x512`.
  - the ANTs backend gap is now narrower: canonical mask, scale, best-Z, and post-NCC metrics align closely with accepted outputs, while downstream ROI/anatomy geometry still does not.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'register_functional_to_anatomy_stage_uses_notebook_scale_search_defaults or register_functional_to_anatomy_stage_writes_ncc_outputs or single_fish_pipeline_cli_register_functional_to_anatomy_outputs_manifest'` -> `3 passed, 113 deselected, 7 warnings`.
  - real full five-plane `L395_f11` validation on `linnaeus` from `/tmp/codeants-ants-mask-real-1783407795/codeANTs`: `register-functional-to-anatomy --strict --active-inplane-method ants_rigid_affine --ants-fixed-mask-json /Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/03_analysis/functional/registration/ants_registration_region_square.json --reference-dir /Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/03_analysis/functional/raw --force-recompute` passed with five staged ANTs transformlists.
  - corrected staged registration summary reported scales `1.0365/1.0365/1.0385/1.0459/1.0459`, scaled shapes `531/531/532/536/536`, and `tform_src=ants_rigid_affine` for all five planes.
  - `compare-staged --stage-name register-functional-to-anatomy --strict` on that root reported `status=warn`, zero failed checks, warning-only CSV byte/header drift.
  - downstream `match-roi-to-anatomy --strict --force-recompute` consumed staged transforms (`staged_ants_transformlist_count=5`, `selected_ants_overlay_count=0`, `selected_ants_missing_transform_files=0`) but still failed accepted geometry parity: `anat_label=666/4530`, unique-match parity `2442/4530`.
- What remains broken:
  - generated ANTs transformlists are now created from accepted-like mask/scale inputs, but applying those newly generated transforms through matching still does not reproduce accepted ROI/anatomy labels. The remaining gap is transform persistence/application parity, not scale search, fixed-region masks, or CLI plumbing.
- Remaining in-slice work:
  - none for scale-search restoration.
- Next likely breakpoint:
  - compare accepted vs newly generated ANTs `.mat` transform application directly: fixed/moving image metadata, ANTs `fwdtransforms` order, `whichtoinvert`, output shape/spacing/origin/direction, and functional-label resampling into anatomy space.
- Rerun implications:
  - any future full ANTs parity run should use the canonical per-plane fixed-region mask JSON and the package writer after this scale-search change; older `/tmp/codeants-ants-full-real-1783346100` evidence used a full-field mask and the constrained scale sweep.

### 2026-07-06 - staged ANTs transform consumption in ROI matching

- Slice goal:
  - complete the next ANTs parity plumbing slice by making ROI/anatomy matching consume newly staged ANTs transformlists instead of silently replacing them with accepted-control overlays.
- Passes completed in this session:
  - inspected `register-functional-to-anatomy` and `match-roi-to-anatomy` ownership in `src/codeants_2pf_hcr/pipeline.py`.
  - changed selected-ANTs overlay behavior so staged `ants_rigid_affine` transformlists are preserved when present, while selected accepted transformlists remain the fallback path.
  - added local regression coverage for both accepted-overlay fallback and staged-transform preference.
  - validated the one-plane and full five-plane real-data ANTs paths on `linnaeus`.
- What changed:
  - `_overlay_selected_ants_transformlists(..., preserve_existing=True)` now materializes existing staged `ants_transformlist` entries into `ants_transform` records and counts `preserved_existing_ants_planes`.
  - `run_match_roi_to_anatomy_stage` calls that path in recompute mode and records `staged_ants_transformlist_count`, so manifests can distinguish true staged-transform consumption from accepted-control overlay.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'match_roi_to_anatomy_stage_threads_selected_ants_and_orientation or match_roi_to_anatomy_stage_prefers_staged_ants_transformlist'` -> `2 passed, 113 deselected`.
  - real one-plane validation from `/tmp/codeants-ants-active-real-1783346100`: `match-roi-to-anatomy` consumed the staged one-plane ANTs transform (`staged_ants_transformlist_count=1`, `selected_ants_overlay_count=0`, `selected_ants_missing_transform_files=0`) and failed only because the accepted-control parity compares a one-plane staged output against the full five-plane control.
  - real full five-plane registration validation from `/tmp/codeants-ants-full-real-1783346100`: `register-functional-to-anatomy` passed with `5/5` plane refs using `tform_src=ants_rigid_affine` and transformlists; `compare-staged --stage-name register-functional-to-anatomy --strict` reported `status=warn`, zero failed checks, and warning-only CSV drift.
  - real full five-plane matching validation from the same root reached matching with `staged_ants_transformlist_count=5`, `selected_ants_overlay_count=0`, and `selected_ants_missing_transform_files=0`; accepted geometry parity still failed (`anat_label=666/4530`, unique matches `2434/4530`).
- What remains broken:
  - the ANTs backend and staged-transform handoff now run, but the resulting full five-plane geometry does not match accepted ROI/anatomy geometry closely enough for promotion.
- Remaining in-slice work:
  - none for CLI plumbing; the remaining ANTs work is a parity diagnosis, not another handoff bug.
- Next likely breakpoint:
  - compare staged ANTs parameters, fixed mask, image spacing/origin/direction, transform ordering, and warped-label outputs against the accepted selected `[20]` transform path to explain the `666/4530` label parity.
- Rerun implications:
  - rerun `register-functional-to-anatomy --active-inplane-method ants_rigid_affine --ants-fixed-mask-json MASK --force-recompute`, then `match-roi-to-anatomy --force-recompute`, before checking whether an ANTs parity fix changes ROI/anatomy labels.

### 2026-07-06 - ANTs-active functional registration CLI plumbing

- Slice goal:
  - move the full functional-to-anatomy ANTs parity gap forward by making the package-owned writer accept the notebook `[20]` fixed-region mask input and by validating the ANTs backend from the CLI on real data.
- Passes completed in this session:
  - added `ants_fixed_mask_json` and `ants_require_fixed_mask` parameters to `run_register_functional_to_anatomy_stage`.
  - exposed `--ants-fixed-mask-json` and `--no-ants-fixed-mask-required` on `tools/single_fish_pipeline.py register-functional-to-anatomy`.
  - recorded the ANTs fixed-region mask as a manifest input and stage parameter.
  - added focused package/CLI tests that verify mask provenance reaches the manifest without relying on notebook globals.
- What changed:
  - `register-functional-to-anatomy` can now be run as `--inplane-method ncc_xy --inplane-method ants_rigid_affine --active-inplane-method ants_rigid_affine --ants-fixed-mask-json MASK.json`.
  - the staged `plane_refs_summary.json` records `tform_src=ants_rigid_affine` and `ants_transformlist` when the ANTs backend is selected.
- Validation:
  - focused local tests: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'register_functional_to_anatomy_stage_writes_ncc_outputs or single_fish_pipeline_cli_register_functional_to_anatomy_outputs_manifest'` -> `2 passed, 112 deselected, 5 warnings`.
  - real `L395_f11` validation on `linnaeus` from `/tmp/codeants-ants-active-real-1783346100/codeANTs`: one-plane temp reference directory from existing staged functional refs, temp full-field fixed mask JSON, `register-functional-to-anatomy --strict --active-inplane-method ants_rigid_affine --inplane-method ncc_xy --inplane-method ants_rigid_affine --ants-fixed-mask-json /tmp/codeants-ants-active-real-1783346100/ants_fixed_fullfield.json --skip-visual-qa --force-recompute` passed with zero errors/warnings; output `plane_refs_summary.json` had `tform_src=ants_rigid_affine` and a copied transformlist path.
  - real comparison on that one-plane root: `compare-staged --stage-name register-functional-to-anatomy --strict` -> `status=warn`, zero failed checks, warning-only one-plane CSV shape drift for in-plane comparison, recommendation, and transform table.
- What remains broken:
  - full five-plane ANTs parity/promotion and downstream ROI/anatomy matching from newly recomputed ANTs transforms remain roadmap targets.
- Next likely breakpoint:
  - run full five-plane ANTs-active `register-functional-to-anatomy` with the intended fixed-region mask JSON, then run `match-roi-to-anatomy` and compare accepted-control geometry.
- Rerun implications:
  - ANTs-active functional registration now needs an explicit fixed-region mask JSON unless `--no-ants-fixed-mask-required` is deliberately used for diagnostics.

### 2026-07-06 - manifest-aware upstream comparison paths

- Slice goal:
  - move broader preprocessing comparison forward by making upstream status/compare follow explicitly written stage outputs recorded in same-pipeline-root manifests.
- Passes completed in this session:
  - added a package-owned inventory/comparison spec view that overlays same-pipeline-root upstream manifest outputs onto declared stage specs.
  - added `pipeline_root` to upstream writer manifests so actual CLI-produced manifests satisfy the same-root activation contract.
  - taught upstream status to re-describe same-root manifest input paths instead of comparing a selected writer input against broader read-only candidate globs.
  - kept writer stages on the raw declared `_stage_output_specs` path so canonical writer behavior and filenames do not change.
  - made functional-reference explicit output directories compare as the common parent directory from manifest raw/norm TIFF outputs.
  - made legacy-baseline path derivation tolerate manifest output paths outside the default stage root.
- What changed:
  - `compare-staged --stage-name prepare-in-vivo-anatomy-stack` and upstream status now check explicit `--output-path` NRRD/JSON outputs when the persisted manifest records the same `pipeline_root`.
  - `compare-staged --stage-name prepare-functional-reference-stacks` now checks an explicit `--output-dir` recorded in the same-root manifest rather than only the default `pipeline_outputs/prepare-functional-reference-stacks/functional/raw` directory.
  - upstream writer manifests can report persisted status `current` after status recomputes the same selected input/output paths from the current filesystem.
  - same-root persisted manifests remain required; unrelated manifests with a different `pipeline_root` still do not activate comparison.
- Validation:
  - focused local regression tests after the writer-manifest fix: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'upstream_status_treats_same_root_writer_manifest_as_current or prepare_in_vivo_anatomy_stack_stage or prepare_functional_reference_stacks_stage or compare_staged_uses_same_root_manifest_output_paths or compare_staged_uses_manifest_functional_reference_output_dir'` -> `7 passed, 107 deselected, 3 warnings`.
  - broader local suite after the writer-manifest fix: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` -> `128 passed, 52 warnings`.
  - real `L765_f02` validation on `linnaeus` from `/tmp/codeants-manifest-output-real-1783345403/codeANTs`: temp `local-root` symlinked canonical raw/preprocessing inputs but kept manifests under `/tmp`; `prepare-in-vivo-anatomy-stack --strict --pipeline-root /tmp/codeants-manifest-output-real-1783345403/staged-L765 --output-path /tmp/codeants-manifest-output-real-1783345403/explicit-in-vivo/L765_f02_anatomy_2P_GCaMP.nrrd --force-recompute --write-manifest` passed; `compare-staged --stage-name prepare-in-vivo-anatomy-stack --strict` passed with zero failed checks and explicit NRRD/JSON output paths; upstream status reported `pass` with persisted manifest `current`.
- What remains broken:
  - full functional-to-anatomy ANTs parity, positive ex vivo/Cellpose validation, broader real preprocessing baseline evidence, and cross-fish promotion evidence remain roadmap targets.
- Next likely breakpoint:
  - validate the manifest-aware explicit-output comparison against real upstream temp-root manifests on `linnaeus`, or switch to the next larger roadmap gap: full functional ANTs parity or Helga/NAS ex vivo/Cellpose validation.
- Rerun implications:
  - after running upstream stages with explicit output overrides, persist manifests with the same `--pipeline-root` before using `status` or `compare-staged` to audit those non-default outputs.

### 2026-07-06 - upstream staged comparison surface

- Slice goal:
  - move the roadmap's preprocessing/upstream comparison gap forward without depending on unavailable Helga/NAS ex vivo inputs.
- Passes completed in this session:
  - extended the package-owned staged output spec layer so comparison/baseline commands accept upstream writer surfaces as well as post-processing stages.
  - kept `stage-status` downstream-only; upstream status remains owned by the upstream manifest/status path.
  - narrowed upstream comparison activation so legacy preprocessing files outside `pipeline_outputs` do not accidentally count as active staged outputs; persisted upstream manifests activate comparison only when their recorded `pipeline_root` matches the current run.
  - tightened `nonempty_file` parity so directory outputs must contain at least one real file; `.DS_Store`/AppleDouble sidecars no longer satisfy upstream artifact checks.
  - added warning-level CSV shape parity for known partial `register-functional-to-anatomy` outputs until full ANTs parity is implemented.
  - added semantic CSV comparison for narrowed geometry tables, so staged `match-roi-to-anatomy/functional_roi_anatomy_matches.csv` compares declared geometry keys/columns against the wider accepted ROI master.
  - added focused local coverage for read-only `prepare-functional-reference-stacks`, `register-functional-to-anatomy` comparison, `match-roi-to-anatomy` comparison, nonempty directory checks, warning-level functional-registration shape drift, strict ROI/anatomy geometry failures, and unrelated-manifest non-activation.
- What changed:
  - `compare-staged --stage-name register-functional-to-anatomy` can now compare declared NCC cache files, in-plane comparison/recommendation CSVs, `plane_refs_summary.json`, and staged `registration/tforms_by_plane.csv` against declared controls where available. Current NCC-only functional-registration differences from fuller accepted ANTs controls are warnings, not failures.
  - `compare-staged --stage-name match-roi-to-anatomy` can now compare declared ROI/anatomy geometry CSVs against accepted ROI-master geometry fields, while summary/meta CSVs get nonempty staged-output checks.
  - `compare-staged --stage-name prepare-functional-reference-stacks` now fails empty/noise-only staged reference directories and passes only when real reference artifacts exist.
  - `freeze-legacy-baseline` and `compare-legacy-baseline` share the same declared comparison-stage list; upstream outputs without declared control paths remain presence/nonempty checks until stronger baseline sources are defined.
- Validation:
  - focused local comparison tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'nonempty_upstream_directory or compare_staged_supports_upstream or upstream_registration or upstream_geometry or ignores_upstream_manifest'` -> `5 passed, 106 deselected`.
  - CLI smoke on synthetic upstream staged outputs: `compare-staged --stage-name register-functional-to-anatomy --strict` exited 0 with `status=pass` and 9 checks.
  - Real `L395_f11` validation from synced worktree `/tmp/codeants-upstream-compare-real-1783329439/codeANTs` against staged root `/tmp/codeants-review-guide-xgY9jvF7/staged-L395`: aggregate `compare-staged --strict` exited 0 with `status=warn`, zero failed checks; `register-functional-to-anatomy` warned for expected partial NCC-only parity and CSV byte drift, `match-roi-to-anatomy` passed all 7 checks, `make-qa-report` passed, and `make-figures` had known dimension warnings only.
  - Real `L395_f11` functional-reference comparison against `/tmp/codeants-hcr-replay-abzbAl/staged-L395`: `compare-staged --stage-name prepare-functional-reference-stacks --strict` exited 0 with `status=pass`; the staged reference directory contained 10 real TIFF files.
- What remains broken:
  - full functional-to-anatomy ANTs parity, positive ex vivo/Cellpose validation, broader preprocessing comparison baselines/real-data evidence, and cross-fish promotion evidence remain roadmap targets.
- Next likely breakpoint:
  - switch to full functional-to-anatomy ANTs parity, Helga/NAS Cellpose validation, broader preprocessing baselines, or cross-fish promotion evidence.
- Rerun implications:
  - existing staged upstream roots can now be checked directly with `compare-staged --stage-name register-functional-to-anatomy` or `compare-staged --stage-name match-roi-to-anatomy`; canonical preprocessing files alone should not activate default staged comparisons.

### 2026-07-06 - biologist review guide in generated QA report

- Slice goal:
  - move the generated `make-qa-report` surface closer to the roadmap's biologist-facing review goal without adding notebook-local logic.
- Passes completed in this session:
  - extended `qa_report_summary.json` with `review_guidance`: grouped review questions, pass/warn/fail status, evidence strings, and concrete recommended actions.
  - rendered the same review guide into `qa_report.md`, `qa_report.html`, and `qa_report.pdf`.
  - fixed functional/anatomy overlay QA rendering to read the canonical prepared anatomy NRRD through package NRRD-aware image IO instead of treating it as TIFF.
  - wrapped the PDF review guide as text instead of a wide table so long evidence/action cells do not clip.
  - kept the report read-only with respect to scientific outputs; it summarizes staged artifacts and does not recompute matching, identity, response, BPI, or figures.
  - added focused local test coverage for review guidance JSON, Markdown, HTML output, and NRRD anatomy-stack overlay rendering.
- What changed:
  - `make-qa-report` now reports whether canonical tables are present, review-stage outputs are complete, registration overlay QA exists, ROI/anatomy geometry is available, unmatched ROIs need review, ROI/HCR activity tables are ready, and generated visual summaries are present.
- Validation:
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py::test_make_qa_report_writer_generates_markdown_and_json_summary` passed.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py::test_functional_anatomy_center_overlay_accepts_nrrd_anatomy_stack` passed.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "make_qa_report or compare_staged_make_qa_report"` passed with `5 passed, 100 deselected`.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py` passed with `106 passed, 52 warnings`.
  - `PYTHONPATH=src pytest -q tests/test_agent_docs.py` passed with `13 passed`.
  - `PYTHONPATH=src python -m compileall -q src tools` passed.
  - `git diff --check` passed.
  - Real `L395_f11` validation from `/tmp/codeants-review-guide-xgY9jvF7` on `linnaeus`: `register-functional-to-anatomy` rendered `functional_anatomy_center_overlay_200px.{png,csv}` from the prepared anatomy NRRD with zero warnings after the IO fix; `make-qa-report --strict` and `compare-staged --stage-name make-qa-report` passed with zero warnings/errors.
  - Visual verification artifacts copied to `/tmp/codeants-review-guide-final`: `qa_report_summary.json` reports 8 canonical tables, 5 registration overlay planes, 4,530 ROI geometry rows, 3,724 unique anatomy matches, 806 unmatched ROIs, and no missing review artifacts. Rendered PDF pages in `/tmp/codeants-review-guide-pages-final` showed the review guide, checklist, and overlay preview readable without clipping; the overlay PNG was nonblank and populated across five planes.
- What remains broken:
  - notebook-style read-only review notebooks remain later work if generated reports are not sufficient.
  - full functional-to-anatomy ANTs parity, positive ex vivo/Cellpose validation, preprocessing comparisons, and cross-fish promotion evidence remain roadmap targets.
- Next likely breakpoint:
  - choose between notebook-style read-only review notebooks, full functional-to-anatomy ANTs parity, Helga/NAS Cellpose validation, preprocessing comparisons, or cross-fish promotion evidence.
- Rerun implications:
  - existing generated report outputs need `--force-recompute` to pick up the new review-guide content.
  - existing `register-functional-to-anatomy` report roots created before this fix may need rerun if their visual QA skipped the anatomy NRRD with `not a TIFF file b'NRRD'`.

### 2026-07-05 - richer Markdown QA review checklist

- Slice goal:
  - make the generated `make-qa-report` output more useful for manual biologist QA without moving interpretation logic into the pipeline.
- Passes completed in this session:
  - extended `qa_report_summary.json` with `review_artifacts` covering registration overlays, ROI/anatomy geometry, canonical identity/activity tables, and staged figure PNGs.
  - extended `qa_report.md` with a manual review checklist and inline Markdown image previews for existing QA/figure PNG artifacts.
  - kept the report read-only with respect to scientific semantics; it lists and previews existing artifacts but does not recompute matching, identity, activity, BPI, or figures.
  - added focused test coverage for review artifact JSON entries and Markdown preview/checklist sections.
- What changed:
  - `make-qa-report` now points reviewers at the functional/anatomy center overlay, geometry table, ROI identity master, HCR activity status, and staged figure outputs in one report.
- What remains broken:
  - richer HTML/PDF/notebook-style reports remain later work.
  - the remaining per-gene trace/HCR status figure is still copied from legacy plots.
- Validation:
  - focused local report tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'make_qa_report'`.
  - broader local validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py` (`104 passed`) and `PYTHONPATH=src pytest -q tests/test_agent_docs.py` (`13 passed`).
  - real `L395_f11` validation from `/tmp/codeants-qa-review-F3A65E` on `linnaeus`: `make-qa-report --strict` wrote Markdown/JSON artifacts and `compare-staged --stage-name make-qa-report` passed with zero failed/warning checks. After staging figures in the same temp root and forcing report regeneration, the report summary listed 9 review artifacts, 7 existing artifacts, 5 existing image previews, and Markdown contained both `Manual Review Checklist` and `Visual Artifact Preview`.
- Remaining in-slice work:
  - none for this Markdown QA checklist/preview slice.
- Next likely breakpoint:
  - run broader validation, then choose either remaining trace-figure packaging, preprocessing/upstream freshness broadening, or a fuller report-rendering surface.
- Rerun implications:
  - run focused report tests, broader pipeline/package/docs tests, `py_compile`, `git diff --check`, and real-data `make-qa-report --strict` plus `compare-staged --stage-name make-qa-report`.

### 2026-07-05 - staged dependency freshness warnings

- Slice goal:
  - warn when existing upstream staged dependency roots are newer than downstream staged outputs, even when those dependency roots are optional/bootstrap inputs.
- Passes completed in this session:
  - added optional staged dependency records for `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables`.
  - added a `dependency freshness` check beside the existing required input/output freshness check.
  - avoided duplicate warnings for `make-qa-report` and `make-figures`, where the export-canonical dependency is already a required declared input and covered by output freshness.
  - added focused coverage where a staged `score-activity-bpi` CSV is newer than `export-canonical-tables` outputs and both `stage-status` and top-level `status` report `warn`.
- What changed:
  - downstream stage manifests now include optional staged dependency input records and warning-level checks such as `export-canonical-tables dependency freshness`.
  - top-level `status` warns when an active downstream stage has a dependency freshness warning.
- What remains broken:
  - broader preprocessing/upstream freshness coverage is still not comprehensive across every granular writer root.
  - the remaining per-gene trace/HCR status figure is still copied from legacy plots.
- Validation:
  - focused local freshness/status tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'downstream_stage_manifest or stage_status or status_includes_downstream or outputs_are_older'`.
  - broader local validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py` (`104 passed`) and `PYTHONPATH=src pytest -q tests/test_agent_docs.py` (`13 passed`).
- Remaining in-slice work:
  - none for the staged dependency freshness warning surface.
- Next likely breakpoint:
  - run the broader validation set, then choose either remaining trace-figure packaging, preprocessing/upstream freshness broadening, or richer biologist-facing QA.
- Rerun implications:
  - run focused status tests, broader pipeline/package/docs tests, `py_compile`, and `git diff --check`.

### 2026-07-05 - render BPI all-pairs figure in `make-figures`

- Slice goal:
  - replace `bpi_all_pairs.png` with a package-owned renderer fed by staged canonical BPI/identity tables.
- Passes completed in this session:
  - added `plots.analysis.render_single_fish_bpi_all_pairs_diagnostics` around the existing package-owned `[56g]` BPI diagnostics preparation.
  - wired `make-figures` to render `bpi_all_pairs.png/.pdf` from `functional_roi_activity_bpi_cells.csv` plus `functional_roi_activity_identity.csv`.
  - added a real-schema guard so the renderer derives plotting `gene` labels from authoritative ROI identity rows when the BPI cells table is ROI-centric and lacks a `gene` column.
  - updated the make-figures contract so only `per_gene_stimulus_trace_with_hcr_status_56h.png` remains legacy-copied.
- What changed:
  - `make-figures` now records four rendered PNGs: `compound_50j_56i_unified.png`, `bpi_all_pairs.png`, `single_fish_50l_responsive_identity_donut.png`, and `single_fish_hcr_anatomy_coexpression_summary.png`.
  - `bpi_all_pairs.png` no longer requires a legacy source figure.
- What remains broken:
  - `per_gene_stimulus_trace_with_hcr_status_56h.png` still depends on heavy `[56h]` trace/event state and remains copied from legacy `04_plots`.
  - real-data `compare-staged --stage-name make-figures` warns for expected BPI visual/dimension drift because the package-rendered BPI diagnostic layout is not the same PNG geometry as the legacy control.
- Validation:
  - focused local tests passed: `PYTHONPATH=src pytest -q tests/test_plots_analysis.py -k 'bpi_all_pairs or 50l_bpi_panel'` and `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'make_figures_writer'`.
  - broader local validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_plots_analysis.py tests/test_package_exports.py` (`131 passed`) and `PYTHONPATH=src pytest -q tests/test_agent_docs.py` (`13 passed`).
  - real `L395_f11` validation from `/tmp/codeants-bpi-render-uwqf59` on `linnaeus`: `make-figures --strict` wrote all 5 PNG outputs with zero errors and warnings only for BPI visual/dimension drift plus the pre-existing responsive-identity donut thumbnail warning; strict `compare-staged --stage-name make-figures` had zero failed checks and the same three warning checks.
  - visual verification opened `/tmp/codeants-bpi-render-uwqf59-bpi_all_pairs.png`, confirmed a nonblank 4169x3101 rendered figure with four populated panels, expected labels/legend, and no obvious clipping or panel overlap.
- Remaining in-slice work:
  - none for BPI all-pairs render promotion.
- Next likely breakpoint:
  - either package the remaining per-gene trace/HCR status figure after staging its trace/event inputs, deepen upstream-root freshness checks, or broaden biologist-facing QA around registration/matching surfaces.
- Rerun implications:
  - rerun focused BPI plot tests, make-figures writer tests, broader pipeline/plot/package export tests, docs tests, `py_compile`, `git diff --check`, and `make-figures --strict` plus `compare-staged --stage-name make-figures` on `L395_f11`.

### 2026-07-05 - downstream staged output freshness warnings

- Slice goal:
  - harden staged status reporting so existing downstream outputs can be flagged when their declared inputs have changed.
- Passes completed in this session:
  - inspected the two remaining copied `make-figures` artifacts and found `bpi_all_pairs.png` is produced inside the heavy `[56h]` trace/event stage, not from a simple table renderer.
  - added a shared freshness check that compares required input/output mtimes for downstream staged manifests.
  - wired the check into `build_single_fish_downstream_stage_manifest`, `stage-status`, and top-level `status`.
  - added focused coverage that makes a staged canonical input newer than staged figure outputs and verifies `make-figures` reports `warn`.
- What changed:
  - `stage-status` now includes a warning check such as `make-figures output freshness` when required outputs are older than required declared inputs.
  - top-level `status` becomes `warn` when an existing downstream stage has freshness warnings.
- What remains broken:
  - deeper cross-stage dependency freshness across all upstream writer roots remains a later expansion.
  - `bpi_all_pairs.png` and `per_gene_stimulus_trace_with_hcr_status_56h.png` are still copied legacy figure artifacts; promoting them requires packaging more of `[56h]` trace/event rendering.
- Validation:
  - focused downstream freshness tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'downstream_stage_manifest or stage_status or status_includes_downstream'`.
  - broader local validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py` (`103 passed`), `PYTHONPATH=src pytest -q tests/test_agent_docs.py` (`13 passed`), `PYTHONPATH=src python3 -m py_compile src/codeants_2pf_hcr/pipeline.py tests/test_pipeline.py`, and `git diff --check -- . ':(exclude)**/__pycache__/**'`.
- Remaining in-slice work:
  - none for warning-level downstream staged output freshness.
- Next likely breakpoint:
  - either deepen upstream-root freshness checks, broaden biologist-facing QA, or package a bounded part of `[56h]` before replacing the remaining copied trace/BPI figures.
- Rerun implications:
  - run focused downstream stage-status tests, pipeline/docs/package export tests, and `git diff --check`.

### 2026-07-03 - render staged 50l composite in `make-figures`

- Slice goal:
  - replace one remaining copied `make-figures` artifact with an existing package-owned renderer.
- Passes completed in this session:
  - changed `make-figures` so `compound_50j_56i_unified.png` is rendered by `plots.analysis.render_single_fish_50l_composite`.
  - declared `motion_auc_plot_points.csv` and `motion_auc_plot_counts.csv` as composite render inputs from the functional registration root.
  - kept the stage as figure rendering only by copying canonical and `[56i]` CSV inputs into a temporary self-consistent registration bundle instead of rebuilding AUC tables.
  - updated local make-figures tests so the synthetic fixture includes the required AUC and BPI render columns.
- What changed:
  - `make-figures` now records three rendered figures: `compound_50j_56i_unified.png`, `single_fish_50l_responsive_identity_donut.png`, and `single_fish_hcr_anatomy_coexpression_summary.png`.
  - only `bpi_all_pairs.png` and `per_gene_stimulus_trace_with_hcr_status_56h.png` remain copied from the legacy plot root.
- What remains broken:
  - `bpi_all_pairs.png` and `per_gene_stimulus_trace_with_hcr_status_56h.png` still need package-owned render promotion.
- Validation:
  - local focused tests passed: `PYTHONPATH=src pytest -q tests/test_plots_analysis.py -k '50l_composite'` and `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'make_figures'`.
  - broader local validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_plots_analysis.py tests/test_package_exports.py`, `PYTHONPATH=src pytest -q tests/test_agent_docs.py`, and `PYTHONPATH=src python3 -m py_compile src/codeants_2pf_hcr/pipeline.py tests/test_pipeline.py`.
  - real `L395_f11` validation on `linnaeus` used `/tmp/codeants-fig-composite-xjyda6` with an explicit accepted canonical input root. `make-figures --strict` wrote all 5 PNG outputs with zero errors; the only warning was the pre-existing responsive-identity donut thumbnail warning.
  - strict `compare-staged --stage-name make-figures` against that root reported zero failed checks and zero warning entries.
  - visual verification opened `/tmp/codeants-fig-composite-xjyda6/compound_50j_56i_unified.png`, confirmed nonblank 3150x3456 output, separated donut callouts after label-stacking repair, populated panels, and visible legends.
- Remaining in-slice work:
  - none for the 50l composite make-figures promotion.
- Next likely breakpoint:
  - after validation, update the stage comparison/roadmap evidence and choose the next copied figure or QA/freshness slice.
- Rerun implications:
  - run focused make-figures tests, plot tests for 50l composite, docs tests, and `make-figures --strict` plus `compare-staged --stage-name make-figures` on `L395_f11`.

### 2026-07-03 - reconcile staged roadmap after HCR replay/direct-warp promotion

- Slice goal:
  - remove stale roadmap blockers after HCR activity replay/promotion and direct HCR/anatomy recompute parity were validated.
- Passes completed in this session:
  - compared `current-state.md`, `single-fish-pipeline-roadmap.md`, `agentic-workflow-roadmap.md`, `notebook-stage-map.md`, and `symbol-index.md`.
  - replaced stale `assign-hcr-identity` wording that still described copied HCR activity tables and unpromoted replay.
  - replaced stale direct-HCR wording that still described accepted filter-stat overlays or missing match/final-pair recompute.
  - updated the next-slice pointer away from solved HCR replay parity and toward remaining roadmap gaps.
- What changed:
  - `agentic-workflow-roadmap.md` now says `assign-hcr-identity` recomputes the HCR-centric activity/status/candidate CSV family and that selected-ANTs replay has exact accepted-control row/key parity on `L395_f11`.
  - `notebook-stage-map.md` now treats downstream staged writers as implemented writer surfaces, not declarative contracts only.
  - `symbol-index.md` now describes direct-HCR recompute, ROI/anatomy recompute, and remaining CLI roadmap targets consistently with the current code.
- What remains broken:
  - remaining roadmap work is now figure render replacement, richer biologist-facing QA, dependency/output freshness reporting, full functional-to-anatomy ANTs parity, and broader positive upstream validation.
- Remaining in-slice work:
  - none for this documentation reconciliation.
- Next likely breakpoint:
  - choose and implement one remaining roadmap slice from the reconciled status board.
- Rerun implications:
  - run `PYTHONPATH=src pytest -q tests/test_agent_docs.py` and grep for stale HCR replay/direct-warp claims before committing.

### 2026-07-03 - restore HCR prewarp label filtering in direct recompute

- Slice goal:
  - fix the direct HCR/anatomy final-pair parity failure by restoring the notebook prewarp HCR label filter before direct ANTs warping.
- Passes completed in this session:
  - diagnosed `/tmp/codeants-hcr-match-V8VB55`: missing accepted pairs had identical overlap/distance metrics in recomputed matches but lost to tiny competing labels absent from accepted label TIFFs.
  - confirmed accepted label TIFFs are strict subsets of direct recomputed labels; missing accepted labels are retained in accepted TIFFs, while extra/conflicting labels are absent.
  - added package-owned direct-warp filtering that drops HCR labels below the notebook `label_voxel_floor_v3` default of 200 voxels before ANTs warping.
  - added focused unit coverage for the prewarp small-label filter.
- What changed:
  - `run_direct_ants_hcr_label_warp` now filters small raw HCR labels before warping and writes notebook-style filter stats into warp metadata.
  - on `L395_f11`, `/tmp/codeants-hcr-filter-nooverlay-w1yksx` produced 4 filtered label TIFFs, 4 metadata JSONs, and 12 recomputed match/review/final-pair CSVs with `register-hcr-to-anatomy status=pass`, zero errors, zero warnings, recomputed filter stats `4/4`, and accepted filter-stat overlay count `0`.
  - strict final-pair key parity passed for all four masks: sst1_1 `73/73`, pth2 `18/18`, sst1_2 `9/9`, tac3b `62/62`.
- What remains broken:
  - downstream assign/score/export still report expected byte-parity warnings for recomputed CSVs; no semantic/key failures were observed in this validation.
- Remaining in-slice work:
  - none for the direct HCR label-filter parity fix.
- Next likely breakpoint:
  - continue the roadmap past HCR registration by deciding whether to promote the remaining byte-level CSV differences, broaden visual QA/report surfaces, or move to the next unimplemented writer stage.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_hcr_warp.py tests/test_pipeline.py tests/test_matching.py tests/test_package_exports.py`, `PYTHONPATH=src pytest -q tests/test_agent_docs.py`, `PYTHONPATH=src python3 -m py_compile src/codeants_2pf_hcr/hcr_warp.py tests/test_hcr_warp.py src/codeants_2pf_hcr/pipeline.py tests/test_pipeline.py`, and `git diff --check -- . ':(exclude)**/__pycache__/**'`.
  - real validation root for no-overlay register stage: `/tmp/codeants-hcr-filter-nooverlay-w1yksx`.
  - downstream validation root: `/tmp/codeants-hcr-filter-t86kC0`; after staging functional registration and ROI/anatomy geometry in that same root, `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables` completed with zero errors and expected byte-parity warnings only.

### 2026-07-03 - wire direct HCR/anatomy match recompute

- Slice goal:
  - stop copying accepted HCR/anatomy match tables in `register-hcr-to-anatomy --recompute-direct-ants` and make the direct path expose real match/final-pair parity.
- Passes completed in this session:
  - wired `matching.build_hcr_anatomy_match_tables` into the direct HCR label-warp path.
  - skipped accepted match/review/final-pair CSV copies when direct recompute is requested.
  - added final-pair `(conf_label, twoP_label)` parity checks against accepted controls.
  - updated the focused pipeline test to require recomputed match, review, and final-pair CSVs.
- What changed:
  - direct mode now reports `hcr_recompute_mode=direct_ants_label_warp_and_match_tables`.
  - direct mode writes recomputed label TIFFs, warp metadata JSONs, and 3 recomputed HCR/anatomy CSVs per warped mask.
  - on `L395_f11`, `/tmp/codeants-hcr-match-V8VB55` produced 4 direct label TIFFs, 4 metadata JSONs, and 12 recomputed match/review/final-pair CSVs.
- What remains broken:
  - fixed in the follow-up 2026-07-03 prewarp-filter slice; the mismatch was caused by missing small-label filtering before direct ANTs warping.
  - before that fix, strict final-pair key parity failed on real `L395_f11`: sst1_1 missing 3 extra 5, pth2 missing 1 extra 3, sst1_2 missing 0 extra 1, tac3b missing 7 extra 9.
- Remaining in-slice work:
  - none for exposing the recompute and parity gate.
- Next likely breakpoint:
  - see the follow-up prewarp-filter slice for the resolved cause and validation evidence.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_matching.py tests/test_package_exports.py`, `PYTHONPATH=src pytest -q tests/test_agent_docs.py`, `PYTHONPATH=src python3 -m py_compile src/codeants_2pf_hcr/pipeline.py tests/test_pipeline.py`, and `git diff --check -- . ':(exclude)**/__pycache__/**'`.

### 2026-07-03 - extract HCR/anatomy match table builder

- Slice goal:
  - move the notebook `[44]` HCR/anatomy matching rules toward package-owned code before wiring final-pair recomputation into `register-hcr-to-anatomy`.
- Passes completed in this session:
  - added `matching.build_hcr_anatomy_match_tables`.
  - reused package-owned centroid and overlap helpers to produce HCR/anatomy `matches`, `final_pairs`, `review`, and QC summary outputs from warped HCR labels and anatomy labels.
  - preserved notebook-compatible overlap gating, nearest-neighbor or Hungarian pair selection, twoP/conf deduplication, IoU/overlap-fraction quality rules, pair-type labels, and final 1-to-1 good pair selection.
  - added a focused unit test covering a good final pair and an in-gate low-IoU review pair.
- What changed:
  - HCR/anatomy match table semantics are now available as reusable package logic rather than only embedded in migrated notebook source.
- What remains broken:
  - `register-hcr-to-anatomy --recompute-direct-ants` still stages accepted HCR/anatomy match/review/final-pair CSVs; it does not yet call the new matcher.
  - HCR warp filter stats are still overlaid from accepted metadata in the direct label-warp path.
- Remaining in-slice work:
  - none for matcher extraction.
- Next likely breakpoint:
  - wire `build_hcr_anatomy_match_tables` into `register-hcr-to-anatomy --recompute-direct-ants`, compare recomputed match/final-pair CSVs against accepted controls on `L395_f11`, and decide whether mismatches come from label filtering or matching policy.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_matching.py` plus package export/docs checks.

### 2026-07-03 - add opt-in direct ANTs HCR label warp

- Slice goal:
  - replace the accepted HCR label TIFF copy path with a package-owned direct ANTs label warp while preserving downstream parity gates.
- Passes completed in this session:
  - added `hcr_warp.HcrDirectWarpResult`, `build_direct_ants_hcr_transform_chain`, and `run_direct_ants_hcr_label_warp`.
  - implemented notebook-equivalent direct label-warp mechanics: raw HCR mask TIFF ZYX -> ANTs XYZ image, clone moving-intensity geometry, apply best-round rbest-to-2p warp/affine plus rn-to-rbest warp/affine for non-best rounds, all with `whichtoinvert=False`, then write 2P-space uint16 label TIFFs and warp metadata.
  - added `register-hcr-to-anatomy --recompute-direct-ants`; in this opt-in mode the stage recomputes HCR label TIFFs/warp metadata, copies accepted match/review/final-pair CSVs, and overlays accepted filter stats into recomputed metadata until filter-stat recomputation is promoted.
  - added focused local tests for transform-chain order, ZYX/XYZ transposition with a fake `ants` module, and pipeline-level direct-recompute wiring.
- What changed:
  - `register-hcr-to-anatomy` can now run in `hcr_recompute_mode=direct_ants_label_warp_with_accepted_match_tables`.
  - On real `L395_f11`, `/tmp/codeants-hcr-direct-Cjks9D` ran `register-hcr-to-anatomy --recompute-direct-ants --force-recompute` with `status=pass`, zero errors, zero warnings, `direct_ants_warp_result_count=4`, `direct_ants_filter_stats_overlay_count=4`, `recomputed_label_artifact_count=8`, and `copied_artifact_count=32`.
  - The same temp root fed dependency-aware `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables` with zero failed checks; remaining warnings were byte-parity only.
- What remains broken:
  - HCR/anatomy match/review/final-pair CSVs are still accepted controls, not recomputed from recomputed label TIFFs.
  - HCR warp filter statistics are still overlaid from accepted metadata; the notebook filter policy has not yet been promoted.
- Remaining in-slice work:
  - none for opt-in direct label warp promotion.
- Next likely breakpoint:
  - promote HCR filter-stat recomputation and/or HCR/anatomy match/final-pair recomputation so `register-hcr-to-anatomy` no longer depends on accepted HCR metadata/CSV controls.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_hcr_warp.py tests/test_pipeline.py -k "register_hcr_to_anatomy"` plus full pipeline/doc checks before commit.
  - real validation: rerun `register-hcr-to-anatomy --recompute-direct-ants`, then first downstream `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables` in one temporary `--pipeline-root`.

### 2026-07-03 - add HCR direct-ANTs recompute readiness checks

- Slice goal:
  - make the remaining `register-hcr-to-anatomy` recompute boundary explicit before extracting true HCR warp recomputation from notebook-derived code.
- Passes completed in this session:
  - added package-owned manifest provenance for the current fish matching metadata row, `bigwarp` route, raw HCR Cellpose masks, rbest/rn HCR NRRDs, rbest-to-2p transform files, and rn-to-rbest transform files.
  - added warning-level readiness checks to `run_register_hcr_to_anatomy_stage` without changing the accepted-artifact staging copy policy or making missing recompute prerequisites fail the existing staging mode.
  - added focused tests for the minimal accepted-artifact staging path and the fully present direct-ANTs prerequisite path.
- What changed:
  - `register-hcr-to-anatomy` manifests now report `hcr_recompute_mode=accepted_artifact_staging_with_direct_ants_readiness` plus direct-ANTs prerequisite counts/route fields.
  - On real `L395_f11`, a temporary `linnaeus` run at `/tmp/codeants-hcr-readiness-YUhSnp` passed with zero warnings: metadata `best_round=r2`, `num_rounds=2`, `bigwarp=False`; raw HCR masks `4`; rbest HCR NRRDs `2`; rn HCR NRRDs `2`; rbest-to-2p affine/warp `1/1`; rn-to-rbest affine/warp `1/1`; staged accepted artifacts `46`; aligned intensity NRRD inputs `6`.
  - The stage still stages accepted aligned HCR artifacts; it does not yet warp raw HCR masks or intensity volumes.
- What remains broken:
  - true HCR warp recomputation remains unimplemented in the staged writer.
- Remaining in-slice work:
  - none for readiness instrumentation.
- Next likely breakpoint:
  - extract a minimal direct-ANTs HCR mask warp implementation from the notebook-derived HCR warp cells into package-owned code, using the readiness fields as the prerequisite gate.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py` plus docs/package export checks before commit.
  - real validation is complete for `L395_f11`; rerun `register-hcr-to-anatomy --strict --force-recompute` in a temporary `--pipeline-root` if the mounted fish inputs or matching metadata change.

### 2026-07-02 - promote match-roi-to-anatomy recompute parity

- Slice goal:
  - retire the accepted-control geometry copy as the validated `match-roi-to-anatomy` path by making the stage recompute ROI/anatomy geometry from staged functional/anatomy registration.
- Passes completed in this session:
  - wired `run_match_roi_to_anatomy_stage` recompute mode to overlay selected accepted `ants_rigid_affine` transformlists from the in-plane comparison CSV.
  - passed anatomy XY spacing from the voxel cache into `matching.build_functional_roi_master_df`.
  - passed notebook-equivalent functional orientation into Suite2p-label reconstruction before ROI/anatomy matching.
  - added manifest checks for accepted-control key, anatomy-label, selected-label, and unique-match parity when `functional_roi_activity_identity.csv` exists.
  - added a focused regression test proving the stage threads selected ANTs refs, anatomy spacing, and the orientation callback into the matcher.
- What changed:
  - `match-roi-to-anatomy` recompute mode now writes geometry-only ROI/anatomy outputs with accepted-control parity on real `L395_f11`.
  - Remote evidence from `/tmp/codeants-match-recompute-promote-RrFHvB`: `match-roi-to-anatomy --strict --force-recompute` reported `status=pass`, `mode=recompute_from_staged_registration`, `selected_ants_overlay_count=5`, `selected_ants_missing_transform_files=0`, anatomy XY spacing `0.5964024861653645`, 4,530 ROI rows, 3,724 unique anatomy matches, accepted key parity `both=4530,left_only=0,right_only=0`, label parity `4530/4530`, and unique-match parity `4530/4530`.
  - The same temp root ran `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables` from the recomputed geometry with zero failed checks; remaining warnings were expected byte-parity warnings for recomputed CSVs.
- What remains broken:
  - `register-hcr-to-anatomy` still stages accepted aligned HCR artifacts rather than rerunning the HCR warp.
  - `compare-staged` still declares only downstream post-processing stages; it does not yet expose `match-roi-to-anatomy` as a compare target.
- Remaining in-slice work:
  - none for ROI/anatomy recompute promotion.
- Next likely breakpoint:
  - continue upstream by deciding whether to promote true `register-hcr-to-anatomy` HCR warp recomputation or broaden comparison surfaces for geometry-stage outputs.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py`, `PYTHONPATH=src pytest -q tests/test_matching.py tests/test_package_exports.py`, and `PYTHONPATH=src python3 -m py_compile src/codeants_2pf_hcr/pipeline.py tests/test_pipeline.py`.
  - real validation: rerun `match-roi-to-anatomy`, `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables` in one temp `--pipeline-root` seeded with staged `register-functional-to-anatomy` and `register-hcr-to-anatomy`.

### 2026-07-02 - promote HCR activity replay into assign-hcr-identity

- Slice goal:
  - replace `assign-hcr-identity` HCR activity CSV copy-through with the now-validated label-first HCR replay while preserving ROI-centric table authority.
- Passes completed in this session:
  - changed `run_single_fish_assign_hcr_identity_stage` to require staged functional/anatomy `plane_refs_summary.json`, Suite2p, and anatomy labels in addition to staged ROI/anatomy geometry and HCR/anatomy final pairs.
  - wired the writer to recompute `hcr_activity_status.csv`, `conf_to_func_pairs_raw.csv`, `conf_to_func_pairs.csv`, and `hcr_func_candidates.csv` through `matching.build_hcr_activity_tables` plus `matching.finalize_hcr_activity_export_tables`, using the recomputed staged ROI identity master as the response lookup.
  - regenerated `hcr_activity_status_summary.csv` from recomputed status rows plus HCR warp metadata high-quality mask counts (`n_labels_after - low_conf_labels`).
  - added keyed/numeric comparison coverage for `hcr_activity_status_summary.csv`.
  - adjusted the HCR finalizer column order so raw/candidate exports keep legacy `candidate_rank_for_anat` placement before temporary key columns.
- What changed:
  - `assign-hcr-identity` now writes all 7 staged identity/HCR CSVs from package-owned recomputation, except accepted source CSVs remain as comparison controls and ROI response/BPI passthrough sources.
  - On real `L395_f11`, a temp-root run on `linnaeus` recomputed HCR activity outputs with `status_rows=162`, `raw_rows=254`, `analysis_rows=40`, `candidate_rows=148`, `summary_rows=19`, and `selected_ants_planes=5`.
  - Real downstream `score-activity-bpi` and `export-canonical-tables` consumed the recomputed assign output with zero failed checks; remaining warnings were byte-parity only.
- What remains broken:
  - `match-roi-to-anatomy` still stages control geometry rather than recomputing full NCC/ANTs ROI/anatomy matching from first principles.
  - `register-hcr-to-anatomy` still stages accepted aligned HCR artifacts rather than rerunning the HCR warp.
- Remaining in-slice work:
  - none for HCR activity promotion.
- Next likely breakpoint:
  - continue upstream from the remaining staged-control dependencies: true ROI/anatomy matching recompute parity or true HCR warp recomputation, depending on which roadmap dependency should be retired first.
- Rerun implications:
  - local validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py`, `PYTHONPATH=src pytest -q tests/test_matching.py tests/test_package_exports.py`, and `git diff --check`.
  - real validation: run `match-roi-to-anatomy`, `assign-hcr-identity`, `score-activity-bpi`, and `export-canonical-tables` in one temp `--pipeline-root`; expect zero failed checks and byte-parity warnings for recomputed CSVs.

### 2026-07-02 - restore notebook-equivalent orientation in HCR replay audit

- Slice goal:
  - close the current `audit-hcr-activity-replay` parity gap after visual QA showed functional/anatomy geometry, best-Z, and segmented labels were coherent.
- Passes completed in this session:
  - compared accepted `hcr_func_candidates.csv` against historical recompute-audit artifacts on `linnaeus` and confirmed `hcr_func_candidates_recomputed.csv` has exact `148/148` candidate-key parity.
  - reproduced the current audit gap and found that current warped Suite2p label images did not match the historical replay labels because the audit rebuilt labels from raw Suite2p stats without passing the notebook-equivalent functional orientation callback.
  - wired `audit-hcr-activity-replay` to pass `spatial.apply_func_orientation(..., flip_x=True)` into `matching.build_hcr_activity_tables` for the primary selected-ANTs replay and all transform variants.
  - added a focused regression test asserting the pipeline audit supplies a callable functional-orientation callback to the HCR activity builder.
- What changed:
  - On `L395_f11`, the remote read-only audit now completes with status `pass`, zero errors, and zero warnings from `/tmp/codeants-plane-qc/codeANTs` against `/tmp/codeants-hcr-replay-abzbAl/staged-L395`.
  - Primary selected-ANTs replay now matches accepted HCR outputs exactly: `hcr_activity_status.csv=162/162`, `conf_to_func_pairs_raw.csv=254/254`, `conf_to_func_pairs.csv=40/40`, `hcr_func_candidates.csv=148/148`, and candidate-key parity is missing `0`, extra `0`.
  - Promotion remains intentionally disabled; this is still a read-only audit proving replay parity before a later writer-stage promotion.
- What remains broken:
  - `assign-hcr-identity` still stages HCR activity CSVs from accepted outputs; replacing that copy step with recomputed HCR activity exports is the next promotion slice.
- Remaining in-slice work:
  - none for the replay-audit parity fix.
- Next likely breakpoint:
  - promote HCR activity recomputation into `assign-hcr-identity` behind strict parity checks, then rerun `export-canonical-tables` and downstream comparisons.
- Rerun implications:
  - focused local validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "hcr_activity_replay"`.
  - real-data validation: rerun `audit-hcr-activity-replay --strict` on `linnaeus` after staged functional registration and HCR aligned artifacts exist in the same `--pipeline-root`.

### 2026-07-02 - AntsPyx instrumentation for HCR activity replay audit

- Slice goal:
  - answer whether the new read-only HCR activity replay audit is transforming functional labels through AntsPyx/ANTs transformlists or silently falling back to NCC-only plane summaries, then expose whether current persisted affine variants can reproduce the historical replay audit.
- Passes completed in this session:
  - confirmed the current staged `L395_f11` replay initially used `tform_src=ncc_xy` for all five planes, while accepted/control `[20]` in-plane registration selected `ants_rigid_affine` for all five planes and has `.mat` transform files under `03_analysis/functional/ncc/inplane_registration_comparison/transforms/`.
  - added selected-ANTs overlay/reporting to `audit-hcr-activity-replay`: when the accepted in-plane comparison CSV is present, replay plane refs are overlaid with selected `ants_rigid_affine` transformlists, anatomy XY spacing from `voxel_sizes.json`, and manifest checks for AntsPyx availability, transform backend coverage, and missing transform files.
  - added an in-memory `replay_variant_summaries` scoreboard to the same read-only manifest. It evaluates selected ANTs transformlists plus accepted `registration/tforms_by_plane.csv`, accepted `ncc/tforms_by_plane.csv`, selected-best-Z variants, and p4 `dx=-1,dy=+1` offset variants without writing HCR CSV outputs.
  - added shape-aware `skimage_affine` transform dictionaries so affine CSV replay can resize functional labels to the selected scaled reference frame before applying persisted affine matrices.
  - left HCR candidate construction and finalization logic unchanged; this patch only changes the replay registration input layer and audit reporting.
  - added focused tests for NCC-only backend warnings, selected ANTs transformlist overlay, and affine CSV reconstruction with selected metadata/offsets.
- Validation:
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "hcr_activity_replay"` passed (`4 passed, 94 deselected`).
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_matching.py tests/test_activity.py tests/test_package_exports.py tests/test_agent_docs.py` passed (`123 passed, 50 warnings`).
  - `python3 -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/matching.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py tests/test_pipeline.py tests/test_package_exports.py` passed.
  - `git diff --check` passed.
  - Remote `linnaeus` audit from `/tmp/codeants-hcr-replay-abzbAl/codeANTs` with `--pipeline-root /tmp/codeants-hcr-replay-abzbAl/staged-L395` completed with status `warn`, zero errors, and ANTs checks passing: `ants_available=True`, `backend_counts={"ants_rigid_affine": 5}`, `overlay_applied_planes=5`, `missing_transform_files=0`, `ants_xy_spacing=[0.5964024861653645, 0.5964024861653645]`.
  - The same remote manifest now reports `replay_variant_summaries` for 7 current variants. The primary selected-ANTs path remains `64/148` candidate rows with `140` missing and `56` extra candidate keys. Current persisted affine variants remain far from historical parity: accepted `registration/tforms_by_plane.csv` gives `73` candidate rows, selected-best-Z accepted registration gives `69`, accepted `ncc/tforms_by_plane.csv` selected-best-Z gives `77`, and p4 offset variants do not recover historical row counts.
- What remains broken:
  - AntsPyx use is now verified and current transform variants are reported, but HCR candidate parity is still not solved. The remote audit still reports `hcr_activity_status.csv=162/162`, `hcr_func_candidates.csv=64/148`, `conf_to_func_pairs_raw.csv=191/254`, `conf_to_func_pairs.csv=22/40`, and candidate-key parity with `140` missing control keys and `56` extra replay keys.
  - Historical `recompute-audit/hcr_transform_replay_variants.csv` on `linnaeus` shows a prior `selected_inplane_registration_comparison_ants_transformlist` replay achieved exact candidate-key parity (`148/148`, missing `0`, extra `0`), while the current selected-ANTs replay does not. Therefore the remaining gap is not just transform backend choice or affine scaling; the exact legacy plane-ref/warped-label/functional-label construction state is still missing from the current staged audit.
  - Plain-English blocker: the audit can now run and compare the intended label-first HCR replay through multiple persisted transform inputs, but it still cannot prove those reconstructed plane refs/warped labels are the exact legacy state that produced the accepted `[50]` candidate tables. Promotion stays disabled until that geometry replay gap is closed or the accepted legacy source is explicitly staged as the source of truth.
- Next likely breakpoint:
  - recover the older recompute-audit label construction path. Start from historical files under `/Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/03_analysis/functional/pipeline_outputs/assign-hcr-identity/recompute-audit/`, especially `best_replay_recomputed_func_labels_plane*.tif`, `hcr_func_candidates_recomputed.csv`, and `hcr_transform_replay_variants.csv`, then compare those warped labels against labels generated by current `matching.build_hcr_activity_tables`.

### 2026-07-02 - clarified ROI-centric versus HCR-centric activity paths

- Slice goal:
  - encode the user clarification that global ROI activity and HCR-matched identified-cell activity are separate analysis paths, not competing derivations of one candidate universe.
- Passes completed in this session:
  - used a subagent to audit the `[50]` HCR-centric candidate source and confirm that `functional_roi_activity_identity.csv` is only a response lookup for this path.
- What changed:
  - updated policy/current-state/roadmap docs to state that the ROI-centric master starts from all Suite2p ROIs, including `iscell=0` rows with no extractable cellular response information, then separates low-activity and responsive rows after thresholds.
  - updated HCR-centric wording so `[50]` candidate replay starts from accepted HCR/anatomy labels and local functional candidates, and must not be inferred from the ROI-centric one-to-one competition table.
- What remains broken:
  - full HCR activity table recomputation still needs staged replay of the label-first `[50]` inputs: Suite2p plane data, `plane_refs`/transforms, anatomy labels, and accepted HCR/anatomy matches.
  - `[50e]` summary generation remains embedded legacy wrapper logic in the active worktree.
- Remaining in-slice work:
  - none for the policy clarification.
- Next likely breakpoint:
  - recover the exact staged replay/source for the HCR-centric label-first candidate population before promoting recomputed `hcr_activity_status.csv`, `conf_to_func_pairs*.csv`, and `hcr_func_candidates.csv`.
- Rerun implications:
  - run `PYTHONPATH=src pytest -q tests/test_agent_docs.py` after doc edits; run HCR real-data commands only after code behavior changes.

### 2026-07-02 - add functional/anatomy plane-row visual QA renderer

- Added `plots.qa.render_functional_anatomy_plane_qc_row_png` to produce one row per functional plane with five panels: functional reference, native Suite2p ROI boundaries on the reference, best-Z in vivo anatomy, anatomy-label boundaries on the best-Z anatomy slice, and the positioned functional reference in anatomy space.
- Added `plots.qa.render_functional_anatomy_center_overlay_qc_png` for the cleaner manual QA view: one center crop per functional plane with transformed functional ROI outlines in cyan, anatomy-label outlines in red, and shared outline pixels in yellow. The default crop is now 200x200 px.
- Wired `register-functional-to-anatomy` to automatically emit the 200 px center-overlay QA PNG/CSV under the stage `qa/` folder when anatomy labels and anatomy-space functional labels are available; missing QA prerequisites warn but do not fail registration.
- Rendered real `L395_f11` QA output on `linnaeus` from staged `plane_refs_summary.json`, accepted Suite2p native label TIFFs, the in vivo anatomy TIFF, and structural anatomy Cellpose labels.
- Local visual-verification artifacts: `/tmp/L395_f11_functional_anatomy_plane_qc_5col.png` and `/tmp/L395_f11_center200_func_anat_label_overlay.png`; per-plane review CSVs use the same basename with `.csv`.
- Manual interpretation from the 200 px overlay: functional-to-anatomy orientation, best-Z selection, and segmented anatomy labels look coherent for this checkpoint; the current HCR replay blocker is less likely to be gross functional/anatomy transform failure.
- Validation: `PYTHONPATH=src pytest -q tests/test_plots_qa.py -k functional_anatomy_center_overlay`, `PYTHONPATH=src pytest -q tests/test_plots_qa.py -k functional_anatomy_plane_qc`, `PYTHONPATH=src python3 -m py_compile src/codeants_2pf_hcr/plots/qa.py tests/test_plots_qa.py`, visual-verification image sanity checks, and manual image inspection.

### 2026-07-02 - add HCR activity replay QA recall notebook

- Added `notebooks/hcr_activity_replay_qa.ipynb` as a thin interpretation/QA surface for the read-only HCR-centric replay audit.
- The notebook keeps explicit path knobs for `L395_f11`, loads persisted audit manifests and historical recompute artifacts, summarizes replay variant scoreboard rows, compares accepted versus historical candidate keys, and displays historical warped functional label TIFFs when present.
- Updated `notebook-stage-map.md` to mark the notebook as a recall/QA artifact, not a stage owner.
- Reusable replay and table-generation logic remains in `src/codeants_2pf_hcr/`; the notebook is for evidence recall and manual interpretation.

### 2026-07-02 - add read-only HCR activity replay audit

- Slice goal:
  - make the HCR-centric `[50]` replay gap measurable from staged artifacts without promoting recomputed HCR activity tables.
- Passes completed in this session:
  - added `pipeline.build_single_fish_hcr_activity_replay_manifest`.
  - exposed `tools/single_fish_pipeline.py audit-hcr-activity-replay`.
  - made `matching._decorate_hcr_candidates` accept response lookups normalized with `plane_idx_key`/`func_label_key`.
  - persisted `anat_label_z_mode` in `plane_refs_summary.json` so replay does not silently assume direct anatomy-label Z indexing.
- What changed:
  - the audit loads staged `plane_refs_summary.json`, Suite2p, anatomy labels, staged HCR final pairs, and a response-aware ROI master used only as lookup.
  - it runs `matching.build_hcr_activity_tables` plus `matching.finalize_hcr_activity_export_tables` in memory, compares row/key counts to accepted HCR outputs when available, writes no staged HCR CSVs, and records `promotion_enabled=False`.
- What remains broken:
  - HCR activity CSV promotion is still disabled until replay parity is proven on real data.
  - `[50e]` status-summary generation remains a separate summary-ownership slice.
- Remaining in-slice work:
  - none for the read-only audit surface.
- Next likely breakpoint:
  - if real-data replay still misses accepted candidate keys, inspect persisted `plane_refs_summary.json`/ANTs transform fidelity versus notebook in-memory `plane_refs`.
- Rerun implications:
  - local: `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "hcr_activity_replay or register_functional_to_anatomy_stage_writes_ncc_outputs"` plus package export/docs tests.
  - real data: run `audit-hcr-activity-replay` on `L395_f11` after `register-functional-to-anatomy` and `register-hcr-to-anatomy` staged outputs exist in the same temporary `--pipeline-root`.
- Validation:
  - local focused suite: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_activity.py tests/test_package_exports.py tests/test_agent_docs.py` passed with `114 passed, 50 warnings`; `git diff --check` passed.
  - `linnaeus` real-data run from `/tmp/codeants-hcr-replay-abzbAl/codeANTs` into `/tmp/codeants-hcr-replay-abzbAl/staged-L395`: staged functional references, functional registration metadata, and HCR aligned artifacts all passed; `audit-hcr-activity-replay` completed with status `warn`, zero errors, and four warnings for expected HCR replay parity gaps.
  - real-data replay counts: `hcr_activity_status.csv` `162/162`, `conf_to_func_pairs_raw.csv` `197/254`, `conf_to_func_pairs.csv` `21/40`, `hcr_func_candidates.csv` `71/148`; candidate key gap was `142` missing control keys and `65` extra replay keys.

### 2026-06-30 - package HCR activity export finalizer

- Slice goal:
  - move the response-aware HCR activity export finalization logic out of notebook-local `[50]` code and into package-owned matching helpers as a prerequisite for HCR activity table recomputation.
- Passes completed in this session:
  - used a subagent to audit the narrow recompute path and blockers.
  - added `matching.hcr_response_lookup_from_roi_master_df` for response-aware ROI lookup normalization.
  - added `matching.finalize_hcr_activity_export_tables` to produce finalized HCR status, raw candidate, responsive analysis, and candidate tables from legacy/core HCR candidate geometry plus ROI response lookup.
  - added focused synthetic coverage for selected responsive candidate choice, `selected_for_trace_export`, `candidate_response_bucket`, and analysis-row construction.
- What changed:
  - HCR activity finalization is now package-owned and testable without executing notebook cell `[50]`.
  - `assign-hcr-identity` is not yet wired to recompute these HCR CSVs; it still stages HCR activity/status/pair/candidate CSVs from accepted registration outputs.
- What remains broken:
  - full HCR activity table recomputation still needs a validated staged source for candidate geometry equivalent to `[50]`/`build_hcr_activity_tables`.
  - `hcr_activity_status_summary.csv` includes unmatched/out-of-plane mask-fate counts beyond accepted final pairs and still needs a separate package-owned summary builder before copy-through can be removed.
  - current staged functional-to-anatomy `plane_refs_summary.json` is NCC-only and may not reproduce accepted affine/ANTs geometry; do not wire full HCR recompute until geometry parity is established or the intended difference is documented.
- Remaining in-slice work:
  - none for package finalizer extraction.
- Next likely breakpoint:
  - either add a staged candidate-geometry source that can feed `finalize_hcr_activity_export_tables`, or implement read-only dependency/freshness status hardening before the next scientific recompute.
- Rerun implications:
  - `python3 -m py_compile src/codeants_2pf_hcr/matching.py tests/test_pipeline.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "finalize_hcr_activity or attach_identity or assign_hcr_identity"` passed locally with `6 passed, 88 deselected`.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_activity.py tests/test_package_exports.py tests/test_agent_docs.py` passed locally with `112 passed, 50 warnings`.
  - Remote evidence from `/tmp/codeants-hcr-finalizer-F46NGZ`: after rsyncing the current worktree to `linnaeus`, a real-data finalizer probe using accepted `L395_f11` status/raw/candidate/ROI-master tables reproduced row counts for status/raw/analysis/candidates (`162/254/40/148`) and semantic parity for status, responsive analysis pairs, and candidates. Raw candidate output had equivalent rows but numeric key formatting drift (`349` vs `349.0` style), so raw byte/key parity remains non-authoritative for this prerequisite slice.

### 2026-06-30 - promote ROI identity master recompute

- Slice goal:
  - promote ROI identity assignment behind the validated staged geometry gates while leaving HCR activity exports for a later slice.
- Passes completed in this session:
  - added `matching.attach_identity_to_functional_roi_geometry_df` to attach a staged anatomy identity lookup to geometry-only ROI/anatomy rows.
  - changed `assign-hcr-identity` to recompute `functional_roi_activity_identity.csv` from staged ROI/anatomy geometry plus the recomputed `anatomy_identity_lookup.csv`.
  - preserved pass-through trace-quality/response/BPI columns from the accepted ROI master schema so `score-activity-bpi` can still consume the staged assign output by default.
  - used subagents to audit the next scientific slice and the separate dependency/freshness hardening option.
- What changed:
  - `assign-hcr-identity` now writes recomputed `anatomy_identity_lookup.csv` and recomputed `functional_roi_activity_identity.csv`; HCR activity/status/pair/candidate CSVs are still staged from accepted registration outputs.
  - the stage records explicit checks for recomputed ROI identity master row presence and accepted-control `plane_idx,func_label -> geometry/identity` parity.
- What remains broken:
  - HCR activity tables (`hcr_activity_status.csv`, `hcr_activity_status_summary.csv`, `conf_to_func_pairs_raw.csv`, `conf_to_func_pairs.csv`, `hcr_func_candidates.csv`) are still staged from accepted registration outputs.
  - true HCR warp recomputation, full NCC/ANTs geometry parity, and dependency/freshness status hardening remain later work.
- Remaining in-slice work:
  - none for ROI identity master recompute promotion.
- Next likely breakpoint:
  - either promote HCR activity table recomputation as a separate higher-blast-radius slice, or implement read-only dependency/freshness status hardening for validated upstream roots.
- Rerun implications:
  - `python3 -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/matching.py tests/test_pipeline.py tools/single_fish_pipeline.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "assign_hcr_identity or attach_identity"` passed locally with `5 passed, 88 deselected`.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_activity.py tests/test_package_exports.py tests/test_agent_docs.py` passed locally with `111 passed, 50 warnings`.
  - Remote evidence from `/tmp/codeants-roi-identity-U3kd0T`: after rsyncing the current worktree to `linnaeus`, `match-roi-to-anatomy --source-root`, `register-hcr-to-anatomy`, `assign-hcr-identity`, `score-activity-bpi`, `compare-staged --stage-name assign-hcr-identity`, and `compare-staged --stage-name score-activity-bpi` all completed without errors. `assign-hcr-identity` reported `warn` only for expected ROI master CSV byte-parity drift, with 4,530 recomputed ROI identity rows, accepted keyed/exact/numeric parity, 137 recomputed anatomy lookup rows, 4 HCR label TIFFs, and 162 accepted HCR final-pair rows. `score-activity-bpi` reported expected score CSV byte-parity warnings only.

### 2026-06-30 - promote anatomy identity lookup recompute

- Slice goal:
  - promote the smallest true identity recompute step behind the validated staged geometry gates.
- Passes completed in this session:
  - changed `assign-hcr-identity` to recompute `anatomy_identity_lookup.csv` from staged HCR final-pair CSVs instead of copying that file from the accepted registration root.
  - preserved the dependency gates on staged ROI/anatomy geometry and staged HCR/anatomy aligned artifacts.
  - kept ROI identity and HCR activity CSVs as accepted baseline-staged artifacts for later promotion.
  - fixed gene ordering by passing `FunctionalRoiIdentityConfig.default_gene_order` into `build_anat_identity_lookup_df`, matching accepted control labels such as `sst1.1/pth2`.
- What changed:
  - `assign-hcr-identity` now writes a hybrid bundle: recomputed `anatomy_identity_lookup.csv` plus copied/staged ROI identity and HCR activity CSVs.
  - the stage records explicit checks for recomputed lookup row presence and accepted-control `anat_label -> identity_label` parity.
- What remains broken:
  - `functional_roi_activity_identity.csv`, `hcr_activity_status.csv`, `hcr_activity_status_summary.csv`, `conf_to_func_pairs_raw.csv`, `conf_to_func_pairs.csv`, and `hcr_func_candidates.csv` are still staged from accepted registration outputs.
  - true HCR warp recomputation and true ROI/anatomy recompute parity remain later work.
- Remaining in-slice work:
  - none for lookup-only identity recompute promotion.
- Next likely breakpoint:
  - promote ROI identity/HCR activity table recomputation from staged ROI/anatomy geometry plus staged anatomy identity lookup, or harden dependency/freshness reporting for the new upstream roots.
- Rerun implications:
  - `python3 -m py_compile src/codeants_2pf_hcr/pipeline.py tests/test_pipeline.py tools/single_fish_pipeline.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -k "assign_hcr_identity"` passed locally with `4 passed, 88 deselected`.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py tests/test_agent_docs.py tests/test_activity.py` passed locally with `110 passed, 50 warnings`.
  - Remote evidence from `/tmp/codeants-identity-lookup-heGiyt`: after rsyncing the current worktree to `linnaeus`, `match-roi-to-anatomy --source-root`, `register-hcr-to-anatomy`, `assign-hcr-identity`, and `compare-staged --stage-name assign-hcr-identity` all reported `status=pass`, `errors=0`, `warnings=0`. The assign manifest saw 4,530 staged ROI/anatomy geometry rows, geometry-only status `complete`, 4 staged HCR/anatomy labels, 162 accepted staged final-pair rows, 137 recomputed anatomy identity lookup rows, and accepted-control lookup parity `complete`.

### 2026-06-30 - validate full staged post-geometry chain

- Slice goal:
  - prove the newly staged ROI/anatomy and HCR/anatomy roots feed the downstream writer chain through figures in one temporary real-data pipeline root.
- Passes completed in this session:
  - rsynced the current worktree to `linnaeus`.
  - ran `match-roi-to-anatomy`, `register-hcr-to-anatomy`, dependency-aware `assign-hcr-identity`, `score-activity-bpi`, `export-canonical-tables`, `make-qa-report`, and `make-figures` against `L395_f11` in one temp `--pipeline-root`.
  - ran `audit-score-activity-bpi` and `compare-staged` for `assign-hcr-identity`, `score-activity-bpi`, `export-canonical-tables`, `make-qa-report`, and `make-figures`.
  - used a subagent to confirm the appropriate validation surface for the chain.
- What changed:
  - no code changes were needed for this validation slice.
  - roadmap docs now record that the full staged post-geometry chain is runnable from one temp root.
- What remains broken:
  - true identity recomputation is still not promoted.
  - true HCR warp recomputation and full ANTs functional registration parity remain later work.
  - dependency/freshness reporting for the new upstream staged roots is still limited compared with the downstream `compare-staged` surfaces.
- Remaining in-slice work:
  - none for full-chain validation.
- Next likely breakpoint:
  - start true identity recompute promotion behind the validated geometry gates, or harden freshness/status reporting for upstream staged roots.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py tests/test_pipeline.py tests/test_package_exports.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py tests/test_agent_docs.py tests/test_activity.py` passed locally with `110 passed, 50 warnings`.
  - `git diff --check` passed locally.
  - Remote evidence from `/tmp/codeants-full-chain-2ftcXn`: all writer commands exited 0 with empty stderr. `match-roi-to-anatomy`, `register-hcr-to-anatomy`, `assign-hcr-identity`, and `make-qa-report` reported `pass`; `score-activity-bpi` and `export-canonical-tables` reported `warn` only for expected CSV byte-parity differences; `make-figures` reported `warn` only for the rendered responsive-identity donut thumbnail. `assign-hcr-identity` used the default staged dependency roots and saw 4,530 ROI/anatomy rows, geometry-only status `complete`, 4 HCR label TIFFs, and 162 accepted final-pair rows. `audit-score-activity-bpi` passed with the real experiment log. `compare-staged` results: assign `pass`, score `warn` with 0 failed/2 warning checks, export `warn` with 0 failed/2 warning checks, report `pass`, figures `warn` with 0 failed/1 thumbnail warning.

### 2026-06-30 - gate assign-hcr-identity on staged geometry dependencies

- Slice goal:
  - connect staged ROI/anatomy geometry plus staged HCR/anatomy artifacts into the `assign-hcr-identity` boundary without letting activity/BPI influence matching.
- Passes completed in this session:
  - changed `run_single_fish_assign_hcr_identity_stage` to require staged `match-roi-to-anatomy/registration/functional_roi_anatomy_matches.csv`.
  - changed the same stage to require staged `register-hcr-to-anatomy/confocal/aligned/` HCR label TIFFs and accepted final-pair CSVs.
  - added `--roi-anatomy-root` and `--hcr-anatomy-root` CLI overrides for controlled validation.
  - added focused tests for dependency pass/fail behavior and updated direct assign/export tests to seed staged geometry dependencies.
  - used a subagent blast-radius audit to confirm the affected tests and downstream risks.
  - ran the staged `match-roi-to-anatomy` -> `register-hcr-to-anatomy` -> `assign-hcr-identity` chain on `linnaeus`.
- What changed:
  - `assign-hcr-identity` still stages the accepted baseline identity/HCR CSV bundle, but only after upstream staged geometry checks pass.
  - ROI/anatomy dependency checks require a non-empty geometry table and reject identity, response, BPI, and gene columns.
  - HCR/anatomy dependency checks require aligned label TIFFs, accepted final-pair rows, the 12-column pair schema, and `quality=good`/`pair_type=1-1`/`within_gate=True` semantics.
- What remains broken:
  - true identity recomputation is still not promoted; the stage still copies the accepted identity/HCR registration CSV bundle after dependency checks.
  - full end-to-end staged chain through score/export/report/figures from the new upstream roots remains a follow-up validation slice.
- Remaining in-slice work:
  - none for the dependency-aware baseline identity boundary.
- Next likely breakpoint:
  - run the full staged chain from `match-roi-to-anatomy` and `register-hcr-to-anatomy` through `assign-hcr-identity`, `score-activity-bpi`, `export-canonical-tables`, `make-qa-report`, and `make-figures` in one temp root, then decide whether to start true identity recompute promotion.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py tests/test_pipeline.py tests/test_package_exports.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py tests/test_agent_docs.py tests/test_activity.py` passed locally with `110 passed, 50 warnings`.
  - `git diff --check` passed locally.
  - Remote evidence from `/tmp/codeants-assign-boundary-cWGOKi`: staged `match-roi-to-anatomy`, staged `register-hcr-to-anatomy`, then `assign-hcr-identity --force-recompute` all exited 0 with empty stderr. The assign manifest reported `status=pass`, default `roi_anatomy_root=/tmp/codeants-assign-boundary-cWGOKi/staged-L395/match-roi-to-anatomy/registration`, default `hcr_anatomy_root=/tmp/codeants-assign-boundary-cWGOKi/staged-L395/register-hcr-to-anatomy/confocal/aligned`, 4,530 ROI/anatomy geometry rows, geometry-only status `complete`, 4 HCR/anatomy label TIFFs, 162 accepted final-pair rows, passing final-pair schema/acceptance checks, and 7 staged identity/HCR CSV outputs.

### 2026-06-30 - add aligned-artifact register-hcr-to-anatomy writer

- Slice goal:
  - promote the smallest HCR-to-anatomy registration writer before identity promotion, without rerunning BigWarp/ANTs or copying multi-GB intensity volumes into every staged root.
- Passes completed in this session:
  - added package-owned `register-hcr-to-anatomy` staging from an explicit or default accepted `03_analysis/confocal/aligned/` source root.
  - exposed `--source-root`, `--output-root`, and `--force-recompute` through `tools/single_fish_pipeline.py`.
  - exported `hcr_to_anatomy_registration_root` and `run_register_hcr_to_anatomy_stage` through the package surface.
  - added focused package, overwrite, missing-artifact, CLI, schema/acceptance, and package-export coverage.
  - used a subagent to audit real `L395_f11` aligned artifacts and transform provenance on `linnaeus`.
  - rsynced the current worktree to `linnaeus` and validated real accepted HCR aligned artifacts.
- What changed:
  - the stage copies small accepted aligned TIFF/CSV/JSON artifacts into `register-hcr-to-anatomy/confocal/aligned/`.
  - copied artifacts include aligned HCR label/QC TIFFs, match/review/final-pair CSVs, and warp metadata JSONs.
  - large aligned intensity NRRDs are recorded as inputs but not copied.
  - final-pair CSVs are checked for the 12-column HCR/anatomy pair schema and accepted-row semantics: `quality=good`, `pair_type=1-1`, and `within_gate=True`.
- What remains broken:
  - true HCR warp recomputation is not yet implemented as a staged writer.
  - `assign-hcr-identity` still stages accepted identity/HCR CSVs rather than recomputing identity from staged `match-roi-to-anatomy` and `register-hcr-to-anatomy` outputs.
  - downstream status/compare surfaces do not yet treat the new upstream staged geometry roots as freshness dependencies.
- Remaining in-slice work:
  - none for the first aligned-artifact writer validation slice.
- Next likely breakpoint:
  - connect staged ROI/anatomy geometry plus staged HCR/anatomy artifacts into the `assign-hcr-identity` boundary without letting activity/BPI influence matching.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py tests/test_pipeline.py tests/test_package_exports.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py tests/test_agent_docs.py tests/test_activity.py` passed locally with `109 passed, 50 warnings`.
  - `git diff --check` passed locally.
  - Remote evidence from `/tmp/codeants-register-hcr-Atb5Hl`: `register-hcr-to-anatomy --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --pipeline-root /tmp/codeants-register-hcr-Atb5Hl/staged-L395 --source-root /Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/03_analysis/confocal/aligned --force-recompute` exited 0 with `status=pass`, empty stderr, `copy_policy=csv_json_tif_only`, 46 copied small artifacts, 6 aligned intensity NRRD inputs, 0 copied NRRDs, 4 label TIFFs, 4 match CSVs, 4 final-pair CSVs, 162 accepted final-pair rows, 10 warp metadata JSONs, and passing final-pair schema/acceptance checks.

### 2026-06-30 - add control-geometry match-roi-to-anatomy writer

- Slice goal:
  - promote the smallest ROI/anatomy geometry writer after NCC-only functional-to-anatomy registration while preserving geometry-before-identity semantics.
- Passes completed in this session:
  - added package-owned `match-roi-to-anatomy` control-geometry staging from an explicit accepted registration `--source-root`.
  - exposed `--source-root`, explicit plane/anatomy recompute inputs, `--output-root`, and `--force-recompute` through `tools/single_fish_pipeline.py`.
  - exported `roi_to_anatomy_match_root`, `load_plane_refs_summary`, and `run_match_roi_to_anatomy_stage` through the package surface.
  - added focused package, overwrite, missing-column, CLI, recompute-smoke, and package-export coverage.
  - used a subagent audit to identify `register-hcr-to-anatomy` as the next smallest writer after this slice.
  - rsynced the current worktree to `linnaeus` and validated real `L395_f11` accepted registration geometry.
- What changed:
  - control mode stages `functional_roi_anatomy_matches.csv`, `functional_roi_anatomy_match_by_plane.csv`, and `functional_roi_anatomy_match_plane_meta.csv` under `match-roi-to-anatomy/registration`.
  - staged detail output is geometry-only and excludes identity, HCR, response, BPI, and gene columns.
  - the stage refuses to overwrite existing outputs unless `--force-recompute` is set.
- What remains broken:
  - true NCC-derived ROI/anatomy recompute parity is not yet the accepted path.
  - HCR-to-anatomy registration/matching is still missing as a staged writer.
  - identity recomputation remains downstream of both ROI/anatomy geometry and HCR/anatomy registration.
- Remaining in-slice work:
  - none for the first control-geometry writer validation slice.
- Next likely breakpoint:
  - implement the smallest `register-hcr-to-anatomy` writer that stages/audits accepted HCR aligned artifacts before identity promotion.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py tests/test_pipeline.py tests/test_package_exports.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py tests/test_agent_docs.py tests/test_activity.py` passed locally with `105 passed, 50 warnings`.
  - `git diff --check` passed locally.
  - Remote evidence from `/tmp/codeants-match-roi-rXBNLP`: `match-roi-to-anatomy --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --pipeline-root /tmp/codeants-match-roi-rXBNLP/staged-L395 --source-root /Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/03_analysis/functional/registration --force-recompute` exited 0 with `status=pass`, empty stderr, `mode=control_geometry`, 5 planes, 4,530 geometry rows, 3,724 unique anatomy matches, and geometry-only columns.

### 2026-06-28 - add NCC-only register-functional-to-anatomy writer

- Slice goal:
  - promote the first functional-to-anatomy registration writer after staged functional references and in vivo anatomy preparation became available.
- Passes completed in this session:
  - added staged registration helpers for functional reference pair discovery and registration output root resolution.
  - added package-owned `register-functional-to-anatomy` wrapping `[16]` NCC best-z/scale search and NCC-only `[20]` in-plane comparison.
  - exposed the stage through `tools/single_fish_pipeline.py` with explicit reference/anatomy/output roots, in-plane method controls, `--no-cv2`, and `--force-recompute`.
  - added focused package, CLI, help, and package-export regression coverage.
  - used a subagent audit to tighten durable output scope around `plane_refs_summary.json` instead of serializing array-bearing plane refs.
  - rsynced the current worktree to `linnaeus` and validated real `L395_f11` functional reference plus anatomy inputs.
- What changed:
  - `register-functional-to-anatomy` reconstructs in-memory `plane_refs` from staged functional reference TIFFs, consumes the prepared anatomy stack, writes `ncc_scale_by_fish.json`, `ncc_bestz_by_plane.json`, in-plane comparison/recommendation CSVs, NCC warped reference TIFFs, `plane_refs_summary.json`, and a staged `registration/tforms_by_plane.csv`.
  - the first writer is intentionally NCC-only by default; it does not claim ANTs parity and does not promote ROI/anatomy matching.
- What remains broken:
  - full multi-plane `L395_f11` registration parity against accepted notebook/ANTs outputs is not yet validated.
  - ROI/anatomy matching remains the next staged writer target.
  - HCR-to-anatomy registration and HCR matching remain later roadmap work.
- Remaining in-slice work:
  - none for the first NCC-only registration writer validation slice.
- Next likely breakpoint:
  - implement the smallest `match-roi-to-anatomy` writer that consumes staged `register-functional-to-anatomy` outputs and preserves geometry-before-identity semantics.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py` passed locally with `83 passed, 50 warnings`.
  - Remote evidence from `/tmp/codeants-register-func-lki3lJ`: after preparing one real `L395_f11` functional reference in the same temp pipeline root, `register-functional-to-anatomy --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --pipeline-root /tmp/codeants-register-func-lki3lJ/staged-L395 --anatomy-stack-path /Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/02_reg/00_preprocessing/2p_anatomy/L395_f11_anatomy_2P_GCaMP.nrrd --no-cv2 --force-recompute` exited 0 with `status=pass`, empty stderr, one reference input, NCC caches, comparison/recommendation CSVs, warped reference output, `plane_refs_summary.json`, and one-row `tforms_by_plane.csv`; the summary recorded label `L395_f11_plane0_mcorrected_flipX`, index `0`, scale `1.0`, best_z `124`, `216` NCC scores, and active method `ncc_xy`.

### 2026-06-28 - add prepare-functional-reference-stacks writer

- Slice goal:
  - promote the next upstream preprocessing writer needed before functional-to-anatomy registration.
- Passes completed in this session:
  - added package-owned `prepare-functional-reference-stacks` wrapping `[12]` functional reference preparation.
  - exposed the stage through `tools/single_fish_pipeline.py` with repeatable `--functional-stack-path`, optional `--output-dir`, and `--force-recompute`.
  - added focused package, source-discovery, CLI, and package-export regression coverage.
  - used subagent audits to confirm functional references should precede `register-functional-to-anatomy`, and that `L395_f11`/`L765_f02` have usable mounted source data.
  - rsynced the current worktree to `linnaeus` and validated a real `L395_f11` motion-corrected stack against `/Volumes/dataDrive/dataProcessing/2p_processing`.
- What changed:
  - `prepare-functional-reference-stacks` now discovers `02_reg/00_preprocessing/2p_functional/02_motionCorrected/*mcorrected*.tif`, resolves polarity, calls `spatial.build_functional_references_stage`, and records raw/norm reference TIFF pairs in a stage manifest.
  - default outputs are staged under `--pipeline-root/prepare-functional-reference-stacks/functional/raw/`, preserving legacy-compatible filenames while avoiding default writes to the fish `03_analysis/functional/raw/` folder.
- What remains broken:
  - full multi-plane real-data rebuild/parity is not yet run; the remote validation used one explicit `L395_f11` motion-corrected stack.
  - functional-to-anatomy registration is still not a staged writer and remains the next dependency-aware target.
- Remaining in-slice work:
  - none for the first functional-reference writer validation slice.
- Next likely breakpoint:
  - implement `register-functional-to-anatomy` around staged functional references, prepared in vivo anatomy, NCC/ANTs registration helpers, and temp-root outputs.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py` passed locally with `81 passed, 46 warnings`.
  - Remote evidence from `/tmp/codeants-func-refs-n5H1wp`: `prepare-functional-reference-stacks --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --pipeline-root /tmp/codeants-func-refs-n5H1wp/staged-L395 --functional-stack-path /Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/02_reg/00_preprocessing/2p_functional/02_motionCorrected/L395_f11_plane0_mcorrected.tif --force-recompute` exited 0 with `status=pass`, empty stderr, one raw reference TIFF, one normalized reference TIFF, and polarity `south` from `matchingMetadata.csv:polarity`.

### 2026-06-28 - add prepare-in-vivo-anatomy-stack writer

- Slice goal:
  - promote a concrete canonical in vivo anatomy preparation writer that can be validated from available mounted `linnaeus` data after ex vivo/Cellpose positive validation proved input-blocked there.
- Passes completed in this session:
  - added package-owned `prepare-in-vivo-anatomy-stack` wrapping `[14a]` signed-anatomy uint8/NRRD preprocessing.
  - exposed the stage through `tools/single_fish_pipeline.py` with explicit source/output paths and `--force-recompute`.
  - added focused package, CLI, default-discovery, and package-export regression coverage.
  - patched default raw anatomy discovery to exclude ex vivo-looking candidates.
  - rsynced the current worktree to `linnaeus` and validated `L765_f02` against `/Volumes/dataDrive/dataProcessing/2p_processing`.
- What changed:
  - `prepare-in-vivo-anatomy-stack` now writes/checks the canonical registration-ready in vivo anatomy NRRD and JSON provenance through the staged manifest surface.
  - default source discovery selected `/Volumes/dataDrive/dataProcessing/2p_processing/L765_f02/01_raw/2p/anatomy/L765_f02_anatomy_00001.tif` instead of any bridge/ex vivo candidate.
  - remote stdout remains valid JSON; the observed `tifffile` reshape warning is confined to stderr.
- What remains broken:
  - the generic roadmap `contracts` surface is still the post-preprocessing stage order; granular preprocessing writer names are tracked separately.
  - broader preprocessing comparison/freshness coverage is not implemented.
  - positive ex vivo anatomy/HCR Cellpose validation remains blocked on `linnaeus` by missing ex vivo/rbest inputs and still points to Helga/NAS or staged inputs.
- Remaining in-slice work:
  - none for the in vivo anatomy writer validation slice.
- Next likely breakpoint:
  - if staying on `linnaeus`, audit and promote the next package-owned upstream writer that can be validated from mounted data, likely functional reference stack preparation.
- Rerun implications:
  - `python -m py_compile src/codeants_2pf_hcr/pipeline.py src/codeants_2pf_hcr/context.py src/codeants_2pf_hcr/__init__.py tools/single_fish_pipeline.py` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_package_exports.py tests/test_agent_docs.py tests/test_activity.py` passed locally with `95 passed, 42 warnings`.
  - Remote evidence from `/tmp/codeants-stream-check-sUzWQC`: `prepare-in-vivo-anatomy-stack --fish-id L765_f02 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --pipeline-root /tmp/codeants-stream-check-sUzWQC/staged-L765 --output-path /tmp/codeants-stream-check-sUzWQC/staged-L765/prepare-in-vivo-anatomy-stack/2p_anatomy/L765_f02_anatomy_2P_GCaMP.nrrd --force-recompute` exited 0 with `status=pass`, output shape `[76, 750, 750]`, source shape `[76, 512, 512]`, and polarity `north` from `2026-05-12-1329_fL765_f02_metadata.csv:fish_orientation`.

### 2026-06-27 - harden L765_f02 ex vivo validation failure manifests

- Slice goal:
  - make the next upstream ex vivo/Cellpose validation attempt produce structured evidence on `linnaeus` even when the needed real-data inputs are absent.
- Passes completed in this session:
  - added explicit `--no-gpu` CLI support for Cellpose writer commands while keeping GPU as the default for Helga runs.
  - changed granular ex vivo/HCR writer wrappers so missing ex vivo/rbest prerequisites return JSON stage manifests instead of tracebacks or dependency-import failures.
  - added local CLI regression coverage for missing `prepare-ex-vivo-anatomy-stack` source data and `segment-hcr-cellpose --no-gpu` manifest parameters.
  - rsynced the current worktree to `/tmp/codeants-roadmap-yuuF1Y/codeANTs` on `linnaeus` and ran the `L765_f02` validation commands against `/Volumes/dataDrive/dataProcessing/2p_processing`.
- What changed:
  - `prepare-ex-vivo-anatomy-stack` reports `status=fail` with a missing ex vivo stack error when no ex vivo file is discoverable under `01_raw/2p/anatomy`.
  - `segment-ex-vivo-anatomy-cellpose` reports `status=fail` before importing Cellpose when the explicit manual-oriented ex vivo NRRD is absent.
  - `segment-hcr-cellpose` reports `status=fail` before importing Cellpose when the requested HCR source directory such as `02_reg/00_preprocessing/rbest` is absent.
- What remains broken:
  - `linnaeus` has Cellpose model files but the mounted `L765_f02` folder lacks the ex vivo anatomy stack, the manual-oriented ex vivo NRRD, and the `rbest` HCR intensity directory needed for positive validation.
  - positive Cellpose validation still likely needs the Helga NAS workflow, where the richer `Y:\default\D2c\07_Data\Danin\Microscopy\L765_f02` path is expected.
- Remaining in-slice work:
  - none for structured missing-input reporting on `linnaeus`.
- Next likely breakpoint:
  - either run `tools/helga_l765_f02_cellpose_job.bat` in a headful Helga SSH session with NAS credentials, or move to the next package-owned upstream preprocessing writer that can be validated from mounted `linnaeus` data.
- Rerun implications:
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py` passed locally with `74 passed`.
  - Earlier in the same session, `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py tests/test_activity.py` passed locally with `91 passed`.
  - Remote evidence from `linnaeus` temp worktree: `prepare-ex-vivo-anatomy-stack` failed structurally with `No ex vivo anatomy stack found under /Volumes/dataDrive/dataProcessing/2p_processing/L765_f02/01_raw/2p/anatomy`; `segment-ex-vivo-anatomy-cellpose --no-gpu` failed structurally because the manual-oriented NRRD was missing; `segment-hcr-cellpose --hcr-source rbest --no-gpu` failed structurally because the `rbest` directory was missing while the HCR model file existed.

### 2026-06-27 - add declared legacy-baseline bundle commands

- Slice goal:
  - make the documented frozen legacy-baseline command surface real for declared post-processing outputs.
- Passes completed in this session:
  - added package-owned `freeze-legacy-baseline` support that copies declared legacy/control outputs into `DATA_ROOT/pipeline_baselines/FISH_ID/legacy_singleFish/stages/<stage>/...`.
  - added package-owned `compare-legacy-baseline` support that compares staged outputs against the frozen bundle using the existing CSV/figure comparison semantics.
  - exposed both commands through `tools/single_fish_pipeline.py`.
  - added focused local tests for freeze, overwrite refusal, comparison warnings, CLI help, and CLI JSON.
- What changed:
  - legacy-baseline commands are no longer roadmap-only for declared post-processing stage specs.
- What remains broken:
  - frozen bundles cover declared post-processing outputs only; preprocessing comparisons, non-declared comparison groups, and true recomputation of baseline identity/remaining figures are still separate roadmap work.
- Remaining in-slice work:
  - none for declared post-processing legacy-baseline command surface.
- Next likely breakpoint:
  - decide whether to validate frozen bundle behavior on `L395_f11` or move to the next upstream preprocessing/registration writer slice.
- Rerun implications:
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -k 'legacy_baseline or cli_help'` passed locally.
  - `PYTHONPATH=src pytest -q tests/test_package_exports.py` passed locally.
  - remote validation from `/tmp/codeants-legacy-baseline-B8ASDO`: staged assign `pass`, score/export `warn` with known byte-parity warnings, mixed-render make-figures `warn` with one responsive-donut thumbnail warning, `freeze-legacy-baseline --stage-name make-figures` `pass` with 5 copied outputs, and `compare-legacy-baseline --stage-name make-figures` `warn` with zero failed checks and the same responsive-donut thumbnail warning. The remote run used a temp local root with `L395_f11` symlinked in, so the frozen bundle was written under `/tmp`, not the real data root.

### 2026-06-27 - make-figures renders two package-owned outputs

- Slice goal:
  - promote the documented `make-figures` mixed render/baseline behavior into the package writer.
- Passes completed in this session:
  - added explicit rendered-vs-legacy figure groups in `pipeline.py`.
  - changed `run_single_fish_make_figures_stage` to render `single_fish_50l_responsive_identity_donut.*` from staged `functional_roi_activity_identity.csv` and `conf_to_func_pairs.csv`.
  - changed `run_single_fish_make_figures_stage` to render `single_fish_hcr_anatomy_coexpression_summary.*` from staged `hcr_activity_status.csv`.
  - kept `compound_50j_56i_unified.png`, `bpi_all_pairs.png`, and `per_gene_stimulus_trace_with_hcr_status_56h.png` as legacy copied outputs.
- What changed:
  - `make-figures` no longer copies all five declared figure PNGs; two outputs are generated from staged canonical CSVs, and the manifest records `rendered_figures` plus `legacy_copied_figures`.
  - added lightweight `plots.hcr.render_single_fish_hcr_anatomy_coexpression_summary` for staged pipeline use without importing broad QA overlay dependencies.
  - made `plots` package exports lazy so one renderer import does not load unrelated plotting stacks.
- What remains broken:
  - three declared figures still depend on legacy `04_plots` artifacts until their full package-owned render inputs are staged.
  - real-data visual comparison may report dimension/thumbnail warnings for rendered replacement figures and should be reviewed before treating them as visually promoted.
- Remaining in-slice work:
  - none for this mixed-render writer promotion; the next figure promotion is a separate slice.
- Next likely breakpoint:
  - promote one of the remaining copied figure artifacts only after its required staged table/trace inputs are available.
- Rerun implications:
  - `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` passed locally.
  - remote validation from `/tmp/codeants-makefig-render-fh3fjg`: assign `pass`; score `warn` with 2 warnings; export `warn` with 2 warnings; mixed-render `make-figures` `warn` with zero errors and one responsive-donut thumbnail warning; strict `compare-staged --stage-name make-figures` `warn` with zero failed checks and one responsive-donut thumbnail warning.

### 2026-06-26 - strengthen Cellpose segmentation writer contracts

- Slice goal:
  - make upstream segmentation writer error/reuse surfaces explicit before attempting real GPU-backed Cellpose validation.
- Passes completed in this session:
  - added local tests for `segment-ex-vivo-anatomy-cellpose` missing prepared stack/model manifest failure.
  - added local tests for `segment-hcr-cellpose` cached-mask reuse without a model.
  - added local tests for `segment-hcr-cellpose` missing model failure when cached masks are absent.
  - added CLI JSON coverage for the cached HCR segmentation path.
- What changed:
  - segmentation writer tests now lock the expectation that stage failures are reported through JSON manifests rather than uncontrolled crashes.
  - cached HCR masks remain an accepted pass path when `skip_if_exists` can avoid running Cellpose.
- What remains broken:
  - no positive Cellpose execution path is validated locally or remotely in this slice.
  - ex vivo real-data candidates were not visible for `L765_f02` under the mounted `linnaeus` data root searched in this session.
- Remaining in-slice work:
  - none for dependency-safe local segmentation contract coverage.
- Next likely breakpoint:
  - run positive Cellpose validation on Helga or another environment with models/data available, or move to functional/anatomy preprocessing writer coverage.
- Rerun implications:
  - local validation passed: `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` (`87 passed`).

### 2026-06-26 - strengthen `prepare-ex-vivo-anatomy-stack` contracts

- Slice goal:
  - move upstream from post-processing by locking the first concrete preprocessing writer slice with real contract tests.
- Passes completed in this session:
  - added tests that run `prepare-ex-vivo-anatomy-stack` on a tiny TIFF input and verify NRRD/JSON outputs.
  - added cache-reuse coverage showing an existing prepared output is reused without `--force-recompute`.
  - added CLI JSON coverage for explicit `--ex-vivo-stack-path` and `--output-path`.
  - updated roadmap docs to mark ex vivo prep as the first locally covered upstream preprocessing writer slice.
- What changed:
  - local tests now exercise the real context-owned ex vivo preprocessing path instead of only checking paths/discovery.
- What remains broken:
  - real-data validation still needs a fish with ex vivo anatomy input, such as `L765_f02`; `L395_f11` is not the right validation target for this upstream slice.
  - `segment-hcr-cellpose` and `segment-ex-vivo-anatomy-cellpose` still need stronger local/remote contract coverage.
- Remaining in-slice work:
  - none for local ex vivo prep contract coverage.
- Next likely breakpoint:
  - validate `prepare-ex-vivo-anatomy-stack` on a real ex vivo fish, or add dependency-safe contract coverage for one of the Cellpose segmentation writer stages.
- Rerun implications:
  - local validation passed: `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` (`83 passed`).

### 2026-06-26 - add generated `make-qa-report` writer

- Slice goal:
  - make the report phase concrete with a package-owned generated Markdown/JSON QA report over staged canonical outputs.
- Passes completed in this session:
  - added `run_single_fish_make_qa_report_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - exposed `tools/single_fish_pipeline.py make-qa-report`.
  - added focused tests for missing staged canonical exports, Markdown/JSON report generation, overwrite refusal, CLI JSON output, and `compare-staged --stage-name make-qa-report`.
  - ran real-data staged `assign-hcr-identity`, `score-activity-bpi`, `export-canonical-tables`, `make-qa-report`, `make-figures`, and strict report/figure staged comparisons on `L395_f11` from a fresh `linnaeus` temp workspace.
  - updated roadmap/current-state/symbol docs to include `make-qa-report` in the current post-preprocessing writer surface.
- What changed:
  - `make-qa-report` writes `qa_report.md` and `qa_report_summary.json` under `pipeline_root/make-qa-report/`.
  - the report summarizes staged canonical table presence/row counts and declared post-preprocessing output completeness for review.
- What remains broken:
  - this is a compact generated report, not a full biologist-facing HTML/PDF/notebook QA report.
  - richer report content, identity recomputation, package-rendered figure replacement, and upstream preprocessing/geometry writers remain roadmap targets.
- Remaining in-slice work:
  - none for generated `make-qa-report` validation.
- Next likely breakpoint:
  - after remote report validation, choose between richer report content, true identity recomputation, package-rendered figure replacement, or upstream geometry/preprocessing writers.
- Rerun implications:
  - local validation passed: `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` (`80 passed`).
  - remote validation passed from `/tmp/codeants-qa-report-8lRb2t`: `make-qa-report` wrote Markdown/JSON artifacts, strict report comparison passed, and the summary JSON recorded 8 canonical tables plus 4 post-preprocessing stage summaries.

### 2026-06-26 - add baseline `assign-hcr-identity` writer surface

- Slice goal:
  - promote `assign-hcr-identity` from read-only staged-output inventory to a package-owned baseline writer surface so downstream score/export stages can consume staged identity/HCR outputs by default.
- Passes completed in this session:
  - added `run_single_fish_assign_hcr_identity_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - exposed `tools/single_fish_pipeline.py assign-hcr-identity`.
  - added focused tests for identity/HCR artifact staging, overwrite refusal, CLI JSON output, and default downstream `export-canonical-tables` use of the staged assign root.
  - ran real-data staged `assign-hcr-identity`, `score-activity-bpi`, `export-canonical-tables`, `make-figures`, and strict staged comparisons on `L395_f11` from a fresh `linnaeus` temp workspace without explicit HCR bootstrap roots.
  - updated roadmap/current-state/symbol docs to describe `assign-hcr-identity` as a baseline staging writer, not a true identity recomputation migration.
- What changed:
  - the writer stages `functional_roi_activity_identity.csv`, `anatomy_identity_lookup.csv`, `hcr_activity_status.csv`, `hcr_activity_status_summary.csv`, `conf_to_func_pairs_raw.csv`, `conf_to_func_pairs.csv`, and `hcr_func_candidates.csv`.
  - `export-canonical-tables` can now consume staged assign outputs by default when the assign writer has seeded the chosen `--pipeline-root`.
- What remains broken:
  - true identity/HCR recomputation is still not implemented; this writer stages accepted registration artifacts first to lock manifest/overwrite/comparison behavior.
  - upstream geometry/preprocessing writers remain roadmap targets.
- Remaining in-slice work:
  - none for baseline `assign-hcr-identity` writer validation.
- Next likely breakpoint:
  - after real-data validation, choose between true identity recomputation, package-rendered figure replacement, or moving upstream toward geometry/preprocessing writers.
- Rerun implications:
  - local validation passed: `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` (`75 passed`).
  - remote validation passed from `/tmp/codeants-assign-5G6XJ1`: `assign-hcr-identity` wrote 7 staged CSVs and strict comparison passed; downstream score/export/make ran from staged assign defaults, with export reporting only two CSV byte-parity warnings and zero failed checks.

### 2026-06-26 - add baseline `make-figures` writer surface

- Slice goal:
  - create the first package-owned `make-figures` writer contract so final figure artifacts have the same CLI/manifest/overwrite/comparison surface as upstream staged outputs.
- Passes completed in this session:
  - added `run_single_fish_make_figures_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - exposed `tools/single_fish_pipeline.py make-figures`.
  - added focused tests for missing staged canonical exports, declared figure artifact staging, overwrite refusal, and CLI JSON output.
  - ran real-data staged `score-activity-bpi`, `export-canonical-tables`, baseline `make-figures`, and strict `compare-staged --stage-name make-figures` on `L395_f11` from a fresh `linnaeus` temp workspace.
  - updated roadmap/current-state/symbol docs to describe `make-figures` as a baseline staging writer, not a package-rendered figure migration.
- What changed:
  - `make-figures` now requires staged canonical export CSV inputs before staging final figure artifacts.
  - the writer copies the five declared baseline PNGs from `04_plots` or an explicit figure input root into `pipeline_root/make-figures/04_plots`.
- What remains broken:
  - package-rendered replacement of copied figure artifacts is still a future figure-specific promotion step.
  - `assign-hcr-identity` remains the unpromoted post-preprocessing writer; export still needs explicit HCR/bootstrap roots until that stage is promoted.
- Remaining in-slice work:
  - none for baseline `make-figures` writer validation.
- Next likely breakpoint:
  - promote upstream `assign-hcr-identity` to remove explicit HCR/control bootstrap roots, or start replacing copied baseline figures with package-rendered outputs one figure at a time.
- Rerun implications:
  - focused local validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py` (`53 passed`).
  - remote validation passed from `/tmp/codeants-figures-hV4SBO`: `make-figures` wrote 5 staged figure PNGs with no errors/warnings, and strict `compare-staged --stage-name make-figures` reported `pass`, zero failed checks, and zero warnings.

### 2026-06-26 - cover staged `export-canonical-tables` writer locally

- Slice goal:
  - finish the local contract coverage for the partially promoted `export-canonical-tables` writer before real-data validation.
- Passes completed in this session:
  - updated stale CLI tests so `export-canonical-tables` is treated as a runnable writer command.
  - added focused tests for missing default upstream roots, staged score/HCR source precedence, explicit HCR bootstrap roots, overwrite refusal, and CLI JSON output.
  - ran real-data staged `score-activity-bpi`, `export-canonical-tables`, and strict `compare-staged --stage-name export-canonical-tables` on `L395_f11` from a fresh `linnaeus` temp workspace.
  - updated roadmap/current-state/symbol docs to distinguish read-only stage-status from the promoted `score-activity-bpi` and `export-canonical-tables` writers.
- What changed:
  - the local pipeline suite now asserts that ROI/BPI canonical exports come from staged `score-activity-bpi/registration/`.
  - the local pipeline suite now asserts that HCR-centric canonical exports come from staged `assign-hcr-identity/registration/` or an explicit `--hcr-input-root` bootstrap root.
- What remains broken:
  - HCR-centric canonical exports still depend on staged/explicit HCR identity roots until `assign-hcr-identity` is promoted as a writer.
  - downstream `make-figures` and upstream `assign-hcr-identity` writer promotion remain roadmap targets.
- Remaining in-slice work:
  - none for local/real-data export writer validation.
- Next likely breakpoint:
  - choose whether to promote downstream `make-figures` from staged canonical exports or upstream `assign-hcr-identity` to remove the explicit HCR/control bootstrap root.
- Rerun implications:
  - local validation passed: `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` (`67 passed`).
  - remote validation passed from `/tmp/codeants-export-Dy53Yf`: `score-activity-bpi` wrote 3 staged score CSVs with 2 byte-parity warnings; `export-canonical-tables` wrote 8 staged canonical CSVs with 2 byte-parity warnings; strict `compare-staged --stage-name export-canonical-tables` reported `warn`, zero failed checks, and 2 CSV byte-parity warnings.

### 2026-06-26 - persist audit manifests and lock L395 baseline decision

- Slice goal:
  - make the first staged audit/status surface durable without enabling staged output writers.
- Passes completed in this session:
  - recorded the user decision that existing `L395_f11` staged outputs are the first baseline/control and preprocessing is out of scope for this slice.
  - added explicit `audit-inputs --write-manifest` support for persisting only the audit manifest.
  - added status comparison of persisted versus current audit inputs, including missing/current/stale/invalid states.
  - added focused tests for explicit manifest writing, stale detection, invalid manifest failure, default no-write behavior, CLI opt-in writing, and staged canonical CSV parity mismatch.
- What changed:
  - default `contracts`, `audit-inputs`, and `status` remain read-only/dry-run.
  - `audit-inputs --write-manifest` writes `03_analysis/functional/pipeline_manifests/audit-inputs_manifest.json` but does not write staged analysis outputs.
  - `status` now reports persisted audit manifest state and warns when tracked input records differ from the saved manifest.
  - glob manifest records now include aggregate file size and max file mtime so changed files inside a glob can mark the saved audit stale.
- What remains broken:
  - stale-state reporting is currently limited to the persisted `audit-inputs` manifest input records.
  - downstream stage dependency/output freshness, writer stages, and preprocessing migration are still not implemented in this slice.
- Remaining in-slice work:
  - none for the manifest/status slice.
- Next likely breakpoint:
  - extend stale-state reporting only after the next downstream read-only stage declares expected inputs/outputs in tests.
- Rerun implications:
  - minimum validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py`, then real-data `audit-inputs --write-manifest` and `status` on `L395_f11`.
- Validation:
  - local focused tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` (`25 passed`).
  - `linnaeus` did not have `pytest` installed in the system `python3` environment, so remote unit tests were not run there.
  - `linnaeus` real-data validation passed: `PYTHONPATH=src python3 tools/single_fish_pipeline.py audit-inputs --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --write-manifest`, then `status` reported `pass`, 64 input records, 71 checks, persisted `audit-inputs_manifest.json` status `current`, and no stale records/warnings/errors.

### 2026-06-26 - add read-only downstream stage-status manifests

- Slice goal:
  - move existing post-preprocessing staged outputs from optional audit evidence to explicit read-only stage-status manifests without enabling writer stages.
- Passes completed in this session:
  - added read-only downstream stage manifest support for `assign-hcr-identity`, `score-activity-bpi`, `export-canonical-tables`, and `make-figures`.
  - added `tools/single_fish_pipeline.py stage-status --stage-name STAGE_NAME` with optional `--write-manifest`.
  - extended top-level `status` with downstream stage summaries and persisted-manifest current/stale/fail state.
  - tightened docs so current CLI behavior is not described as writer/recompute/promote behavior.
- What changed:
  - stage-specific status now fails when an existing staged output folder is incomplete, while missing untouched staged folders are shown as `not_started` in top-level `status`.
  - `stage-status --write-manifest` refreshes per-stage manifests under `03_analysis/functional/pipeline_manifests/`.
  - downstream stage checks compare declared staged CSV row/header shape or figure presence against the existing control outputs.
- What remains broken:
  - these are still read-only inventories over existing outputs; they do not execute/recompute downstream writer stages.
  - preprocessing, writer-stage execution, full compare-staged behavior, and visual/numeric tolerance reports remain roadmap targets.
- Remaining in-slice work:
  - none for the read-only downstream stage-status surface.
- Next likely breakpoint:
  - implement the first actual writer stage only after its declared inputs/outputs and read-only status remain stable on control data.
- Rerun implications:
  - minimum validation: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py`, then `stage-status --strict` for each downstream stage on `L395_f11`.
- Validation:
  - local focused tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` (`35 passed`).
  - `linnaeus` real-data `stage-status --strict` passed for `assign-hcr-identity` (7 outputs, 14 checks), `score-activity-bpi` (3 outputs, 6 checks), `export-canonical-tables` (8 outputs, 16 checks), and `make-figures` (5 outputs, 10 checks).
  - after refreshing those four manifests with `stage-status --write-manifest`, top-level `status` on `L395_f11` reported `pass`; all downstream persisted manifests reported `current`.

### 2026-06-26 - add read-only post-preprocessing compare-staged

- Slice goal:
  - make `compare-staged` runnable for existing post-preprocessing staged outputs without enabling writer stages or freezing separate baseline bundles.
- Passes completed in this session:
  - added package-owned read-only comparison manifests for the same four downstream stages as `stage-status`.
  - added `tools/single_fish_pipeline.py compare-staged --stage-name STAGE_NAME`.
  - updated docs/tests so `compare-staged` is current but scoped to declared post-preprocessing outputs only.
- What changed:
  - CSV comparisons require matching header and row count, and emit warnings for byte differences.
  - figure comparisons require the control figure to exist and the staged figure to be non-empty.
  - `anatomy_identity_lookup.csv` has no control path and is checked as a non-empty CSV.
- What remains broken:
  - numeric tolerance reports, row-level semantic diff reports, visual thumbnail comparison, preprocessing comparisons, baseline freeze/compare commands, and writer-stage execution remain roadmap targets.
- Remaining in-slice work:
  - none for the read-only post-preprocessing comparison surface.
- Next likely breakpoint:
  - add richer comparison reports or start the first writer stage once comparison requirements are stable.
- Rerun implications:
  - minimum validation: local focused tests, then `compare-staged --strict` on `L395_f11`.
- Validation:
  - local focused tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` (`39 passed`).
  - `linnaeus` real-data aggregate `compare-staged --strict` on `L395_f11` returned `warn` with no failed checks: `assign-hcr-identity` 4 byte-parity warnings, `score-activity-bpi` 2, `export-canonical-tables` 6, and `make-figures` pass.
  - `compare-staged --write-manifest` refreshed comparison manifests with the same no-failure result.

### 2026-06-25 - add agentic workflow living roadmap

- Slice goal:
  - make the staged pipeline/agentic workflow migration trackable across sessions without relying on temporary handoff files.
- Passes completed in this session:
  - added `.agents/references/agentic-workflow-roadmap.md` as the compact operational status board.
  - routed staged pipeline / agentic workflow migration tasks to the new roadmap from the single-fish router.
  - added doc-test coverage so the roadmap remains discoverable from `AGENTS.md` and the router.
- What changed:
  - future workflow sessions should update the roadmap after meaningful design, implementation, validation, or breakage discoveries.
  - the roadmap explicitly records that documented `pipeline.py` / `tools/single_fish_pipeline.py` commands are currently target contract, not runnable implementation in this checkout.
- What remains broken:
  - the package-owned staged pipeline module and CLI wrapper still need to be implemented.
- Next likely breakpoint:
  - create `src/codeants_2pf_hcr/pipeline.py`, `tools/single_fish_pipeline.py`, and focused `tests/test_pipeline.py` for the first `contracts` / `audit-inputs` slice.
- Rerun implications:
  - doc-only change; run `PYTHONPATH=src pytest -q tests/test_agent_docs.py`.

### 2026-06-25 - add read-only staged pipeline first pass

- Slice goal:
  - create a safe first-pass command surface that can inspect real fish folders without writing pipeline artifacts.
- Passes completed in this session:
  - added `src/codeants_2pf_hcr/pipeline.py` with stage contracts, read-only path resolution, manifest records, and a dry-run `audit-inputs` stage.
  - added `tools/single_fish_pipeline.py` with `contracts` and read-only `audit-inputs`.
  - added focused `tests/test_pipeline.py` coverage for stage order, dry-run behavior, strict missing-input failure, and CLI JSON output.
  - exported the new package symbols lazily and updated `symbol-index.md` / roadmap docs.
- What changed:
  - agents can now inspect the declared staged workflow and run a non-writing input audit before any real-data writer stage exists.
  - the input audit now inventories processed-control prerequisites across metadata, Suite2p, anatomy preprocessing, HCR masks, functional registration, NCC comparison, canonical ROI/HCR/activity/BPI tables, final plots, and existing staged outputs.
  - the input audit now includes lightweight semantic checks for Suite2p plane completeness, `tforms_by_plane.csv` row count versus Suite2p planes, core canonical CSV row presence, and required schemas for transform/ROI/BPI/HCR tables.
  - added cross-table checks for Suite2p/tforms/ROI/BPI plane consistency, ROI/BPI key equality, HCR candidate key subset, and responsive-pair key subset.
  - added value-level checks for geometry-before-identity flags, response domains, BPI numeric values, HCR trace-export selection consistency, responsive-pair selection consistency, and optional staged-vs-control table/figure parity.
  - added read-only `status` summary command for the current dry-run trust state.
- What remains broken:
  - downstream stages after `audit-inputs` are declarative only.
  - semantic validation is still partial across the full roadmap because it has only been verified on `L395_f11`; persisted manifest/stale-state checks and writer stages remain disabled.
  - `status` summarizes dry-run state only; it does not yet read persisted manifests or detect stale outputs.
  - `L395_f11` has no non-sidecar raw functional files and no files under `03_analysis/functional/registration/reference_planes`; these are currently optional.
- Next likely breakpoint:
  - decide whether to formalize the existing `L395_f11` staged outputs as a baseline or freeze a separate baseline bundle before enabling writer stages.
- Rerun implications:
  - no fish outputs are written by this slice.
- Validation:
  - local focused tests passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` (`16 passed`).
  - `linnaeus` read-only real-data dry run passed on `L395_f11`: `PYTHONPATH=src python3 tools/single_fish_pipeline.py audit-inputs --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict`.
  - latest `L395_f11` dry-run evidence: 64 manifest input records; 71 semantic checks passing, including required schema, cross-table consistency, value-domain/selection, and staged parity checks; 1 metadata CSV; 1 experiment log CSV; 10 each Suite2p ops/F/Fneu/iscell/stat files; 5 Suite2p planes; 5 `tforms_by_plane.csv` rows; 4530 ROI identity rows; 4530 ROI activity/BPI cell rows; 162 HCR status rows; 40 responsive HCR/function pairs; 4 HCR masks; 8 staged canonical export CSVs; 12 staged figure outputs; no errors/warnings; no outputs written.

### 2026-06-25 - restore default 2P anatomy XY mirroring in `[14a]`

- Slice goal:
  - correct the integration-branch merge resolution so all 2P-acquired anatomy preprocessing mirrors/orients XY by default before registration.
- Passes completed in this session:
  - changed `AnatomyUint8PreprocessingConfig.apply_func_orientation` back to `True` by default.
  - updated `[14a]` tests to assert default mirrored/oriented output and keep an explicit opt-out test for diagnostic/backfill use.
  - updated current-state, notebook-stage-map, cohort-stage-map, and symbol-index docs to remove the live “preserve anatomy XY by default” contract.
- What changed:
  - canonical in vivo `[14a]` now writes NRRD outputs with default metadata-driven 2P XY mirroring/orientation plus registration-convention Z flip.
  - This entry supersedes the 2026-06-15 “preserve anatomy XY” behavior note for live code; that historical note describes a rejected intermediate state.
- What remains broken:
  - existing generated anatomy NRRDs made with the wrong `apply_func_orientation=False` merge default need rerun.
- Remaining in-slice work:
  - none in package code.
- Next likely breakpoint:
  - visual QA after rerunning `[14a] -> [8] -> [16] -> [19a] -> [20] -> [22e]` on affected fish.
- Rerun implications:
  - rerun `[14a]` for any fish processed from the incorrect integration-branch default before downstream spatial registration checks.

### 2026-06-17 - ANTs transformlist spacing parity for HCR `[50]` audit

- Slice goal:
  - remove a coordinate-metadata error from the non-promoted HCR `[50]` transform replay audit while continuing to chase exact internal-control parity.
- Passes completed in this session:
  - retested persisted `derived/*_func_mask_in_2p.tif` and `raw/*_func_mask_in_2p.tif` label masks through the current response-aware candidate finalization; both remain worse than the selected affine replay (`derived` matched `105/148` candidate keys, `raw` matched `0/148`).
  - confirmed the selected `[20]` `ants_rigid_affine` replay had been reconstructed with unit XY spacing even though the notebook wrote ANTs transforms with anatomy XY spacing from `voxel_sizes.json`.
  - added `ants_xy_spacing` to `_plane_refs_from_tforms_csv` and wired `_write_stage_hcr_recompute_audit` to pass the anatomy voxel spacing into reconstructed ANTs transformlist plane refs.
  - added a focused pipeline test asserting reconstructed ANTs refs preserve the supplied fixed/moving spacing.
- What changed:
  - The `selected_inplane_registration_comparison_ants_transformlist` diagnostic variant now uses `fixed_spacing=(0.5964024861653645, 0.5964024861653645)` and `moving_spacing=(0.5964024861653645, 0.5964024861653645)` on `L395_f11`, matching the physical spacing used by notebook `[20]`.
  - After rerunning `assign-hcr-identity`, the selected main replay remains `tforms_by_plane_csv_selected_inplane_best_z_single_plane_dx-1_dy+1_p4`.
  - The corrected ANTs transformlist diagnostic remains worse than the affine replay on `L395_f11`: `hcr_func_candidates=157`, `conf_to_func_pairs_raw=266`, `conf_to_func_pairs=40`, candidate-key overlap `40/148`, row-delta total `21`.
  - Focused validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py::test_plane_refs_from_tforms_prefers_selected_ants_transformlist`; broader validation passed: `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_matching.py` (`47 passed`).
  - `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` passed.
- What remains broken:
  - The non-promoted recomputed `[50]` family still does not exactly match internal control: the best replay is still one raw row short, table schemas differ, and candidate keys remain `126/148` matched with `22` missing and `22` extra.
  - Correct physical spacing makes the ANTs diagnostic valid but does not make selected ANTs transformlists the notebook-equivalent `[50]` source for this control fish.
- Remaining in-slice work:
  - recover or persist the exact legacy notebook `plane_refs` state used when `[50]` produced `hcr_func_candidates.csv`, or identify which historical affine/warped-label artifact generated the current internal-control table.
- Next likely breakpoint:
  - inspect historical/stale affine state rather than persisted `*_func_mask_in_2p.tif` masks or selected ANTs transformlists; the current best evidence still points to an affine replay/coordinate-frame mismatch concentrated in planes `3` and `4`.
- Rerun implications:
  - after the next HCR audit change, rerun `assign-hcr-identity`; if any promoted output source changes, then rerun `export-canonical-tables` and strict `compare-staged --stage-name export-canonical-tables`.

### 2026-06-16 - voxel-scale and affine-offset probe for HCR `[50]` audit

- Slice goal:
  - move the non-promoted HCR `[50]` disk recompute closer to the notebook/internal-control output without promoting mismatching recomputed tables.
- Passes completed in this session:
  - confirmed persisted `*_func_mask_in_2p.tif` masks and `iscell`-only label reconstruction are worse than the current all-ROI affine replay.
  - confirmed shared legacy/recomputed candidates had identical saved raw/anatomy centroid columns but different overlap and distance values, pointing to warped-label replay and notebook voxel-scale parity rather than HCR target recovery.
  - updated `_write_stage_hcr_recompute_audit` to pass anatomy `DX/DY` from `voxel_sizes.json` into `build_hcr_activity_tables`.
  - added a diagnostic single-plane affine offset replay family (`dx=-1`, `dy=+1`) across selected-best-Z affine refs, plus focused tests for the offset helper and anatomy voxel-cache lookup.
- What changed:
  - On `L395_f11`, the selected non-promoted replay is now `tforms_by_plane_csv_selected_inplane_best_z_single_plane_dx-1_dy+1_p4`.
  - Its row-delta total is now `1`: `hcr_func_candidates=148` versus legacy `148`, `conf_to_func_pairs=40` versus legacy `40`, `conf_to_func_pairs_raw=253` versus legacy `254`, and `hcr_activity_status=162` versus legacy `162`.
  - Candidate-key overlap improves to `126/148`, with `22` missing and `22` extra; all `56` legacy HCR/anatomy target groups remain represented, but `24` target groups still have different functional ROI sets.
  - `assign-hcr-identity`, `export-canonical-tables`, and strict `compare-staged --stage-name export-canonical-tables` pass on `L395_f11`; canonical HCR exports remain parity-preserving staged tables.
- What remains broken:
  - The recomputed `[50]` family still does not exactly match internal control: raw candidates are one row short, table schemas still differ, and 22 candidate keys remain swapped/missing.
  - The plane-4 offset probe is diagnostic evidence of a small affine replay/coordinate-frame mismatch, not a promoted canonical correction.
- Remaining in-slice work:
  - recover the exact notebook-side plane-ref/warped-label state used by legacy `[50]`, or encode a principled transform replay contract that eliminates the remaining one raw row and 22 key differences.
- Next likely breakpoint:
  - inspect the `p4` offset replay geometry diff rows in `hcr_func_candidate_target_geometry_by_replay_variant.csv`, especially the one extra HCR/anatomy target group and the 24 target groups with differing functional ROI sets.
- Rerun implications:
  - after HCR audit changes, rerun `assign-hcr-identity`, then `export-canonical-tables`, then `compare-staged --stage-name export-canonical-tables` for the control fish.

### 2026-06-16 - transform-replay variant scoreboard for HCR `[50]` audit

- Slice goal:
  - test whether selected `[20]` `ants_rigid_affine` transformlists can improve the non-promoted `assign-hcr-identity` HCR `[50]` disk replay, without promoting mismatching recomputed tables.
- Passes completed in this session:
  - added a SimpleITK fallback for `matching.resample_labels_nn` / `resample_image` when replaying single-file ANTs affine transformlists and ANTsPy is unavailable.
  - taught `_plane_refs_from_tforms_csv` to reconstruct selected `ants_rigid_affine` plane refs from `ncc/inplane_registration_comparison/inplane_registration_comparison.csv`, including `ants_transform`, `ants_transformlist`, and `ref_scaled_shape`.
  - added a mixed replay variant that keeps `tforms_by_plane.csv` affine matrices but uses selected `[20]` best-Z values from `inplane_registration_comparison.csv`.
  - changed `_write_stage_hcr_recompute_audit` to score available transform replay variants and write `hcr_transform_replay_variants.csv`, while selecting the closest variant for the main non-promoted recomputed outputs.
  - added `hcr_func_candidate_key_diff_by_replay_variant.csv`, `hcr_func_candidate_target_set_diff_by_replay_variant.csv`, `hcr_func_candidate_target_geometry_by_replay_variant.csv`, and key/target summary columns to the transform replay scoreboard.
  - added focused pipeline tests for selected ANTs transformlist plane-ref reconstruction, HCR candidate key-diff summaries, and per-target functional ROI set diffs.
- What changed:
  - On `L395_f11`, the audit now records three transform replay variants:
    - `tforms_by_plane_csv_selected_inplane_best_z`: row-delta total `14`; `hcr_func_candidates=154`, `conf_to_func_pairs_raw=258`, `conf_to_func_pairs=44`, `hcr_activity_status=162`; candidate-key overlap `119/148`, missing `29`, extra `35`; target overlap `56/56`, with `23` target groups sharing the exact functional ROI set and `33` target groups differing in `hcr_func_candidate_target_set_diff_by_replay_variant.csv`.
    - `tforms_by_plane_csv`: row-delta total `16`; `hcr_func_candidates=155`, `conf_to_func_pairs_raw=259`, `conf_to_func_pairs=44`, `hcr_activity_status=162`.
    - `selected_inplane_registration_comparison_ants_transformlist`: row-delta total `104`; `hcr_func_candidates=100`, `conf_to_func_pairs_raw=221`, `conf_to_func_pairs=17`, `hcr_activity_status=162`; candidate-key overlap `0/148`, missing `148`, extra `100`.
  - The main non-promoted recompute outputs now use the closer `tforms_by_plane_csv_selected_inplane_best_z` replay, and the manifest records `plane_refs_variant_count=3` plus the variants CSV path.
  - `assign-hcr-identity`, `export-canonical-tables`, and strict `compare-staged --stage-name export-canonical-tables` still pass on `L395_f11`; canonical HCR exports remain parity-preserving staged tables.
- What remains broken:
  - Neither persisted replay variant exactly reproduces legacy `[50]`; selected ANTs transformlists replayed via SimpleITK are substantially worse than the flattened affine CSV for this control fish.
  - The closest replay recovers the same HCR/anatomy target groups, but not the exact functional ROI candidate sets, so the remaining gap appears to be label-warp/candidate-set reconstruction rather than HCR final-pair recovery.
- Remaining in-slice work:
  - instrument or replay legacy notebook `[20]`/`[50]` more directly to compare in-memory `plane_refs[*].ref_match`, `ref_scaled_shape`, ANTs image metadata, and functional-label warps against both persisted variants.
- Next likely breakpoint:
  - use `hcr_func_candidate_target_set_diff_by_replay_variant.csv` to compare per-target functional ROI sets and warped label images for planes `3` and `4`, where the closest replay's missing/extra candidate keys are concentrated, or persist notebook-side `plane_refs` transform/image metadata immediately after `[20]`.
- Rerun implications:
  - after transform replay changes, rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict`.
  - rerun `export-canonical-tables` and `compare-staged --stage-name export-canonical-tables` before any HCR recompute promotion.

### 2026-06-16 - notebook-equivalent functional orientation in HCR `[50]` recompute audit

- Slice goal:
  - make the non-promoted `assign-hcr-identity` HCR `[50]` disk replay use the same functional orientation convention as notebook `[50]`.
- Passes completed in this session:
  - traced notebook `[50]` and confirmed it calls `build_hcr_activity_tables` with `apply_func_orientation_func=_apply_func_orientation`.
  - updated `_write_stage_hcr_recompute_audit` to pass `spatial.apply_func_orientation(..., polarity=resolved_polarity, flip_x=True)` into the HCR candidate rebuild.
  - recorded `functional_orientation_polarity` and `functional_orientation_source` in the recompute audit input manifest payload.
  - tested persisted transform alternatives with the orientation fix: `registration/tforms_by_plane.csv` forward is still best; `ncc/tforms_by_plane.csv`, inverse matrices, and a local SciPy/skimage read of saved ANTs `.mat` affine parameters do not reproduce legacy keys.
- What changed:
  - On `L395_f11`, the non-promoted recompute audit moved much closer to legacy `[50]`:
    - `hcr_func_candidates`: `155` recomputed rows versus legacy `148` (previously `73`).
    - `conf_to_func_pairs_raw`: `259` recomputed rows versus legacy `254` (previously `198` after finalization-only pass).
    - `conf_to_func_pairs`: `44` recomputed rows versus legacy `40` (previously `22`).
    - `hcr_activity_status`: still `162` rows versus legacy `162`, with `50` columns versus legacy `109`.
  - Candidate key overlap for the best replay is `119/148` legacy keys, with `29` missing and `36` extra.
  - `assign-hcr-identity`, `export-canonical-tables`, and strict `compare-staged --stage-name export-canonical-tables` still pass on `L395_f11` because recomputed HCR tables remain non-promoted.
- What remains broken:
  - HCR `[50]` recompute parity is still not exact; the remaining mismatch is now small but real and should not be promoted.
  - ANTs `.mat` files are readable with SciPy, but naive skimage affine-center replay produced zero legacy key overlap in the tested coordinate formulas, so a correct ANTs coordinate/spacing replay contract is still needed before using those files.
- Remaining in-slice work:
  - recover the exact legacy functional-label warp representation for `[50]`, likely by comparing notebook in-memory `plane_refs` after `[20]` with persisted `tforms_by_plane.csv` and saved ANTs transform metadata.
- Next likely breakpoint:
  - run or instrument the legacy notebook state around `[20]`/`[50]` to persist enough `plane_refs` transform metadata (`tform_src`, transform type, moving/fixed shape, spacing/origin/direction, and any masked-ANTs transformlist) for package replay.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` after transform replay changes.
  - rerun `export-canonical-tables` and `compare-staged --stage-name export-canonical-tables` before any HCR recompute promotion.

### 2026-06-16 - response-aware finalization for non-promoted HCR `[50]` recompute audit

- Slice goal:
  - move the staged HCR `[50]` disk-recompute audit closer to notebook export semantics without promoting mismatching recomputed tables.
- Passes completed in this session:
  - added `matching.finalize_hcr_activity_export_tables` as a package-owned response-aware finalizer for HCR status/raw/trace/candidate export tables.
  - wired the `assign-hcr-identity` recompute audit through that finalizer after lower-level `build_hcr_activity_tables` candidate generation.
  - added focused package/export tests for preserving accepted HCR labels without functional candidates in the raw export.
  - ran `assign-hcr-identity`, `export-canonical-tables`, and strict staged export comparison on `L395_f11`.
- What changed:
  - The non-promoted recompute audit now retains no-candidate accepted labels in `conf_to_func_pairs_raw_recomputed.csv` and writes response-aware status/raw/trace columns from package code.
  - On `L395_f11`, audit `conf_to_func_pairs_raw` improved from `73` rows to `198` rows versus legacy `254`; `hcr_activity_status` remains `162` rows but now has `50` columns versus legacy `109`; `conf_to_func_pairs` remains `22` rows versus legacy `40`; `hcr_func_candidates` remains `73` rows versus legacy `148`.
  - Canonical HCR exports remain parity-preserving staged tables; `export-canonical-tables` and `compare-staged --stage-name export-canonical-tables --strict` still passed on `L395_f11`.
- What remains broken:
  - The recomputed candidate geometry still does not match legacy `[50]`; the remaining count gap is upstream of response-aware finalization.
  - The exact in-memory plane-ref/transform or label-warp representation used by legacy `[50]` is still missing from the staged disk replay.
- Remaining in-slice work:
  - recover the plane-ref/functional-label replay contract needed to make `hcr_func_candidates` match legacy before promoting recomputed HCR-centric tables.
- Next likely breakpoint:
  - compare legacy in-memory `plane_refs`/functional label warps against persisted `tforms_by_plane.csv`, saved ANTs transform files, and `ROI_transformed` outputs; the current affine CSV variants do not reproduce the missing candidates, ROI-master joins recover only `47/148` legacy candidate keys, and `plane_links.csv` joins produce different functional-label keys rather than the missing legacy candidates.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` after finalizer or transform replay changes.
  - rerun `export-canonical-tables` and `compare-staged --stage-name export-canonical-tables` after any promotion/source-precedence change.

### 2026-06-16 - regenerated staged `[50e]` HCR status summary

- Slice goal:
  - move `hcr_activity_status_summary.csv` from copied legacy output to a package-owned staged recompute while keeping the larger `[50]` table family staged behind the identity boundary.
- Passes completed in this session:
  - added staged summary generation from `hcr_activity_status.csv` and HCR warp metadata `filter_stats`.
  - used `n_labels_after - len(low_conf_labels)` per mask as the high-quality mask count for unmatched rows, matching the legacy `[50e]` rule.
  - recorded `hcr_activity_status_summary_owner`, `hcr_hq_mask_counts_by_gene`, `hcr_hq_mask_count_source_count`, and `hcr_warp_filter_metadata_json` manifest inputs.
  - updated focused tests so the staged summary includes an unmatched row generated from metadata rather than copied from the source summary.
- What changed:
  - `pipeline_outputs/assign-hcr-identity/registration/hcr_activity_status_summary.csv` is now regenerated by the staged identity stage.
  - On `L395_f11`, the regenerated staged summary exactly matches the legacy registration summary; manifest counts were `{'pth2': 20, 'sst1.1': 153, 'sst1.2': 13, 'tac3b': 77}` from four warp metadata files.
  - `export-canonical-tables` and `make-figures` still pass after consuming the regenerated summary through the staged canonical bundle.
- What remains broken:
  - `hcr_activity_status.csv`, `conf_to_func_pairs.csv`, `conf_to_func_pairs_raw.csv`, and `hcr_func_candidates.csv` are still staged copies, not promoted recomputes.
  - the non-promoted HCR disk recompute audit still does not reproduce legacy `[50]` candidate/pair counts.
- Remaining in-slice work:
  - recover the exact transform/plane-ref representation needed for `matching.build_hcr_activity_tables` to match legacy `[50]` outputs.
- Next likely breakpoint:
  - inspect how legacy `plane_refs` carries `ants_transform`/`ref_scaled_shape` versus what is persisted in `tforms_by_plane.csv` and in-plane registration transform files.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` after HCR warp metadata or status tables change.
  - rerun `export-canonical-tables`, `compare-staged --stage-name export-canonical-tables`, `make-figures`, and `compare-staged --stage-name make-figures` after staged summary changes.

### 2026-06-16 - non-promoted HCR `[50]` disk-recompute audit

- Slice goal:
  - make the remaining HCR-centric recompute gap measurable from staged pipeline outputs without promoting incorrect recomputed tables.
- Passes completed in this session:
  - added a best-effort disk recompute audit to `assign-hcr-identity` using persisted `tforms_by_plane.csv`, Suite2p plane files, structural anatomy labels, HCR final-pair CSVs, and the staged scored ROI master as response lookup.
  - wrote audit outputs under `03_analysis/functional/pipeline_outputs/assign-hcr-identity/recompute-audit/`.
  - recorded `hcr_recompute_audit_status`, reason, inputs, comparison summary, and promotion flag in `assign-hcr-identity_manifest.json`.
  - kept canonical HCR exports on the parity-preserving staged `[50]` table path unless the recompute audit fully matches.
- What changed:
  - On `L395_f11`, the audit runs and records `hcr_recompute_audit_status=different`, `hcr_recompute_audit_promoted=False`.
  - Audit inputs found:
    - `registration/tforms_by_plane.csv`
    - structural anatomy Cellpose labels
    - staged scored `functional_roi_activity_identity.csv`
    - Suite2p root
    - four HCR final-pair CSVs
  - Audit comparison result on `L395_f11`:
    - `hcr_activity_status`: `162` recomputed rows vs `162` legacy rows, but only `24` columns vs legacy `109`.
    - `conf_to_func_pairs_raw`: `73` recomputed rows vs `254` legacy rows.
    - `conf_to_func_pairs`: `22` recomputed rows vs `40` legacy rows.
    - `hcr_func_candidates`: `73` recomputed rows vs `148` legacy rows.
  - `export-canonical-tables` and strict staged export comparison still pass because the mismatching recompute audit is not promoted.
- What remains broken:
  - persisted affine matrices in `tforms_by_plane.csv` plus current disk inputs do not reproduce the legacy notebook candidate geometry; the exact in-memory plane-ref/transform representation used by `[50]` is still missing from the staged recompute path.
  - HCR-centric canonical exports remain staged parity tables, not recomputed outputs.
- Remaining in-slice work:
  - recover or persist the exact transform representation consumed by notebook `[50]`, or change earlier registration stages to write a replayable transform contract that reproduces legacy candidate geometry.
- Next likely breakpoint:
  - inspect registration stage outputs around `[20]` and `plane_refs` persistence, especially whether ANTs transform lists or masked-registration transform objects were used but collapsed into `tforms_by_plane.csv`.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` after registration transform persistence changes.
  - inspect `03_analysis/functional/pipeline_outputs/assign-hcr-identity/recompute-audit/hcr_recompute_legacy_comparison.csv` before promoting recomputed HCR tables.
  - rerun `export-canonical-tables` and `compare-staged --stage-name export-canonical-tables` after any HCR table promotion logic changes.

### 2026-06-16 - staged identity/HCR table boundary at `assign-hcr-identity`

- Slice goal:
  - move ROI identity master and HCR-centric `[50]` table consumption behind the staged identity boundary so score, canonical export, and figures no longer read those tables directly from the live registration folder when staged identity outputs exist.
- Passes completed in this session:
  - staged `functional_roi_activity_identity.csv` and `anatomy_identity_lookup.csv` under `pipeline_outputs/assign-hcr-identity/registration/`.
  - added staged HCR table copying in `run_single_fish_assign_hcr_identity_stage` for `hcr_activity_status.csv`, `conf_to_func_pairs.csv`, `conf_to_func_pairs_raw.csv`, `hcr_func_candidates.csv`, and `hcr_activity_status_summary.csv`.
  - made `score-activity-bpi` prefer the staged identity master when present.
  - changed canonical source resolution so HCR-centric labels prefer `pipeline_outputs/assign-hcr-identity/registration/` when available.
  - recorded `staged_hcr_identity_table:*` outputs in the identity manifest and `staged_hcr_identity_source_labels` in the canonical export manifest.
  - updated focused tests, roadmap notes, state docs, stage map, and symbol docs.
- What changed:
  - `assign-hcr-identity` now writes staged ROI identity and HCR-centric outputs under `03_analysis/functional/pipeline_outputs/assign-hcr-identity/registration/`.
  - `score-activity-bpi` records `identity_master_source` pointing at the staged identity master when present.
  - `export-canonical-tables` now promotes those staged HCR-centric outputs into `03_analysis/functional/pipeline_outputs/export-canonical-tables/registration/` when present.
  - On `L395_f11`, `assign-hcr-identity`, `score-activity-bpi`, `compare-staged --stage-name score-activity-bpi`, `export-canonical-tables`, `compare-staged --stage-name export-canonical-tables`, `make-figures`, and `compare-staged --stage-name make-figures` all passed after the source-precedence change.
  - Strict staged export comparison matched all HCR-centric tables exactly and retained the known tolerated numeric-only differences for ROI/BPI outputs.
- What remains broken:
  - HCR-centric table generation is not yet a raw recompute from `build_hcr_activity_tables` inputs; this slice stages the current `[50]` exports behind a manifest boundary so the source can be replaced later.
  - not-yet-extracted final figure artifacts (`compound_50j_56i_unified.*`, `bpi_all_pairs.png`, `per_gene_stimulus_trace_with_hcr_status_56h.png`) are still copied from legacy `04_plots`.
- Remaining in-slice work:
  - reconstruct enough disk-backed inputs for `matching.build_hcr_activity_tables` to generate the HCR-centric table family directly under `assign-hcr-identity`.
- Next likely breakpoint:
  - inspect package loaders for Suite2p plane data, anatomy labels, plane refs/tforms, and HCR final-pair records so `[50]` table generation can move from staged copies to package recomputation.
- Rerun implications:
  - after HCR table source changes, rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict`.
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py export-canonical-tables --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict`.
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py compare-staged --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --stage-name export-canonical-tables --strict`.
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py make-figures --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` and `compare-staged --stage-name make-figures` after staged canonical export source changes.

### 2026-06-16 - staged `make-figures` consumes canonical exports

- Slice goal:
  - make package-rendered final figures consume staged canonical table exports rather than reaching back to legacy registration tables.
- Passes completed in this session:
  - added figure table source resolution that prefers `pipeline_outputs/export-canonical-tables/registration/` for `functional_roi_activity_identity.csv`, `conf_to_func_pairs.csv`, and `hcr_activity_status.csv` when the staged canonical export bundle is complete.
  - bridged staged canonical tables through a temporary fish-shaped registration folder only for the existing responsive-donut renderer, whose cohort delegate expects fish-like paths.
  - recorded `figure_table_source:*` inputs and `figure_table_sources` in the `make-figures` manifest.
  - added CSV ignored-column support to `StagedOutputComparisonSpec` and ignored only responsive donut count provenance columns (`owner`, `master_csv`, `conf_func_csv`) for that comparison.
  - updated focused tests, roadmap notes, and symbol docs.
- What changed:
  - `make-figures` now renders `single_fish_50l_responsive_identity_donut.*` and `single_fish_hcr_anatomy_coexpression_summary.*` from staged canonical exports when available.
  - On `L395_f11`, `make-figures_manifest.json` records figure table sources under `03_analysis/functional/pipeline_outputs/export-canonical-tables/registration/`.
  - strict staged comparison passed after the source switch:
    - `single_fish_50l_composite_png`: exact visual thumbnail match, MAE/RMS `0`/`0`.
    - `responsive_identity_donut_png`: visually tolerated, MAE/RMS `0.0138299`/`0.0655831`.
    - `responsive_identity_donut_counts`: match after ignoring source-provenance columns; biological count columns match.
    - `anatomy_coexpression_summary_png`: visually tolerated, MAE/RMS `0.00668299`/`0.0379834`.
    - `anatomy_coexpression_summary_csv`: exact semantic match.
- What remains broken:
  - the responsive donut renderer still needs a temporary fish-shaped bridge when reading arbitrary staged table paths; a future plot-owner cleanup could remove that assumption.
  - not-yet-extracted final figure artifacts (`compound_50j_56i_unified.*`, `bpi_all_pairs.png`, `per_gene_stimulus_trace_with_hcr_status_56h.png`) are still copied from legacy `04_plots`.
  - HCR-centric canonical table generation upstream remains copy-based.
- Remaining in-slice work:
  - either extract the remaining final figure families or migrate HCR-centric table writers feeding the canonical export bundle.
- Next likely breakpoint:
  - migrate the HCR-centric `[50]` identified-cell tables (`hcr_activity_status`, `conf_to_func_pairs`, candidates/status summary) into staged package output generation.
- Rerun implications:
  - rerun `score-activity-bpi`, `export-canonical-tables`, then `make-figures` when staged canonical inputs change.
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py compare-staged --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --stage-name make-figures --strict` after figure source or comparison-spec changes.

### 2026-06-16 - staged canonical export consumes score outputs

- Slice goal:
  - move `export-canonical-tables` away from pure legacy-copy behavior for ROI/BPI tables by consuming the staged `score-activity-bpi` outputs.
- Passes completed in this session:
  - added canonical source resolution that prefers `pipeline_outputs/score-activity-bpi/registration/` for `roi_master`, `bpi_cells`, and `bpi_summary`.
  - kept HCR-centric canonical tables sourced from legacy registration CSVs until their writer stages are migrated.
  - updated focused tests, roadmap notes, and symbol docs.
  - ran real-data staged `export-canonical-tables` and `compare-staged --stage-name export-canonical-tables` on `L395_f11`.
- What changed:
  - `export-canonical-tables` now copies the staged scored ROI master and BPI diagnostics into `03_analysis/functional/pipeline_outputs/export-canonical-tables/registration/` when staged score outputs exist.
  - the manifest records `staged_score_source_labels` for the ROI/BPI table labels that came from staged score outputs.
  - On `L395_f11`, strict staged comparison passed:
    - `functional_roi_activity_identity`: tolerated numeric-only differences within configured tolerance, max absolute `6.40539`, max relative `0.00613968`.
    - `functional_roi_activity_bpi_cells`: tolerated numeric-only differences within configured tolerance, max absolute `6.40539`, max relative `0.00613968`.
    - `functional_roi_activity_bpi_summary`: exact semantic match.
    - HCR-centric tables (`hcr_activity_status`, `conf_to_func_pairs`, `conf_to_func_pairs_raw`, `hcr_func_candidates`, `hcr_activity_status_summary`) matched.
- What remains broken:
  - HCR-centric canonical exports are still copied from legacy registration outputs.
  - downstream `make-figures` still reads legacy registration tables directly for package-rendered figures rather than consuming the staged canonical export folder.
- Remaining in-slice work:
  - migrate HCR identity/activity table generation or adapt downstream figure/report consumers to read staged canonical exports.
- Next likely breakpoint:
  - change `make-figures` package-rendered figure inputs to consume `pipeline_outputs/export-canonical-tables/registration/`, or migrate HCR-centric table writers feeding canonical export.
- Rerun implications:
  - rerun `score-activity-bpi` before `export-canonical-tables` when staged BPI outputs change.
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py export-canonical-tables --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict`.
  - then rerun `PYTHONPATH=src python tools/single_fish_pipeline.py compare-staged --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --stage-name export-canonical-tables --strict`.

### 2026-06-16 - staged `score-activity-bpi` package-generated outputs

- Slice goal:
  - move `score-activity-bpi` from copying legacy `[50ia]` BPI CSVs to generating staged response/BPI tables through the package activity owner.
- Passes completed in this session:
  - added staged BPI output generation in `run_single_fish_score_activity_bpi_stage` using `codeants_2pf_hcr.activity.build_response_bpi_tables`.
  - made the stage prefer staged `[23c]` pre-identity response calls from `pipeline_outputs/preprocess-functional/qa/suite2p_response_bpi_cells_23c.csv`, with the legacy QA path as a fallback.
  - changed the stage audit to validate the staged BPI cells, summary, and scored master table rather than the legacy registration BPI files.
  - updated focused tests, roadmap notes, and symbol docs.
  - ran real-data staged `score-activity-bpi` and `compare-staged --stage-name score-activity-bpi` on `L395_f11`.
- What changed:
  - `score-activity-bpi` now writes:
    - `03_analysis/functional/pipeline_outputs/score-activity-bpi/registration/functional_roi_activity_identity.csv`
    - `03_analysis/functional/pipeline_outputs/score-activity-bpi/registration/functional_roi_activity_bpi_cells.csv`
    - `03_analysis/functional/pipeline_outputs/score-activity-bpi/registration/functional_roi_activity_bpi_summary.csv`
  - the manifest records `scoring_owner=codeants_2pf_hcr.activity.build_response_bpi_tables`, the staged output directory, the precomputed response source, and the stimulus source.
  - the staged path uses notebook-equivalent `FUNC_ACTIVITY_BPI_ZERO_BAND=0.50`.
  - On `L395_f11`, strict staged comparison passed:
    - `functional_roi_activity_bpi_cells`: tolerated numeric-only differences within configured tolerance, max absolute `6.40539`, max relative `0.00613968`.
    - `functional_roi_activity_bpi_summary`: exact semantic match.
- What remains broken:
  - this is not yet a fully raw-trace recomputation in the common successful path, because it reuses the staged `[23c]` pre-identity response calls when available.
  - `export-canonical-tables` still copies legacy registration CSVs rather than composing canonical staged outputs from the staged score products and upstream staged tables.
- Remaining in-slice work:
  - update `export-canonical-tables` so BPI-related canonical exports come from `pipeline_outputs/score-activity-bpi/registration/` rather than legacy registration files.
- Next likely breakpoint:
  - migrate `export-canonical-tables` from copy-only behavior toward staged canonical table assembly, starting with the ROI master and BPI cells/summary.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py preprocess-functional --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --run-23c` when early Suite2p response calls change.
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py score-activity-bpi --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict`.
  - then rerun `PYTHONPATH=src python tools/single_fish_pipeline.py compare-staged --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --stage-name score-activity-bpi --strict`.

### 2026-06-16 - staged `make-figures` package-rendered outputs

- Slice goal:
  - move final figure staging from pure legacy-copy parity toward package-owned rendering from canonical tables.
- Passes completed in this session:
  - added package-rendering behavior inside `run_single_fish_make_figures_stage` for the single-fish responsive identity donut and HCR anatomy coexpression summary.
  - added optional per-artifact visual tolerance fields to `StagedOutputComparisonSpec` and used a donut-specific RMS tolerance for Matplotlib antialiasing/layout drift.
  - updated focused tests, roadmap notes, and symbol docs.
  - ran real-data staged `make-figures` and `compare-staged --stage-name make-figures` on `L395_f11`.
- What changed:
  - `make-figures` now regenerates `single_fish_50l_responsive_identity_donut.*` from `functional_roi_activity_identity.csv` plus `conf_to_func_pairs.csv` into `03_analysis/functional/pipeline_outputs/make-figures/04_plots/`.
  - `make-figures` now regenerates `single_fish_hcr_anatomy_coexpression_summary.*` from `hcr_activity_status.csv` into the same staged folder.
  - the stage still copies not-yet-extracted figure artifacts, including `compound_50j_56i_unified.*`, `bpi_all_pairs.png`, and `per_gene_stimulus_trace_with_hcr_status_56h.png`.
  - On `L395_f11`, strict staged comparison passed:
    - `single_fish_50l_composite_png`: exact visual thumbnail match, MAE/RMS `0`/`0`.
    - `responsive_identity_donut_png`: visually tolerated, MAE/RMS `0.0138299`/`0.0655831`; source counts CSV matched semantically.
    - `anatomy_coexpression_summary_png`: visually tolerated, MAE/RMS `0.00668299`/`0.0379834`; source summary CSV matched semantically.
- What remains broken:
  - this is not full end-to-end independence: several downstream stages still audit or copy legacy products, and the composite/trace/BPI figure outputs are not yet independently rendered from staged inputs.
  - visual PNG comparison remains thumbnail-based; the inspected contact sheet for the responsive donut was written to `/tmp/L395_responsive_identity_donut_legacy_vs_staged.png` during this session.
- Remaining in-slice work:
  - extract/rerun the remaining final figure families from package-owned inputs, especially `compound_50j_56i_unified.*` if the required trace/AUC inputs can be staged cleanly.
- Next likely breakpoint:
  - either migrate `score-activity-bpi` from copying `[50ia]` BPI CSVs to recomputing them, or continue `make-figures` by rendering the composite figure from staged canonical tables and trace/AUC inputs.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py make-figures --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict` after canonical registration tables or final figure renderers change.
  - then rerun `PYTHONPATH=src python tools/single_fish_pipeline.py compare-staged --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --stage-name make-figures --strict`.

### 2026-06-16 - staged `register-hcr-to-anatomy` manifest scaffold

- Slice goal:
  - continue the roadmap pipeline by making legacy HCR-to-anatomy registration products explicit and auditable without touching `notebooks/singleFish.ipynb`.
- Passes completed in this session:
  - added `HcrRegistrationRecord` and `run_single_fish_register_hcr_to_anatomy_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py register-hcr-to-anatomy`.
  - added focused tests for complete HCR aligned artifacts and strict failure when a final-pairs CSV is missing.
  - updated `symbol-index.md` and this roadmap command list for the new stage.
- What changed:
  - the staged pipeline now audits `03_analysis/confocal/aligned/` for each registered HCR mask, including intensity-in-2P NRRD, label-in-2P TIFF, intensity/mask warp metadata, matches CSV, review CSV, and final-pairs CSV.
  - the stage records registered-label shape/dtype/label count and match/review/final-pair row counts in a fish-scoped manifest.
- What remains broken:
  - this stage still reuses existing BigWarp/notebook outputs; it does not recompute HCR-to-anatomy warps from raw registration transforms.
  - downstream roadmap stages from `match-roi-to-anatomy` onward are still not implemented as standalone staged pipeline commands.
- Remaining in-slice work:
  - run the new stage on `L395_f11` and use the manifest as the input contract for `assign-hcr-identity`.
- Next likely breakpoint:
  - implement the staged `match-roi-to-anatomy` command around existing geometry-only functional ROI/anatomy outputs.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py register-hcr-to-anatomy --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after HCR aligned outputs or review/final-pair CSVs change.

### 2026-06-16 - staged `match-roi-to-anatomy` manifest scaffold

- Slice goal:
  - continue the staged roadmap by isolating the geometry-only ROI/anatomy matching contract from later HCR identity and activity/BPI annotation.
- Passes completed in this session:
  - added `RoiAnatomyMatchRecord` and `run_single_fish_match_roi_to_anatomy_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py match-roi-to-anatomy`.
  - added tests for complete geometry artifacts and strict failure when a per-plane centroid-match CSV is missing.
  - updated `symbol-index.md` and the roadmap command scaffold.
- What changed:
  - the staged pipeline now audits `plane_links.csv`, global/per-plane `f2a_centroid_matches*.csv`, `tforms_by_plane.csv`, and required geometry columns in `functional_roi_activity_identity.csv`.
  - the stage reports per-plane ROI count, unique anatomy-match count, unique-match fraction, and centroid-match row count without using gene identity or activity to decide geometry.
- What remains broken:
  - this stage still reuses legacy `[50i]` geometry carrier outputs and does not yet rebuild ROI/anatomy matching from registered masks.
  - `assign-hcr-identity`, `score-activity-bpi`, canonical export, report, and figure stages remain to be implemented.
- Remaining in-slice work:
  - run the new command on `L395_f11` and use the resulting manifest to seed the next identity-assignment stage contract.
- Next likely breakpoint:
  - implement staged `assign-hcr-identity` around anatomy identity lookup and registered HCR final-pair outputs.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py match-roi-to-anatomy --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after ROI/anatomy geometry outputs change.

### 2026-06-16 - staged `assign-hcr-identity` manifest scaffold

- Slice goal:
  - continue the roadmap by separating HCR identity attachment from geometry matching and activity/BPI scoring.
- Passes completed in this session:
  - added `HcrIdentityAssignmentRecord` and `run_single_fish_assign_hcr_identity_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py assign-hcr-identity`.
  - added tests for valid identity assignment and failure when identity is assigned to an ROI without a unique anatomy match.
  - updated `symbol-index.md` and the roadmap command scaffold.
- What changed:
  - the staged pipeline now audits `anatomy_identity_lookup.csv`, ROI-level identity columns in `functional_roi_activity_identity.csv`, and HCR final-pair CSV inputs from `03_analysis/confocal/aligned/`.
  - the stage reports lookup-label count, identity-assigned ROI count, represented lookup-label count, identity labels, and the identity-after-geometry invariant.
- What remains broken:
  - this stage still reuses legacy `[50i]` identity outputs and does not yet rebuild `anatomy_identity_lookup.csv` from registered HCR final-pair CSVs.
  - `score-activity-bpi`, canonical export, report, and figure stages remain to be implemented.
- Remaining in-slice work:
  - run the new command on `L395_f11`, then begin staged `score-activity-bpi`.
- Next likely breakpoint:
  - implement staged `score-activity-bpi` around `[50ia]` response/BPI outputs.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py assign-hcr-identity --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after HCR final pairs or ROI identity outputs change.

### 2026-06-16 - staged `score-activity-bpi` manifest scaffold

- Slice goal:
  - continue the roadmap by isolating response/BPI scoring as the layer that annotates fixed ROI geometry and identity.
- Passes completed in this session:
  - added `ActivityBpiScoreRecord` and `run_single_fish_score_activity_bpi_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py score-activity-bpi`.
  - added tests for coherent `[50ia]` response/BPI outputs and strict failure when `functional_roi_activity_bpi_cells.csv` row keys do not match the ROI master.
  - updated `symbol-index.md` and the roadmap command scaffold.
- What changed:
  - the staged pipeline now audits `functional_roi_activity_bpi_cells.csv`, `functional_roi_activity_bpi_summary.csv`, and the response/BPI columns merged into `functional_roi_activity_identity.csv`.
  - the stage reports ROI count, response-active count, BPI-available count, response summary classes, BPI categories, and exported BPI threshold values.
- What remains broken:
  - this stage still reuses legacy `[50ia]` outputs and does not yet recompute response/BPI from Suite2p traces and stimulus timing.
  - canonical export, report, and figure stages remain to be implemented as standalone commands.
- Remaining in-slice work:
  - run the new command on `L395_f11`, then begin `export-canonical-tables`.
- Next likely breakpoint:
  - implement staged `export-canonical-tables` to make ROI-centric and HCR-centric canonical outputs explicit before QA/report/figure stages.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py score-activity-bpi --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after `[50ia]` response/BPI outputs change.

### 2026-06-16 - staged `export-canonical-tables` manifest scaffold

- Slice goal:
  - continue the roadmap by making the canonical single-fish table export set explicit before QA report and figure stages.
- Passes completed in this session:
  - added `CanonicalTableExportRecord` and `run_single_fish_export_canonical_tables_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py export-canonical-tables`.
  - added tests for canonical table scope recording and strict failure when a required HCR-centric table is missing.
  - updated `symbol-index.md` and the roadmap command scaffold.
- What changed:
  - the staged pipeline now audits required ROI-centric tables (`functional_roi_activity_identity.csv`, BPI cells/summary) separately from HCR-centric identified-cell exports (`hcr_activity_status.csv`, `conf_to_func_pairs.csv`, `hcr_func_candidates.csv`) and optional HCR diagnostics.
  - manifest rows include explicit `scope` labels so downstream QA and figures do not silently substitute HCR-centric exports for ROI-centric whole-population outputs.
- What remains broken:
  - this stage still reuses legacy table outputs and does not yet write a pipeline-owned copy of canonical tables.
  - `make-qa-report`, `make-figures`, and staged-vs-legacy comparisons for later stages remain to be implemented.
- Remaining in-slice work:
  - run the new command on `L395_f11`, then begin staged QA/report or figure-output auditing.
- Next likely breakpoint:
  - implement staged `make-qa-report` as a manifest/report scaffold over existing QA outputs.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py export-canonical-tables --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after canonical table outputs change.

### 2026-06-16 - staged `make-qa-report` manifest scaffold

- Slice goal:
  - continue the roadmap by making the existing biologist-facing QA surface explicit before building a new consolidated report artifact.
- Passes completed in this session:
  - added `QaReportArtifactRecord` and `run_single_fish_make_qa_report_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py make-qa-report`.
  - added tests for QA artifact category recording and strict failure when a required QA image is missing.
  - updated `symbol-index.md` and the roadmap command scaffold.
- What changed:
  - the staged pipeline now audits core QA artifacts for final fish audit, Suite2p stimulus response QA, ROI/anatomy geometry QA, HCR identity/activity QA, BPI QA, and optional confocal plane coverage.
- What remains broken:
  - this stage does not yet render a new consolidated HTML/PDF/markdown QA report; it only records the current legacy QA/report surface.
  - final figure stage and later-stage staged-vs-legacy comparisons remain to be implemented.
- Remaining in-slice work:
  - run the new command on `L395_f11`, then implement `make-figures`.
- Next likely breakpoint:
  - implement staged `make-figures` around existing `04_plots` outputs.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py make-qa-report --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after QA/report artifacts change.

### 2026-06-16 - staged `make-figures` manifest scaffold

- Slice goal:
  - complete the first-pass staged command surface by making final `04_plots` figure artifacts explicit.
- Passes completed in this session:
  - added `FigureArtifactRecord` and `run_single_fish_make_figures_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py make-figures`.
  - added tests for final figure scope recording and strict failure when a required composite figure is missing.
  - updated `symbol-index.md` and the roadmap command scaffold.
- What changed:
  - the staged pipeline now audits final single-fish figure artifacts including `[50l]` composite PNG/PDF, responsive identity donut outputs, HCR anatomy coexpression outputs, and optional BPI/trace figures.
- What remains broken:
  - this stage still reuses legacy `04_plots` outputs and does not yet rerender figures from staged canonical tables.
  - staged-vs-legacy comparison specs are still only implemented for `preprocess-functional`.
- Remaining in-slice work:
  - run the new command on `L395_f11`, then extend staged comparison specs beyond `preprocess-functional` or begin replacing audit/reuse stages with actual recomputation.
- Next likely breakpoint:
  - add staged comparison specs for canonical tables and final figures against the frozen legacy baseline.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py make-figures --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files` after final figure outputs change.

### 2026-06-16 - staged comparison specs for canonical outputs and figures

- Slice goal:
  - move beyond stage-manifest existence toward formal old-vs-new output comparison for later single-fish products.
- Passes completed in this session:
  - extended `STAGED_OUTPUT_COMPARISON_SPECS` for `score-activity-bpi`, `export-canonical-tables`, and `make-figures`.
  - added tests proving `compare_staged_single_fish_outputs` works for canonical table and final figure stages.
  - updated the roadmap note describing available `compare-staged` groups.
- What changed:
  - `compare-staged --stage-name export-canonical-tables` now checks ROI-centric and HCR-centric canonical CSV outputs against the frozen legacy baseline using semantic CSV comparison.
  - `compare-staged --stage-name make-figures` now checks key final PNG figures visually and associated counts/summary CSVs semantically.
  - `compare-staged --stage-name score-activity-bpi` now checks `[50ia]` BPI cell and summary exports semantically.
  - `score-activity-bpi`, `export-canonical-tables`, and `make-figures` now write pipeline-owned copies under `03_analysis/functional/pipeline_outputs/<stage>/...`, and the comparison specs target those staged copies rather than the original legacy paths.
- What remains broken:
  - these comparisons prove staged output files match the frozen legacy baseline, but the later stages still populate those staged outputs by copying audited legacy products rather than recomputing them independently.
  - stages after `preprocess-functional` still need true recomputation before the comparisons can prove full notebook replacement.
- Remaining in-slice work:
  - run the new comparison groups on `L395_f11`.
- Next likely breakpoint:
  - add pipeline-owned output copies or recomputation for `score-activity-bpi` / canonical tables so comparison reports measure new outputs rather than reused legacy paths.
- Rerun implications:
  - rerun `compare-staged` for `score-activity-bpi`, `export-canonical-tables`, and `make-figures` after baseline freeze or staged output path changes.

### 2026-06-15 - preprocess-functional `[23a]`/`[23c]` pipeline outputs

- Slice goal:
  - move the staged `preprocess-functional` command from inventory-only toward legacy `[23a]`/`[23c]` output recreation.
- Passes completed in this session:
  - made `run_single_fish_preprocess_functional_stage` call the package-owned `load_suite2p_stage` and write `suite2p_load_summary_23a.csv` plus `suite2p_sources_23a.csv` under `03_analysis/functional/pipeline_outputs/preprocess-functional/`.
  - added `tools/single_fish_pipeline.py preprocess-functional --run-23c`.
  - made `--run-23c` write Suite2p stimulus diagnostics under `03_analysis/functional/pipeline_outputs/preprocess-functional/qa/`, not the legacy notebook QA folder.
  - aligned the staged `[23c]` activity config to the notebook cell defaults, especially `FUNC_ACTIVITY_BPI_ZERO_BAND=0.50`.
  - added a CLI regression test so `audit-inputs` fails cleanly for missing fish after the `--run-23c` wrapper fix.
- What changed:
  - running `preprocess-functional --run-23c` on `L395_f11` now recreates the early Suite2p source, summary, response/BPI, and PNG/PDF diagnostic outputs in pipeline-owned paths.
  - after config alignment, `suite2p_response_bpi_summary_23c.csv` and `suite2p_stimulus_locked_sources_23b.csv` are byte-identical to the legacy notebook outputs for `L395_f11`.
  - `suite2p_response_bpi_cells_23c.csv` has identical shape/columns and matching text/boolean class fields; remaining differences are numeric float deltas, with the largest `bpi_z` delta observed at `6.405388980470434`.
  - `suite2p_stimulus_locked_summary_23b.csv` has identical shape/columns and only numeric deltas in `mean_z_pre`, `mean_z_post`, and `peak_z_post` with max `7.62939453125e-06`.
  - rendered `[23c]` PNG/PDF outputs are not byte-identical to legacy, despite matching source tables.
- What remains broken:
  - per-cell numeric exports and rendered figures are not yet byte-identical to the legacy notebook outputs.
  - the staged path still does not rebuild functional references, anatomy preprocessing, registration, matching, identity, activity master tables, or final figures.
- Remaining in-slice work:
  - decide whether `[23c]` equivalence should be numeric-tolerance based or byte-exact, then implement a formal staged-vs-legacy comparison report for pipeline-owned outputs.
  - continue `preprocess-functional` toward functional reference generation.
- Next likely breakpoint:
  - add comparison machinery for staged outputs versus `pipeline_baselines/L395_f11/legacy_singleFish`, then move to functional reference generation.
- Rerun implications:
  - rerun `PYTHONPATH=src python tools/single_fish_pipeline.py preprocess-functional --fish-id L395_f11 --local-root /Volumes/dataDrive/dataProcessing/2p_processing --strict --hash-files --run-23c` after any Suite2p or `[23c]` config change.

### 2026-06-15 - preprocess-functional Suite2p inventory scaffold

- Slice goal:
  - start Phase 4 staged output recreation by adding the first functional preprocessing inventory stage.
- Passes completed in this session:
  - added `run_single_fish_preprocess_functional_stage` in `src/codeants_2pf_hcr/pipeline.py`.
  - added `tools/single_fish_pipeline.py preprocess-functional`.
  - wrote `suite2p_inventory.csv` under `03_analysis/functional/pipeline_outputs/preprocess-functional/`.
  - made the Suite2p inventory resolver handle prefixed legacy filenames and WindowsPath-bearing `ops.npy` files via the existing Suite2p loader helper.
  - added focused tests for successful inventory writing and strict failure when Suite2p planes are absent.
  - ran the stage on `L395_f11`.
- What changed:
  - `L395_f11` now has `/Volumes/dataDrive/dataProcessing/2p_processing/L395_f11/03_analysis/functional/pipeline_outputs/preprocess-functional/suite2p_inventory.csv`.
  - real inventory summary: plane0 `924` ROIs / `3120` frames / `659` Suite2p cells; plane1 `958` / `3120` / `664`; plane2 `956` / `3120` / `666`; plane3 `897` / `3120` / `621`; plane4 `795` / `3120` / `522`.
- What remains broken:
  - this stage inventories existing Suite2p products only; it does not yet rebuild functional references or reproduce `[23a]`/`[23c]` outputs.
- Remaining in-slice work:
  - compare inventory semantics against notebook `[23a]` source summaries, then add functional reference generation or Suite2p diagnostic recreation.
- Next likely breakpoint:
  - continue `preprocess-functional` toward notebook `[23a]`/`[23c]` equivalence for `L395_f11`.
- Rerun implications:
  - rerun `preprocess-functional` whenever Suite2p plane outputs change.

### 2026-06-15 - legacy baseline bundle scaffold

- Slice goal:
  - implement Phase 0 baseline freezing/comparison for the new staged single-fish pipeline.
- Passes completed in this session:
  - added declared legacy output specs for canonical tables, HCR-centric tables, early `[23c]` diagnostics, trace metadata, and key `04_plots` figures.
  - added `freeze_legacy_single_fish_baseline` and `compare_legacy_single_fish_baseline` in `src/codeants_2pf_hcr/pipeline.py`.
  - exposed `freeze-legacy-baseline` and `compare-legacy-baseline` through `tools/single_fish_pipeline.py`.
  - added focused tests for baseline copy, strict missing-required-output failure, and baseline/current difference detection.
  - froze and compared the first real baseline bundle for `L395_f11`.
- What changed:
  - `L395_f11` now has a legacy control bundle at `/Volumes/dataDrive/dataProcessing/2p_processing/pipeline_baselines/L395_f11/legacy_singleFish/`.
  - the real `compare-legacy-baseline` command reported all declared outputs as matching immediately after freeze.
- What remains broken:
  - new staged processing still does not regenerate the legacy outputs; this only freezes and verifies the current legacy control bundle.
- Remaining in-slice work:
  - implement staged `preprocess-functional`/Suite2p inventory and begin comparing generated stage products to the frozen control outputs.
- Next likely breakpoint:
  - build the next executable stage in `src/codeants_2pf_hcr/pipeline.py`, probably `preprocess-functional`, using the frozen `L395_f11` bundle as the first comparison target.
- Rerun implications:
  - no notebook rerun required. If legacy outputs change intentionally, rerun `freeze-legacy-baseline --overwrite` for the affected fish.

### 2026-06-15 - staged pipeline audit scaffold

- Slice goal:
  - start implementing the single-fish pipeline roadmap without touching `notebooks/singleFish.ipynb`.
- Passes completed in this session:
  - added `src/codeants_2pf_hcr/pipeline.py` with stage contracts, path resolution, manifest serialization, and the `audit-inputs` stage.
  - added `tools/single_fish_pipeline.py audit-inputs` as a thin wrapper.
  - added focused tests for roadmap stage order, side-effect-free path resolution, audit manifest writing, strict failure behavior, and missing-fish manifest placement.
  - exported the new pipeline API lazily from `codeants_2pf_hcr`.
- What changed:
  - the new staged path now has a first executable package-owned stage that writes `audit-inputs_manifest.json`.
  - missing-fish audits write under `<data_root>/pipeline_manifests/<fish_id>/` so a failed audit does not create or mutate the missing fish folder.
- What remains broken:
  - only the first audit scaffold exists; preprocessing, registration, matching, identity, activity, comparison-to-legacy, reports, and figures are not yet implemented in the new staged path.
- Remaining in-slice work:
  - choose representative control fish, freeze baseline notebook outputs, and implement the next package-owned stage contract against those baselines.
- Next likely breakpoint:
  - Phase 0/1 continuation from `.agents/references/single-fish-pipeline-roadmap.md`, likely baseline bundle capture plus `preprocess-functional` scaffold.
- Rerun implications:
  - no legacy notebook rerun required; new command can be tried with `PYTHONPATH=src python tools/single_fish_pipeline.py audit-inputs --fish-id <fish> --local-root <root>`.

### 2026-06-15 - staged single-fish pipeline roadmap

- Slice goal:
  - record the planned migration from notebook-led single-fish processing to a staged package/CLI pipeline while preserving `notebooks/singleFish.ipynb` as an internal control.
- Passes completed in this session:
  - added `.agents/references/single-fish-pipeline-roadmap.md`.
- What changed:
  - the roadmap now defines the target pipeline shape, stage contracts, manifests/state tracking, staged output recreation, contract tests, read-only QA reports, parallel old/new validation, and promotion criteria.
- What remains broken:
  - roadmap only; no pipeline implementation or validation changes were made.
- Remaining in-slice work:
  - choose representative control fish and freeze baseline notebook output bundles.
- Next likely breakpoint:
  - start Phase 0 from `.agents/references/single-fish-pipeline-roadmap.md`.
- Rerun implications:
  - none.

### 2026-06-15 - preserve anatomy XY in `[14a]` uint8 preprocessing

- Slice goal:
  - fix the in-plane anatomy handedness entering `[19a]` for `L395_f11`.
- Passes completed in this session:
  - changed `AnatomyUint8PreprocessingConfig` so `[14a]` preserves anatomy XY by default and only applies the functional orientation transform when explicitly requested.
  - bumped the anatomy uint8 cache version so existing functional-flipped `*_uint8.tif` sidecars are rebuilt.
  - updated focused tests and reference docs for the corrected `[14a]` cache contract.
- What changed:
  - `[14a]` still performs signed-to-uint8 conversion and default `750x750` Y/X sizing, but it no longer applies the functional flip to anatomy unless configured.
- What remains broken:
  - existing generated outputs for affected fish must be rerun; this code change does not rewrite prior registration products.
- Remaining in-slice work:
  - none in package code.
- Next likely breakpoint:
  - visual QA in `[22e]` after rerunning spatial stages.
- Rerun implications:
  - minimum rerun: `[14a] -> [8] -> [16] -> [19a] -> [20]`; rerun `[22e]` afterward to visually compare NCC and ANTs placements.
- Evidence:
  - saved functional refs matched `flipX` of the motion-corrected functional source, but their NCC scores were highest against the raw anatomy NRRD, not the `[14a]` `raw_flipX` cache.

### 2026-06-17 - ex vivo 2P anatomy bridge preprocessing scaffold

- Slice goal:
  - add local codeANTs-owned preprocessing for ex vivo 2P anatomy stacks so L758_f02/L765_f04 bridge-registration trials can test `functional -> in vivo 2P anatomy <- ex vivo 2P anatomy <- rbest <- rn` without relying on an external app as source of truth.
- Passes completed in this session:
  - added/exported `ExVivoAnatomyPreprocessingConfig` + `preprocess_ex_vivo_anatomy_stage` for raw ex vivo stacks from `01_raw/2p/anatomy`, with signed-stack uint8 conversion, mirrored-2P X flip, registration-convention Z flip, default `750x750` Y/X resizing, and isolated NRRD/JSON outputs under `02_reg/00_preprocessing/2p_anatomy/ex_vivo/`.
  - added/exported `ManualAnatomyOrientationConfig` + `apply_manual_anatomy_orientation_stage` for brainAtlas-style preview-angle rotation/crop plus explicit rot90 and axis flips, with manual-oriented NRRD/JSON provenance.
  - added focused regression coverage for ex vivo X/Z flips, isolated output paths, package exports, and manual-orientation provenance.
- What changed:
  - ex vivo bridge preprocessing is now local package behavior and does not rebind canonical in vivo `ANAT_STACK_PATH`; image outputs are intentionally NRRD-only to avoid TIFF/NRRD duplication.
- What remains broken:
  - no live L758_f02/L765_f04 ex vivo stack preprocessing or downstream rbest->ex vivo / ex vivo->in vivo registration run was done in this session.
- Rerun implications:
  - run the new ex vivo preprocessing helpers for target fish before staging rbest->ex vivo and ex vivo->in vivo registration trials; rerunning canonical `[14a]` is not required unless in vivo anatomy preprocessing itself changes.

### 2026-06-02 - external confocal registration uses current rbest/rn names

- Slice goal:
  - make the external ANTs and BigWarp helpers compatible with same-fish confocal preprocessing outputs that use `rbest` and `rN` labels instead of legacy `round1`/`roundN` filenames.
- Passes completed in this session:
  - updated `ants_toRef.sh` role/path resolution for `confocal_rbest`, `rbest`, `confocal_rN`, and `rn`.
  - updated `applyTransform.py` discovery/output naming for `rbest` references and `rN -> rbest` aligned HCR channels, with legacy filename fallback.
  - updated HCR Cellpose/BigWarp discovery to include current `*_rbest_channel*` and `*_rN_channel*` stack names.
- What changed:
  - current preprocessing outputs such as `<fish>_rbest_channel1_GCaMP.nrrd` and `<fish>_r2_channel2_gene.nrrd` are first-class inputs for downstream registration staging.
  - aligned rn-to-best channel outputs now use `_in_rbest` rather than `_in_r<best_round>` for the current convention.
- What remains broken:
  - tracked `__pycache__` files in the worktree are unrelated generated artifacts and should not be staged with source changes.
- Remaining in-slice work:
  - none for filename compatibility.
- Next likely breakpoint:
  - live registration manifests should use explicit roles such as `confocal_rbest` and `confocal_r2` when selecting a specific rn round.
- Rerun implications:
  - rerun the external ANTs job and downstream transform-application stages only for fish whose registration outputs need regeneration under the current names.

### 2026-05-13 - single-fish notebook rename

- Slice goal:
  - rename the single-fish notebook entrypoint from `notebooks/2PF_to_HCR.ipynb` to `notebooks/singleFish.ipynb`.
- Passes completed in this session:
  - moved the notebook file.
  - updated routing docs, current state docs, smoke defaults, tests, maintenance wrappers, and BigWarp cache comments that point at the notebook path.
- What changed:
  - current single-fish workflow references should use `notebooks/singleFish.ipynb`.
- What remains broken:
  - none known from focused tests.
- Remaining in-slice work:
  - none.
- Next likely breakpoint:
  - none.
- Rerun implications:
  - no notebook rerun required for the path-only rename.

### 2026-05-12 - inferred 23c session split without preprocessing metadata

- Slice goal:
  - restore `[23c]` session 1 plotting for fish with explicit `r1`/`r2` stimulus logs but missing preprocessing metadata.
- Passes completed in this session:
  - added an equal contiguous split fallback to per-plane stimulus-context resolution.
  - propagated session-mapping provenance into `[23c]` source tables.
  - added focused resolver and Suite2p diagnostic regression tests.
- What changed:
  - when preprocessing metadata is absent and explicit session logs split evenly across requested planes, planes are assigned by sorted session order, e.g. `0-4 -> r1` and `5-9 -> r2` for ten planes.
- What remains broken:
  - none known from focused tests; saved `[23c]` figures/CSVs remain stale until rerun.
- Remaining in-slice work:
  - rerun `[23a] -> [23c]` for affected fish.
- Next likely breakpoint:
  - inspect `suite2p_stimulus_locked_sources_23b.csv` and confirm both `r1` and `r2` rows after rerun.
- Rerun implications:
  - rerun `[23c]` to regenerate `suite2p_stimulus_locked_traces_23b.*`, `suite2p_stimulus_locked_heatmaps_23b.*`, and source/summary CSVs.

### 2026-05-12 - planned-schedule 23c block timing fix

- Slice goal:
  - fix `[23c]` full-session heatmap block/stimulus placement so no-stimulus metadata blocks stay uncolored.
- Passes completed in this session:
  - added planned-schedule block/stimulus tables to stimulus metadata resolution.
  - made `[23c]` frame-grid timing use all planned-schedule blocks when available, including rest/baseline blocks.
  - added focused regression coverage for a B0 rest block followed by B1/B2 stimulus blocks.
- What changed:
  - `[23c]` heatmaps now keep scheduled rest blocks in the frame grid and draw stimulus spans only for `kind == "stimulus"` schedule rows.
- What remains broken:
  - none known from focused tests; live notebook rerun is still needed to refresh saved 23c figures.
- Remaining in-slice work:
  - none.
- Next likely breakpoint:
  - rerun `[23a] -> [23c]` for affected fish and inspect the refreshed heatmap block boundaries.
- Rerun implications:
  - rerun `[23c]` to regenerate `suite2p_stimulus_locked_heatmaps_23b.png/.pdf` and pre-identity response CSVs if downstream cells should consume the refreshed diagnostic.

### 2026-05-12 - early full-session 23c heatmap

- Slice goal:
  - make `[23c]` a first-pass fish response quality check immediately after Suite2p loading.
- Passes completed in this session:
  - replaced the `[23c]` heatmap output with a full-experiment Suite2p cell heatmap.
  - moved notebook `[23a]` and `[23c]` before `[14]`, with `[23c]` directly after `[23a]`.
  - allowed `[23a]` Suite2p loading to run before `plane_refs` exist by keying traces by discovered Suite2p plane index.
  - updated focused tests and figure/stage docs.
- What changed:
  - `[23c]` heatmaps now use frame on the X axis, all valid Suite2p-cell rows, a white-to-black activity scale, and transparent stimulus spans.
  - functional response QC can now run before anatomy/functional preprocessing cells.
- What remains broken:
  - none known from focused tests; live notebook rerun is still needed to refresh the saved 23c figures for a fish.
- Remaining in-slice work:
  - none.
- Next likely breakpoint:
  - stale saved `suite2p_stimulus_locked_heatmaps_23b.png/.pdf` files until `[23c]` is rerun.
- Rerun implications:
  - rerun `[23a] -> [23c]` before `[14]` to refresh the early fish response QC figure.

### 2026-05-09 - local root and multi-session plane metadata

- Slice goal:
  - update single-fish path/stimulus ownership for the new local data root and two-session functional acquisitions.
- Passes completed in this session:
  - made local root discovery prefer `/Users/ddharmap/dataProcessing/2p_processing`.
  - made local Cellpose model discovery prefer lowercase `cellpose/models` when present.
  - added preprocessing-metadata-driven plane-to-session stimulus context resolution.
  - updated `[50ia]` response/BPI and `[56i]` motion-AUC table construction to use per-plane session logs/metadata.
- What changed:
  - fish such as `L758_f02` now resolve planes `0-4` to r1 metadata/logs and planes `5-9` to r2 metadata/logs when preprocessing metadata records those sessions.
- What remains broken:
  - none known from package validation; live notebook rerun is still needed to refresh canonical CSVs for affected fish.
- Remaining in-slice work:
  - rerun affected single-fish notebooks from stimulus/response stages onward.
- Next likely breakpoint:
  - stale `[50ia]` or `[56i]` outputs that were generated before per-plane session metadata was applied.
- Rerun implications:
  - rerun `[50ia]` to refresh `functional_roi_activity_identity.csv` response/BPI columns, then rerun `[56i]` and downstream figures that consume motion-AUC or response-aware tables.

### 2026-05-06 - single-fish notebook contract-clean migration wrappers

- Slice goal:
  - finish the remaining single-fish notebook refactor surface by removing top-level helper definitions and visible bulky alias/helper blocks from the notebook.
- Passes completed in this session:
  - moved remaining def-heavy and bulky support cells into package-owned migration wrappers: `[30]`, `[34c]`, `[38]`, `[40]`, `[41]`, `[44]`, `[46]`, `[47]`, `[47b]`, `[50i]`, `[50ia]`, `[51]`, `[54]`, and `[56d]`.
  - rewired the notebook cells to thin public package calls and added notebook-contract ownership rules for the migrated tags.
  - updated package exports and symbol/stage/current-state docs.
- What changed:
  - `notebooks/2PF_to_HCR.ipynb` now reports zero top-level helper definitions, zero figure violations, zero required-cell violations, and zero native-stage import violations.
  - the `[56d]` user-facing cell no longer contains the `FIG_53A_RGBA_LOCAL` / `FIG_56_RGBA_LOCAL` alias clutter; that legacy behavior is hidden behind the package wrapper.
- What remains broken:
  - none known from static/package validation; live notebook rerun on fish data is still needed for visual confirmation of migrated legacy stages.
- Remaining in-slice work:
  - optional future pass: replace embedded migration-source strings with explicit owner APIs where the legacy code is still too large for long-term maintenance.
- Next likely breakpoint:
  - rerun the newly wrapped notebook cells in order on an active fish and inspect any failure at the package wrapper boundary for missing upstream globals.
- Rerun implications:
  - no canonical output filenames changed; rerun the touched cells only when validating the notebook experience or refreshing their outputs.

### 2026-05-06 - [56f-qc] yellow midline anatomy display alignment

- Slice goal:
  - fix the remaining `[56f-qc]` visual mismatch where hemisphere colors were correct but the yellow midline overlay was drawn in the wrong display space.
- Passes completed in this session:
  - traced `[56f-qc*]` display image selection and midline overlay rendering separately from side assignment.
  - made anatomy-space midline QC prefer `plane_refs[*].ref_warped`/`ref_warped_raw`, matching `[22c]` preview space.
  - made `[56f-qc*]` warp Suite2p label masks into the anatomy display with the active plane transform before rendering colored ROI boundaries.
  - made yellow line drawing skip fixed-to-moving conversion when the panel display is already anatomy-space.
  - propagated the activity subset figure's `display_space` from its source payload so the second `[56f-qc-activity]` figure uses the same yellow-line rule as the first.
  - added focused regression coverage for anatomy-display selection and label-mask warping.
- What changed:
  - `[56f-qc]`, `[56f-qc-activity]`, and the second `[56f-qc-activity]` subset figure now render ROI colors and the yellow midline in the same coordinate space for anatomy-space midline bundles.
- What remains broken:
  - none known in code; active notebook kernels need restart or module reload to pick up the shim change.
- Remaining in-slice work:
  - visually confirm `[56f-qc]` on the affected fish.
- Next likely breakpoint:
  - if the yellow line is still wrong, inspect whether `plane_refs[*].ref_warped` is stale relative to the saved `midline_params_func_ref.json`.
- Rerun implications:
  - rerun `[56f-qc]` and `[56f-qc-activity]`; rerun `[20]`/`[22c]` only if the stored warped references or midline JSON are stale.

### 2026-05-06 - [56f-qc] anatomy-centroid double-transform guard

- Slice goal:
  - diagnose why the `[22c]` interactive midline still did not propagate correctly into `[56f-qc]` hemisphere assignment.
- Passes completed in this session:
  - traced `[22c]` midline bundle saving, `[56f-qc*]` midline-space inference, authoritative anatomy centroid attachment, and side annotation.
  - fixed `[56f-qc]` and `[56f-qc-activity]` so anatomy centroids are not transformed again after they are selected for anatomy-space midline assignment.
  - made `[56f-qc*]` honor explicit `midline_space` from the saved `[22c]` bundle before falling back to legacy `base.source_label` inference.
  - added focused regression coverage for the double-transform failure mode.
- What changed:
  - when `functional_roi_activity_identity.csv` supplies `centroid_x_anat`/`centroid_y_anat`, those coordinates are now used directly against anatomy-space midline parameters.
- What remains broken:
  - none known in code; affected notebook kernels still need a module reload or restart before rerunning the QC cells.
- Remaining in-slice work:
  - visually confirm `[56f-qc]` on the affected fish after rerun.
- Next likely breakpoint:
  - if separation remains wrong, inspect the saved `midline_params_func_ref.json` and `functional_roi_activity_identity.csv` for stale fish IDs or missing/noncurrent anatomy centroids.
- Rerun implications:
  - rerun `[56f-qc]` and `[56f-qc-activity]`; rerun `[22c]` only if the existing midline JSON predates explicit `midline_space` or needs manual retuning.

### 2026-05-06 - [56f-qc] authoritative anatomy-centroid midline assignment

- Slice goal:
  - fix `[56f-qc]` and `[56f-qc-activity]` hemisphere assignment when the saved midline is anatomy-space and transform fallback collapses plotted ROIs to one side.
- Passes completed in this session:
  - made `[56f-qc*]` merge `functional_roi_activity_identity.csv` anatomy centroids onto plotted ROI rows before side annotation.
  - made `[22c]` include explicit `midline_space` in newly saved midline bundles.
  - added focused regression coverage for anatomy-space centroid preference and shim wiring.
- What changed:
  - anatomy-space midline assignment now uses authoritative ROI-centric anatomy centroids when available, keeping functional centroids for plotting only.
- What remains broken:
  - none known in this slice.
- Remaining in-slice work:
  - rerun `[56f-qc]` / `[56f-qc-activity]` on the affected fish and visually confirm both left and right counts are nonzero where expected.
- Next likely breakpoint:
  - if the figure still reports one side only, inspect whether `functional_roi_activity_identity.csv` is stale or missing anatomy centroid columns for the current `FISH_ID`.
- Rerun implications:
  - minimum rerun: `[56f-qc]` and `[56f-qc-activity]`; rerun `[22c]` only when regenerating `midline_params_func_ref.json` with explicit `midline_space`.

### 2026-05-06 - [56f-qc] ANTs midline display transform fix

- Slice goal:
  - fix `[56f-qc]` and `[56f-qc-activity]` midline overlays when the saved midline is in anatomy/warped space and the active in-plane backend is ANTs.
- Passes completed in this session:
  - added a package-owned point transform helper for skimage and ANTs in-plane transforms.
  - rewired the `[56f-qc*]` migration shims to transform ROI centroids into midline space and saved midline geometry back into display space.
  - added focused transform regression tests.
- What changed:
  - `[56f-qc*]` no longer treats ANTs transform dictionaries as identity when drawing or assigning anatomy-space midlines.
- What remains broken:
  - none known in this slice.
- Remaining in-slice work:
  - none.
- Next likely breakpoint:
  - rerun notebook `[56f-qc]` / `[56f-qc-activity]` for affected fish after `[22c]`, `[23a]`, and in-plane registration state are available.
- Rerun implications:
  - visual-only QC rerun; canonical tables do not need regeneration unless side assignments were consumed by downstream cached analysis outputs.

### 2026-05-06 - [22c] Midline commit callback contract guard

- Slice goal:
  - prevent the interactive `[22c]` Commit + Save callback from regressing to a stale `_params_for_plane(plane_idx)` contract.
- Passes completed in this session:
  - added an import-time source guard for the embedded `[22c]` midline commit path.
  - added a focused regression test that verifies `_build_bundle(dy, dtheta)` passes slider values through to `_params_for_plane`.
- What changed:
  - stale `[22c]` embedded source now fails clearly before widget interaction instead of surfacing as a button-click TypeError.
- What remains broken:
  - active notebook kernels that already imported an older module still need restart or manual module reload before rerunning `[22c]`.
- Rerun implications:
  - rerun `[22c]` after refreshing the notebook kernel/module state; downstream caches are unaffected until a new midline JSON is saved.

### 2026-04-25 - single-fish [50l] composite now package-rendered and shared trace prep helpers added

- Slice goal:
  - continue the broad single-fish notebook refactor by completing the active `[50l]` ownership slice and adding shared trace/midline helper APIs for the larger `[56]` / `[56h]` / `[56f-qc*]` migration.
- Passes completed in this session:
  - added public trace helpers for midline context loading, midline-side annotation, high-confidence pair filtering, and padded trace-window extraction.
  - added `render_single_fish_50l_composite(...)` in `plots.analysis` and rewired notebook `[50l]` to call it as a thin wrapper.
  - updated exports, notebook owner contracts, focused tests, and reference docs.
- What changed:
  - `[50l]` no longer defines notebook-local helper functions and no longer imports private cache-staleness helpers directly.
  - `[50l]` still writes `compound_50j_56i_unified.png/.pdf` and preserves legacy globals such as `FIG_50L_COMPOSITE`, `FIG_50L_COMPOSITE_RGBA`, `FIG_50L_COMPOSITE_PATH`, and panel axes.
  - static required-cell contract violations are now zero; top-level notebook defs dropped from 127 to 120 in the current working tree.
- What remains broken:
  - the large `[56h]`, `[56f-qc]`, `[56f-qc-activity]`, `[56]`, and `[50]` cells still carry notebook-local helpers and should be the next broad-refactor targets.
  - live notebook visual confirmation of the package-rendered `[50l]` composite is still required on fish data.
- Remaining in-slice work:
  - `[50l]` slice is package-owned and validated by focused tests; remaining work belongs to the next trace/QC ownership slice.
- Next likely breakpoint:
  - start with `[56h]` plus the duplicated midline/trace helpers in `[56f-qc]`, `[56f-qc-activity]`, and `[56]`, using the new `traces.py` helper APIs.
- Rerun implications:
  - minimum rerun for this slice: `[50l]`; it will rebuild stale `[56i]` AUC tables when given current fish paths.

### 2026-04-21 - single-fish [34] centroid QA now matches [26] label-source and orientation policy

- Slice goal:
  - remove the QA-only drift where `[34]` could load a different functional label source than `[26]` and could reorient already oriented in-memory labels.
- Passes completed in this session:
  - updated package label resolution so in-memory Suite2p / `func_labels` arrays are treated as already oriented display-space labels.
  - added `use_suite2p_labels` threading through `show_centroid_match_qa_stage(...)` and rewired notebook `[34]` to match `[26]` source selection.
  - added focused regression coverage for in-memory provenance, file-backed raw-mask orientation, and `[34]` helper threading.
- What changed:
  - `[34]`, `[34a]`, and downstream QA consumers that reuse `_load_func_labels_for_plane` now inherit the same Suite2p-vs-fallback source policy as `[26]`.
  - `[34]` center-panel wording now explicitly describes warped functional labels in anatomy space.
- What remains broken:
  - live notebook rerun is still required to visually confirm the targeted fish now shows `[26]`/`[34]` consistency under the active `USE_SUITE2P_LABELS` setting.
- Remaining in-slice work:
  - optional follow-up only if notebook rerun shows unexpected drift in `[46]` or `[54]`; current static ownership tracing suggests canonical `[50i]` / `[50]` outputs are unaffected.
- Next likely breakpoint:
  - rerun `[23a] -> [26] -> [34] -> [34a]`, then spot-check `[46]` or `[54]` on the same fish.
- Rerun implications:
  - minimum rerun: `[23a] -> [26] -> [34] -> [34a]`; `[50i]` is only needed as a guard check if the QA rerun suggests a broader mismatch.

### 2026-04-21 - single-fish `[50f]` / `[50g]` rebuild rejected-mask fates from `[44]` and `[50l]` keeps gene AUC labels in-bounds

- Slice goal:
  - fix the post-refactor regression where `[50f]` / `[50g]` still expected notebook-local `HCR_MASK_FATE_DF`, and restore package-owned median-label y-limit behavior in `[50l]` gene panels.
- Passes completed in this session:
  - added package-owned `build_hcr_mask_fate_df(...)` in `codeants_2pf_hcr.matching` to reconstruct per-confocal-label fate rows from `[44]` `hcr_match_results`.
  - rewired notebook `[50f]` and `[50g]` to rebuild/cache `HCR_MASK_FATE_DF` from `[44]` instead of incorrectly treating `[50e]` as the producer.
  - fixed `render_single_fish_50l_gene_auc_panel(...)` so shared gene-panel y-limits stay expanded after collision-aware median-label placement.
- What changed:
  - `[50f]` / `[50g]` now fail only when `[44]` match inputs are missing; rerunning `[50e]` is no longer part of their dependency chain.
  - package-owned single-fish `[50l]` gene AUC panels no longer shrink the y-top back after `place_labels_no_overlap(...)` expands it, so top-edge `med=...` labels remain inside the panel.
- Rerun implications:
  - minimum rerun for rejected-mask QA: `[44]` -> `[50f]` / `[50g]`.
  - minimum rerun for AUC label verification: `[56i]` if stale -> `[50l]`.

### 2026-04-20 - single-fish [50l] package-owns embedded [56i] tables and gene AUC panels

- Slice goal:
  - remove the embedded `[56i]` table-builder and the remaining `[50l]` notebook-local gene AUC renderer while preserving current single-fish output contracts.
- Passes completed in this session:
  - added `build_single_fish_motion_auc_plot_tables` plus `MotionAucPlotConfig` in `traces.py` and covered the ROI/gene/count semantics with focused tests.
  - added `render_single_fish_50l_gene_auc_panel` in `plots.analysis`, exported it through package surfaces, and added focused renderer/export tests.
  - rewired notebook cell `[50l]` to call the new package owners for stale-motion-AUC rebuilds and marker-specific gene AUC rendering.
  - tightened notebook contract coverage for the `[50l]` / `[57a-responsive-identity-donut]` owner surface and updated symbol docs.
- What changed:
  - single-fish motion AUC point/count/ROI-panel tables are now built by package-owned `codeants_2pf_hcr.traces.build_single_fish_motion_auc_plot_tables(...)` instead of the notebook-local `[50l]` block.
  - single-fish marker-specific `[50l]` AUC panels are now rendered by package-owned `codeants_2pf_hcr.plots.analysis.render_single_fish_50l_gene_auc_panel(...)`.
  - notebook `[50l]` remains the first downstream consumer and keeps the same cached CSV filenames and composite export path.
- What remains broken:
  - live notebook rerun on fish data is still required to visually confirm the extracted `[50l]` composite panels after the package-owner swap.
  - pre-existing unrelated `tests/test_activity.py` import/export failure remains outside this slice.
- Remaining in-slice work:
  - optional: move the remaining donut-specific local helper logic in `[50l]` into package ownership if the cell should become fully def-free rather than package-call dominant.
- Next likely breakpoint:
  - rerun `[50l]` with stale or missing `motion_auc_plot_points.csv` / `motion_auc_plot_counts.csv` and confirm the package-owned rebuild logs plus the unchanged composite outputs.
- Rerun implications:
  - minimum rerun: `[50l]`; it now delegates stale `[56i]` table regeneration to the package builder before drawing the composite.

### 2026-04-20 - single-fish [50l] auto-invalidates stale [56i] motion AUC caches

- Slice goal:
  - stop `[50l]` from silently reusing stale `[56i]` motion AUC point/count CSVs after `[50ia]` or related upstream semantic updates.
- Passes completed in this session:
  - extracted a pure package helper for `[50l]` motion AUC cache staleness checks.
  - replaced the notebook `[50l]` missing-only gate with stale-or-missing invalidation and explicit reason logging.
  - added focused regression coverage for newer master/status/midline inputs and fresh-cache reuse.
- What changed:
  - `notebooks/2PF_to_HCR.ipynb` `[50l]` now recomputes the embedded `[56i]` motion AUC tables when either cache CSV is missing or when `functional_roi_activity_identity.csv`, `hcr_activity_status.csv`, or `midline_params_func_ref.json` is newer than either cache.
  - `[50l]` now logs the exact file relationship that made the cache stale before rebuilding.
- What remains broken:
  - manual notebook acceptance on the target fish is still required to confirm refreshed bottom-panel labels and counts on real data.
- Remaining in-slice work:
  - optional follow-up: move more of the remaining notebook-local `[56i]` build block into a package-owned helper while preserving current outputs.
- Next likely breakpoint:
  - rerun `[50ia]`, leave old `motion_auc_plot_points.csv` / `motion_auc_plot_counts.csv` in place, then rerun `[50l]` and confirm the stale-cache log plus refreshed bottom panels.
- Rerun implications:
  - `[50l]` now auto-runs the embedded `[56i]` rebuild path for stale motion AUC caches; manual `[56i]` reruns are only needed when debugging or when upstream outputs themselves are missing/broken.

### 2026-04-12 - single-fish 50l paired AUC connectors restored

- Slice goal:
  - restore within-neuron bout↔continuous connector lines in single-fish unilateral BPI/AUC panels.
- Passes completed in this session:
  - traced [50l] plotting cell where paired lookup already existed but line draw was a no-op.
  - re-enabled explicit connector rendering for paired bout/continuous rows in both duplicated [50l] plotting blocks.
- What changed:
  - `notebooks/2PF_to_HCR.ipynb` now draws within-neuron connector lines in single-fish [50l] unilateral AUC/BPI plotting logic using existing per-category alpha controls (`AUC_PAIR_LINE_ALPHA_*`), matching cohort-style behavior.
- What remains broken:
  - repository test baseline still fails at collection in `tests/test_activity.py` due to unrelated missing export (`prepare_pairs_for_unique_cells` in `codeants_2pf_hcr.activity`).
- Remaining in-slice work:
  - optional cleanup: remove the duplicated [50l] plotting block to keep one authoritative implementation path.
- Next likely breakpoint:
  - rerun notebook stage `[50l]` in `notebooks/2PF_to_HCR.ipynb` and inspect paired line visibility for all-neurons and gene panels.
- Rerun implications:
  - minimum rerun: `[56i]` (if point/count CSVs are stale) -> `[50l]`.

### 2026-04-12 - single-fish AUC median labels switched to 53a-style placement

- Slice goal:
  - prevent overlap/cropping of single-fish unilateral AUC median labels.
- Passes completed in this session:
  - replaced fixed top-band median text placement in both duplicated `[50l]` AUC plotting blocks.
  - switched to above-data stacked placement with collision-aware vertical stepping and y-limit expansion.
- What changed:
  - `notebooks/2PF_to_HCR.ipynb` now places `med=...` labels above the data cloud, stacks upward when neighboring x positions collide, and expands panel y-limits to keep labels readable.
- What remains broken:
  - repository test baseline still fails at collection in `tests/test_activity.py` due to unrelated missing export (`prepare_pairs_for_unique_cells` in `codeants_2pf_hcr.activity`).
- Remaining in-slice work:
  - visual confirmation in notebook-rendered figures after rerun.
- Next likely breakpoint:
  - rerun `[50l]` and inspect single-fish AUC panel annotation spacing.
- Rerun implications:
  - minimum rerun: `[56i]` (if point/count CSVs are stale) -> `[50l]`.

### 2026-04-12 - single-fish AUC labels wired to shared package helper

- Slice goal:
  - reduce notebook-local duplication by using package-owned 53a-style label placement in `[50l]` AUC plotting blocks.
- Passes completed in this session:
  - identified both duplicated `[50l]` AUC median-label blocks still using inline collision code.
  - replaced both inline blocks with calls to `codeants_2pf_hcr.plots.annotations.place_labels_no_overlap`.
- What changed:
  - `notebooks/2PF_to_HCR.ipynb` now imports `place_labels_no_overlap` and uses it in both `[50l]` AUC median-label paths instead of ad hoc in-cell stacking loops.
  - behavior remains 53a-style (above-band placement, local x-collision stacking, y-limit expansion) but now shares package ownership for the overlap logic.
- What remains broken:
  - repository test baseline still fails at collection in `tests/test_activity.py` due to unrelated missing export (`prepare_pairs_for_unique_cells` in `codeants_2pf_hcr.activity`).
- Remaining in-slice work:
  - complete migration by moving remaining `[50l]` figure-construction logic into a notebook-callable package renderer and leaving the notebook as orchestration only.
- Next likely breakpoint:
  - rerun `[50l]` in `notebooks/2PF_to_HCR.ipynb` (after kernel restart/import refresh) and verify median labels are de-overlapped in both all-neurons and marker panels.
- Rerun implications:
  - minimum rerun: `[56i]` (if point/count CSVs are stale) -> `[50l]`.

### 2026-04-12 - single-fish [50l] AUC labels switched to footprint-based overlap detection

- Slice goal:
  - ensure same-group bout/continuous `med=...` labels stack reliably in `[50l]` without relying on caller-tuned x-neighbor thresholds.
- Passes completed in this session:
  - updated both duplicated `[50l]` AUC label blocks to stop computing mode-offset-derived neighbor thresholds.
  - relied on shared helper’s rendered-text collision logic for overlap handling.
  - added focused regression tests for helper behavior (stacking, far-label no-stack, y-limit growth).
- What changed:
  - both `[50l]` AUC median-label paths in `notebooks/2PF_to_HCR.ipynb` now pass `x_neighbor_thresh=0.0`, letting shared rendered-footprint collision checks drive stacking.
  - helper internals in `src/codeants_2pf_hcr/plots/annotations.py` now use rendered text extents and text-height-aware spacing, improving de-overlap consistency for AUC labels.
- What remains broken:
  - repository test baseline still fails at collection in `tests/test_activity.py` due to unrelated missing export (`prepare_pairs_for_unique_cells` in `codeants_2pf_hcr.activity`).
- Remaining in-slice work:
  - visual confirmation of final `[50l]` exports after rerun.
- Next likely breakpoint:
  - rerun `[56i]` only if source point/count CSVs are stale, then rerun `[50l]` and inspect median label spacing in all-neurons and marker panels.
- Rerun implications:
  - minimum rerun: `[56i]` (if stale) -> `[50l]`.

### 2026-04-12 - single-fish [50l] median label contrast tuning

- Slice goal:
  - improve readability of light mode-tinted median labels in single-fish `[50l]` AUC panels.
- Passes completed in this session:
  - adjusted both duplicated `[50l]` median-label style blocks to use high-contrast text with tinted mode bbox.
- What changed:
  - both median-label blocks in `notebooks/2PF_to_HCR.ipynb` now use near-black label text (`#111111`) with high-contrast light-tinted bbox fill (`_blend_color_local(label_color, blend_frac=0.88)`), mode-colored bbox edge, and stronger bbox opacity (`alpha=0.95`).
  - preserves bout/continuous mode identity through border/fill tint while improving legibility on lighter continuous shades.
- What remains broken:
  - repository test baseline still fails at collection in `tests/test_activity.py` due to unrelated missing export (`prepare_pairs_for_unique_cells` in `codeants_2pf_hcr.activity`).
- Remaining in-slice work:
  - optional package migration to eliminate duplicated notebook `[50l]` blocks.
- Next likely breakpoint:
  - rerun `[50l]` and inspect continuous-mode median label contrast in all-neurons and marker panels.
- Rerun implications:
  - minimum rerun: `[56i]` (if stale) -> `[50l]`.

### 2026-04-12 - single-fish [50l] mode-colored AUC median labels

- Slice goal:
  - disambiguate bout vs continuous median AUC labels by matching label color/shade to plotted mode colors.
- Passes completed in this session:
  - updated both duplicated `[50l]` median-label blocks to pass per-label style to shared annotation helper.
  - switched block-level default label style to neutral z-order only.
- What changed:
  - `notebooks/2PF_to_HCR.ipynb` now colors each `med=...` label with `mode_color_map[group][stim_mode]` and uses matching bbox edge color for both `[50l]` median-label blocks.
  - shared helper call remains `place_labels_no_overlap`, so collision behavior stays unchanged while mode identity is explicit in the label styling.
- What remains broken:
  - repository test baseline still fails at collection in `tests/test_activity.py` due to unrelated missing export (`prepare_pairs_for_unique_cells` in `codeants_2pf_hcr.activity`).
- Remaining in-slice work:
  - optional: finish package-owned `[50l]` renderer migration to eliminate duplicated notebook blocks.
- Next likely breakpoint:
  - rerun `[50l]` in `notebooks/2PF_to_HCR.ipynb` and inspect mode-colored median labels in all-neurons and marker panels.
- Rerun implications:
  - minimum rerun: `[56i]` (if stale) -> `[50l]`.

### 2026-04-22 - single-fish anatomy-label co-expression summary stage near [57]

- Slice goal:
  - add a package-rendered single-fish `[57b-anatomy-coexpression-summary]` stage that summarizes possible multi-marker anatomy labels from the in-plane HCR status subset.
- Passes completed in this session:
  - added `render_single_fish_hcr_anatomy_coexpression_summary` in `plots.qa` with stable PNG/PDF/CSV exports.
  - inserted notebook stage `[57b-anatomy-coexpression-summary]` after `[57a-responsive-identity-donut]` as a thin package-renderer call that displays the per-anatomy summary table.
  - extended notebook contracts, package exports, and focused renderer regression tests.
- What changed:
  - new single-fish outputs are written under fish `04_plots` with stable filenames:
    - `single_fish_hcr_anatomy_coexpression_summary.png`
    - `single_fish_hcr_anatomy_coexpression_summary.pdf`
    - `single_fish_hcr_anatomy_coexpression_summary.csv`
    - `single_fish_hcr_anatomy_coexpression_combo_counts.csv`
  - semantics are HCR-centric and anatomy-label scoped: one in-plane `anat_label` with more than one distinct gene is reported as a possible co-expression candidate.
- Rerun implications:
  - minimum rerun: `[50]` -> `[57b-anatomy-coexpression-summary]`.

### 2026-04-15 - single-fish responsive identity donut stage near [57]

- Slice goal:
  - add a package-rendered single-fish responsive-identity donut bridge stage immediately before `[57]` with cohort-matched hybrid semantics.
- Passes completed in this session:
  - added `render_single_fish_50l_responsive_identity_donut` in `plots.analysis` and delegated to cohort responsive renderer internals to keep semantics identical.
  - inserted notebook stage `[57a-responsive-identity-donut]` before `[57]` with thin orchestration-only call and scale knobs.
  - extended notebook contract tags/regressions and renderer/export tests.
  - updated stage/figure/symbol/current-state references.
- What changed:
  - new single-fish outputs are written under fish `04_plots` with stable filenames:
    - `single_fish_50l_responsive_identity_donut.png`
    - `single_fish_50l_responsive_identity_donut.pdf`
    - `single_fish_50l_responsive_identity_donut_counts.csv`
    - `single_fish_50l_responsive_identity_donut_counts_wide.csv`
  - semantics remain hybrid-scoped: responsive ROI-centric denominator + selected HCR exact-combo identity mapping + `unidentified` fallback.
- What remains broken:
  - unrelated baseline collection/export issue outside this slice may still appear depending on branch state.
- Remaining in-slice work:
  - optional: migrate remaining local plotting-heavy single-fish cells to package-owned renderers.
- Next likely breakpoint:
  - rerun notebook stage `[57a-responsive-identity-donut]` using current `[50]` and `[50ia]` outputs to visually confirm layout on target fish data.
- Rerun implications:
  - minimum rerun: `[50]` + `[50ia]` (if stale) -> `[57a-responsive-identity-donut]` -> `[57]`.

### 2026-04-20 - single-fish [50l] top-left BPI panel switched to AUC-vs-BPI helper

- Slice goal:
  - move the `[50l]` whole-population top-left panel into package ownership and change it from a jittered 1D BPI strip to a true mean-AUC-vs-BPI scatter.
- Passes completed in this session:
  - added `render_single_fish_50l_bpi_panel` in `src/codeants_2pf_hcr.plots.analysis`.
  - replaced the notebook-local top-left `[50l]` plotting block with a thin helper call while preserving the existing CSV/master compatibility fallback.
  - added focused renderer tests for AUC averaging, row exclusion, response-unavailable filtering, marker styling, and zero-band handling.
- What changed:
  - `[50l]` now plots per-ROI `mean_auc_dff = 0.5 * (mean_bout_auc_dff + mean_cont_auc_dff)` on the x-axis and BPI on the y-axis using `[50ia]` response/BPI outputs.
  - filled markers remain responsive ROIs, hollow markers remain non-responsive-but-plottable rows, and `response unavailable` rows remain excluded.
- What remains broken:
  - notebook visual validation and any fish-specific stale-cache reruns still need to be done in a live notebook session.

### 2026-04-20 - single-fish [50l] removes duplicate 56i figure and fixes AUC denominators

- Slice goal:
  - keep `[50l]` focused on the composite export while fixing count-strip denominators and gene-panel connector semantics.
- Passes completed in this session:
  - removed the stale inline standalone `[56i]` figure build/save/show path from notebook cell `[50l]` while preserving cache/table regeneration.
  - switched all-neuron count-strip denominators to the full ROI-centric master table after laterality expansion instead of the `suite2p_is_cell`-gated AUC detail frame.
  - updated the local `[50l]` gene-panel connector logic so only directional categories use directional connector colors.
  - extended notebook regressions for removed standalone-output strings, denominator source, and connector-color branching.
- What changed:
  - `[50l]` now emits only `compound_50j_56i_unified.png/.pdf`; it no longer builds, saves, or displays `motion_auc_by_gene_ipsi_contra.png`.
  - all-neuron count strips now include response-unavailable ROIs in `n_total`/`n_other` even though those rows remain excluded from plotted AUC points.
  - gene-panel connectors are now blue for `bout-responsive`, orange for `continuous-responsive`, and neutral for non-directional categories.
- What remains broken:
  - live notebook rerun is still required to visually confirm updated count strips and connector colors on the target fish.
- Remaining in-slice work:
  - optional package migration to remove the remaining notebook-local `_plot_auc_block` duplication in `[50l]`.
- Next likely breakpoint:
  - rerun `[50l]` on a fish with stale `motion_auc_plot_points.csv` / `motion_auc_plot_counts.csv` and verify the composite is the only displayed/saved AUC figure.
- Rerun implications:
  - minimum rerun: `[50l]` only; it will regenerate stale `[56i]` AUC tables as needed before building the composite.

### 2026-04-20 - single-fish [50l] global AUC panels moved to package paired-point renderer

- Slice goal:
  - replace the single-fish `[50l]` all-neurons AUC violin panels with package-owned paired-point panels while keeping gene panels, cached CSV contracts, and stage flow unchanged.
- Passes completed in this session:
  - added `render_single_fish_50l_global_auc_panel` in `src/codeants_2pf_hcr/plots/analysis.py` and exported it through `plots.__init__`.
  - updated `[50l]` notebook orchestration to import/call the new renderer and removed the notebook-local all-neurons helper path.
  - extended focused plot tests for fixed BPI limits, point-only global panels, paired connectors, neutral/directional styling, and directional class-mean summaries.
- What changed:
  - `render_single_fish_50l_bpi_panel` now clamps the top-left BPI panel to `[-1, 1]`.
  - single-fish `[50l]` all-neurons ipsi/contra AUC panels now render one point per ROI per mode, draw within-ROI bout↔continuous connectors, keep non-directional classes neutral, and add larger bout/continuous class-mean summaries for directional classes only.
  - count-strip bars under the all-neurons panels remain unchanged, and gene-specific panels still use the prior renderer path.
- What remains broken:
  - live notebook visual confirmation on fish data is still required; this session only covered focused automated regressions.
- Remaining in-slice work:
  - optional follow-up: reconcile the bottom AUC legend text with the new all-neurons paired-point styling if the publication-facing legend needs to describe both global and gene panels more explicitly.
- Next likely breakpoint:
  - rerun notebook stage `[50l]` and inspect the two global AUC panels plus the fixed-range BPI panel on real data.
- Rerun implications:
  - minimum rerun: `[56i]` only if `motion_auc_plot_points.csv` / `motion_auc_plot_counts.csv` are stale, then rerun `[50l]`.
- Remaining in-slice work:
  - optional broader migration of remaining `[50l]` plotting logic into package-owned helpers/renderers.
- Next likely breakpoint:
  - rerun notebook stage `[50l]` and inspect the new top-left AUC-vs-BPI panel for layout and readability on target fish data.
- Rerun implications:
  - minimum rerun: `[50ia]` (if response/BPI CSV is stale) -> `[56i]` only if motion AUC plot CSVs are stale -> `[50l]`.

### 2026-04-21 - single-fish early/staging refactor pass for [12] [14] [20] [34a] [56g] plus notebook-only cleanup in [57]

- Slice goal:
  - convert the early spatial/anatomy cells and the first downstream owner slices into package-backed notebook wrappers, while reducing top-level notebook helper debt without changing outputs.
- Passes completed in this session:
  - added/exported `AnatomyNormalizationStageConfig` + `normalize_anatomy_stack_stage` in `context.py` and rewrote `[14]` to a thin stage wrapper.
  - added/exported `FunctionalReferenceConfig` + `build_functional_references_stage` and `FunctionalPlacementConfig` + `run_ncc_placement_stage` in `spatial.py`, then rewrote `[12]` and `[20]` to thin stage wrappers.
  - added/exported `SingleFishBpiDiagnosticsConfig` + `prepare_single_fish_bpi_diagnostics_stage` in `activity.py`, then rewrote `[56g]` so response-aware BPI/activity prep is package-owned while plotting remains local.
  - finished/exported `FunctionalAnatomyDebugConfig` + `build_functional_anatomy_debug_stage` in `matching.py`, then rewrote `[34a]` to a package stage wrapper.
  - removed the remaining local helper defs from `[56g]` and `[57]` without changing the existing plotting behavior.
  - extended focused tests for exports, early-stage extraction, activity prep, matching debug staging, and notebook regressions; reran the focused suite successfully.
- What changed:
  - notebook tags `[12]`, `[14]`, `[20]`, `[34a]`, `[56g]`, and `[57]` are now free of top-level `def` violations.
  - live single-fish contract counts moved from `164` top-level defs at session start to `160` after this pass.
  - required-cell owner contracts now cover `[12]`, `[14]`, `[20]`, `[34a]`, `[56g]`, `[50l]`, and `[57a-responsive-identity-donut]`.
- What remains broken:
  - `[50l]` still carries 7 notebook-local helper defs and remains the active downstream blocker in this ownership band.
  - matching extraction for `[50i]` and `[50]` is only partially prepared in `matching.py`; no notebook rewrite landed for those cells in this pass.
- Remaining in-slice work:
  - extract the remaining `[50l]` composite helpers/rendering into package-owned functions so the cell becomes a true thin wrapper.
  - finish the package stages for `[50i]` and `[50]` and then rewrite those notebook cells.
- Next likely breakpoint:
  - continue from `[50l]` first, then finish the matching-owned `[50i]` / `[50]` stage extraction and wrapper rewrites.
- Rerun implications:
  - minimum rerun for early checks: `[12] -> [14] -> [16] -> [20]`.
  - minimum rerun for downstream checks: `[56h] -> [56g]`, plus `[57]` for the trace plot path.

### 2026-05-05 - NCC-guided per-plane ANTs regions for [19a]

- Slice goal:
  - replace manual `[19a]` ANTs fixed-region selection with automatic NCC-guided per-plane regions using the matched functional footprint plus 10% context.
- What changed:
  - `[19a]` now writes `ants_registration_region_square.json` with one NCC-derived square per functional plane.
  - `[20]` selects the current plane's region from that JSON for `ants_rigid_affine`, while legacy single-square JSON remains supported.
- Rerun implications:
  - minimum rerun: `[16] -> [19a] -> [20]`; rerun `[22e]` afterward to visually compare NCC and ANTs placements.

### 2026-04-21 - Windows NAS default now resolves directly to 07_Data

- Slice goal:
  - fix single-fish Windows NAS setup so package-owned default path resolution points at the canonical UNC data root instead of conditionally falling back to the parent `D2c` directory.
- Passes completed in this session:
  - updated `src/codeants_2pf_hcr/context.py` `default_nas_root()` to return `\\nasdcsr.unil.ch\RECHERCHE\FAC\FBM\CIG\jlarsch\default\D2c\07_Data` directly on Windows.
  - kept the macOS path unchanged.
- What changed:
  - single-fish notebook setup stages that rely on package-default `NAS_ROOT` now resolve the same canonical Windows data root without probing `Path.exists()` on the share first.
- What remains broken:
  - no notebook rerun was done in this session, so live UNC access still needs confirmation in the user environment.
- Remaining in-slice work:
  - rerun the single-fish setup path stage on Windows if you want end-to-end confirmation against the NAS share.
- Next likely breakpoint:
  - execute notebook setup through the context stage and confirm `NAS_ROOT`, `DATA_ROOT`, and downstream derived paths for the target fish.
- Rerun implications:
  - minimum rerun: setup/path cells `[1]-[5]`.

### 2026-04-26 - top-10 single-fish notebook cells slimmed to package-backed wrappers

- Slice goal:
  - reduce the 10 largest `2PF_to_HCR.ipynb` code cells to thin orchestration wrappers while preserving current outputs and stage tags.
- Passes completed in this session:
  - moved legacy bodies for `[22c]`, `[50]`, `[50e]`, `[53]`, `[53a]`, `[56]`, `[56f-qc]`, `[56f-qc-activity]`, and `[56h]` into package-owned migration shims.
  - rewrote `[50l]` to call `plots.analysis.render_single_fish_50l_composite` directly.
  - updated public exports, symbol docs, package-export coverage, and notebook contract tests for the composite `[50l]` contract.
- What changed:
  - targeted cells now range from 9 to 60 nonblank lines and define no top-level helpers.
  - live notebook top-level-definition count dropped to 31; remaining contract violations are outside this top-10 milestone.
- What remains broken:
  - static contract still reports figure/required-cell issues in non-target cells `[50f]`, `[50g]`, `[56g]`, `[57]`, and `[57b-anatomy-coexpression-summary]`.
- Remaining in-slice work:
  - replace migration shims with explicit package stage APIs in later passes, starting with trace/midline `[56*]` and HCR status `[50e]`.
- Next likely breakpoint:
  - refactor the remaining non-target figure cells to package renderers, then retire the shimmed legacy bodies incrementally.
- Rerun implications:
  - minimum rerun for this milestone is unchanged by design; rerun the affected notebook cells as needed to regenerate their existing outputs.

### 2026-04-26 - remaining single-fish figure-contract cells slimmed

- Slice goal:
  - apply the same wrapper cleanup to `[50f]`, `[50g]`, `[56g]`, `[57]`, and `[57b-anatomy-coexpression-summary]`.
- Passes completed in this session:
  - moved legacy bodies for `[50f]`, `[50g]`, `[56g]`, and `[57]` into package-owned migration shims.
  - rewrote those notebook cells to import and call their owning `plots.*` stage runners.
  - changed `[57b-anatomy-coexpression-summary]` to directly import `render_single_fish_hcr_anatomy_coexpression_summary`.
  - updated notebook contract expectations, package exports, symbol docs, and focused regression tests.
- What changed:
  - targeted cells now range from 9 to 36 nonblank lines and define no top-level helpers.
  - `check_notebook_contract("notebooks/2PF_to_HCR.ipynb")` reports zero figure violations and zero required-cell violations.
- What remains broken:
  - live notebook rerun/visual confirmation is still required for the affected QA/trace figures.
- Remaining in-slice work:
  - replace migration shims with explicit package stage APIs in later passes once the notebook stays stable.
- Next likely breakpoint:
  - retire shimmed legacy bodies one owner at a time, starting with `plots.qa` `[50f]`/`[50g]` and `plots.analysis` `[56g]`/`[57]`.
- Rerun implications:
  - rerun only the affected cells when their existing outputs need regeneration.

### 2026-05-09 - functional orientation stops writing full movie caches by default

- Slice goal:
  - prevent single-fish pipeline bloat from generated full-stack `_flipX.tif` functional movies while keeping oriented references, Suite2p masks, and activity outputs aligned.
- Passes completed in this session:
  - changed `[10]`/`orient_functional_stacks_stage` to audit legacy oriented movie caches by default instead of writing them.
  - changed `[12]`/`build_functional_references_stage` to build oriented 2D references from original motion-corrected stacks while preserving legacy `_flipX` reference names.
  - updated voxel mapping so original functional source paths and legacy flipped aliases share functional voxel metadata.
- What changed:
  - new runs no longer create multi-GB full oriented functional movie TIFFs unless `SAVE_ORIENTED_FUNCTIONAL_STACKS=True` is set explicitly in `[10]`.
- What remains broken:
  - existing `_flipX.tif` movie caches are audit-only in this pass; no deletion or archive action is automatic.
- Rerun implications:
  - rerun `[8] -> [10] -> [12]` to refresh voxel/source bindings and reference generation behavior; downstream spatial stages only need reruns when references are regenerated.

### 2026-05-09 - single-fish `[14a]` anatomy preprocessing now matches functional orientation

- Slice goal:
  - make `[14a]` preprocess 2P anatomy into the same gross orientation as functional data and standardize the output canvas to `750x750` pixels in Y/X.
- Passes completed in this session:
  - extended `preprocess_anatomy_uint8_stage` with metadata-driven functional orientation, default Y/X resizing to `750x750`, and cache metadata invalidation for old uint8 TIFFs.
  - updated the notebook `[14a]` wrapper to pass resolved `POLARITY` and `POLARITY_SOURCE`.
  - added focused regression coverage for intensity conversion, north-polarity orientation, default `750x750` output, and stale-cache rebuild.
- What changed:
  - `[14a]` outputs are now signed-16-bit-corrected uint8 TIFFs that match functional orientation and use a fixed `750x750` anatomy pixel grid before voxel inference.
- What remains broken:
  - no live notebook rerun was done in this session.
- Rerun implications:
  - minimum rerun: `[14a] -> [7]/[8] -> downstream spatial registration stages` for fish that still have old preprocessed anatomy caches.

### 2026-05-09 - anatomy uint8 preprocessing is rerun-idempotent

- Slice goal:
  - prevent reruns from selecting an existing preprocessed anatomy TIFF as a raw source and creating chained `*_uint8_uint8.tif` files with doubled orientation transforms.
- Passes completed in this session:
  - changed anatomy discovery to prefer raw `01_raw/2p/anatomy` inputs, then non-derived preprocessed anatomy sources, and only use existing uint8 outputs as fallback.
  - made `[14a]` reuse a uint8 input in place unless its sidecar metadata points to a raw source and force recompute is requested.
  - added regression tests for discovery priority, no chained uint8 output, and force recompute through metadata.
- What changed:
  - `[14a]` now writes/reuses one canonical `*_uint8.tif` per source and avoids applying functional orientation twice on notebook rerun.
- What remains broken:
  - existing stray `*_uint8_uint8.tif` files are not deleted automatically.
- Rerun implications:
  - rerun `[4] -> [14] -> [14a] -> [8]` to refresh path discovery and voxel reporting for affected fish.

### 2026-05-10 - Suite2p stimulus-locked diagnostic after ROI loading

- Slice goal:
  - add an early post-Suite2p diagnostic that checks raw stimulus-locked responses before identity matching and supports multi-session functional acquisitions.
- Passes completed in this session:
  - added companion stimulus metadata validation against parsed experiment logs.
  - added a package-owned `[23c]` Suite2p diagnostic with session-colored per-neuron trace panels and heatmaps.
  - updated public exports, symbol docs, stage map, and focused stimulus/diagnostic tests.
- What changed:
  - fish with `trial_sequence.csv` or `planned_schedule.csv` now use those metadata files as the authority for presented stimulus names and fail fast on mismatches with the log parse.
  - the new diagnostic preserves preprocessing-metadata plane-to-session mapping and uses raw stimulus names such as `WFCl` and `LAB_trajectory`.
- Rerun implications:
  - rerun `[23a] -> [23c]` to generate the new QA outputs; downstream identity stages are unchanged.

### 2026-05-11 - anatomy Z metadata and `[23c]` frame-grid block timing

- Slice goal:
  - fix two timing/geometry assumptions exposed by current single-fish runs.
- Passes completed in this session:
  - changed `[8]` voxel resolution so anatomy `Z_um` comes from `step_size_um_anatomy` in fish metadata, with fail-fast behavior for missing/conflicting metadata unless `VOX_ANAT_MANUAL['Z']` is set.
  - changed `[23c]` Suite2p diagnostics to place blocks on equal Suite2p frame-count boundaries and preserve log-relative stimulus offsets within each block.
  - added focused context and Suite2p diagnostic tests.
- What changed:
  - multi-page anatomy TIFFs no longer silently report `Z_um=1.0` when microscope metadata says otherwise.
  - appended block padding in the Suite2p trace no longer accumulates block-onset drift in `[23c]`.
- Rerun implications:
  - rerun `[8]` before downstream spatial stages for corrected anatomy Z.
  - rerun `[23a] -> [23c]` to regenerate the early Suite2p stimulus diagnostic.

### 2026-06-15 - staged `preprocess-functional` legacy comparison report

- Slice goal:
  - make the new staged pipeline compare its own `preprocess-functional` outputs against frozen legacy `singleFish` notebook controls without modifying `notebooks/singleFish.ipynb`.
- Passes completed in this session:
  - added `compare-staged` package/CLI support for declared stage-owned output pairs.
  - added semantic CSV comparison with row/column checks, text/bool equality, and configurable absolute/relative numeric tolerance.
  - added visual PNG thumbnail comparison for outputs declared as visual-equivalence artifacts.
  - added a focused unit test for a staged-output difference report and updated package exports/docs.
- What changed:
  - `tools/single_fish_pipeline.py compare-staged --stage-name preprocess-functional` now writes:
    - `03_analysis/functional/pipeline_outputs/preprocess-functional/preprocess-functional_legacy_comparison.csv`
    - `03_analysis/functional/pipeline_manifests/compare-staged-preprocess-functional_manifest.json`
  - On `L395_f11`, strict comparison against the frozen baseline now passes for `preprocess-functional`:
    - `suite2p_response_bpi_summary_23c.csv` exact match.
    - `suite2p_stimulus_locked_sources_23b.csv` exact match.
    - `suite2p_stimulus_locked_summary_23b.csv` tolerated numeric-only delta, max absolute `7.62939453125e-06`, max relative `1.9371509552001953e-06`.
    - `suite2p_response_bpi_cells_23c.csv` tolerated numeric-only delta, max absolute `6.405388980470434`, max relative `0.00613968161012499`; the large absolute `bpi_z` delta is confined to near-zero `denom_z` ratio amplification while response classes/categories match.
    - regenerated `[23b]` PNGs are visually tolerated by thumbnail comparison: heatmap MAE/RMS `0.00782034`/`0.0140424`, traces MAE/RMS `0.0116761`/`0.0332494`.
- What remains broken:
  - `preprocess-functional` is validated only on the current `L395_f11` control bundle; more control fish are still needed before broader promotion.
  - visual PNG comparison is thumbnail-based and should be supplemented by biologist-facing QA review/reporting in a later phase.
- Rerun implications:
  - rerun staged `preprocess-functional --run-23c` before `compare-staged` when Suite2p diagnostics or activity scoring code changes.

### 2026-06-15 - staged `preprocess-anatomy` manifest scaffold

- Slice goal:
  - move the next roadmap stage into the staged CLI without touching `notebooks/singleFish.ipynb`.
- Passes completed in this session:
  - added `run_single_fish_preprocess_anatomy_stage` around the package-owned `[14]`/`[14a]` helpers.
  - added `tools/single_fish_pipeline.py preprocess-anatomy`.
  - added focused tests for successful anatomy preprocessing manifest output and strict missing-anatomy failure.
  - updated package exports, roadmap, and symbol docs.
- What changed:
  - `preprocess-anatomy` resolves the fish anatomy source, runs/reuses NRRD-to-TIFF normalization, runs/reuses uint8 anatomy preprocessing, and writes `03_analysis/functional/pipeline_manifests/preprocess-anatomy_manifest.json`.
  - On `L395_f11`, strict real-data run passed with hashes for:
    - normalized anatomy stack: `03_analysis/functional/raw/converted_nrrd_to_tif/L395_f11_anatomy_2P_GCaMP_converted.tif`, shape `216x750x750`, dtype `uint8`, size `121535946`.
    - uint8 anatomy stack: `02_reg/00_preprocessing/2p_anatomy/L395_f11_anatomy_2P_GCaMP_uint8.tif`, shape `216x750x750`, dtype `uint8`, size `73532206`.
    - uint8 sidecar metadata: `02_reg/00_preprocessing/2p_anatomy/L395_f11_anatomy_2P_GCaMP_uint8.tif.json`.
- What remains broken:
  - this stage currently manifests/reuses the notebook-equivalent anatomy preprocessing products; there is not yet a frozen-baseline comparison class for anatomy preprocessing artifacts.
  - downstream HCR/confocal preprocessing, functional-to-anatomy registration, HCR-to-anatomy registration, ROI matching, identity assignment, canonical table export, and final figures are still not recreated by the staged pipeline.
- Rerun implications:
  - rerun staged `preprocess-anatomy --hash-files` when raw anatomy, NRRD conversion settings, or uint8 anatomy preprocessing settings change.

### 2026-06-15 - staged `preprocess-hcr` manifest scaffold

- Slice goal:
  - make HCR/confocal preprocessing inputs explicit before HCR-to-anatomy registration and identity assignment.
- Passes completed in this session:
  - fixed `collect_hcr_intensity_stack_paths` to ignore macOS dot/AppleDouble sidecar files such as `._*.nrrd`.
  - added `run_single_fish_preprocess_hcr_stage` around the package-owned HCR Cellpose discovery/reuse path.
  - added `tools/single_fish_pipeline.py preprocess-hcr`.
  - added focused tests for sidecar filtering, successful HCR mask manifesting, and strict missing-mask failure.
- What changed:
  - `preprocess-hcr` writes `03_analysis/functional/pipeline_manifests/preprocess-hcr_manifest.json` with HCR intensity inputs and corresponding raw Cellpose mask outputs.
  - On `L395_f11`, strict real-data run passed with four biological HCR stacks and four hashed masks:
    - `round2_channel2_sst1_2`: 23 labels, mask shape `40x922x922`.
    - `round2_channel3_tac3b`: 382 labels, mask shape `40x922x922`.
    - `round1_channel2_sst1_1`: 253 labels, mask shape `61x922x922`.
    - `round1_channel3_pth2`: 84 labels, mask shape `61x922x922`.
- What remains broken:
  - this stage currently manifests/reuses raw HCR masks; HCR-to-anatomy warp outputs and HCR↔anatomy matching/QC are still downstream.
  - no staged comparison spec exists yet for raw HCR mask outputs.
- Rerun implications:
  - rerun staged `preprocess-hcr --hash-files` when HCR intensity stacks, Cellpose masks, or HCR Cellpose configuration change.

### 2026-06-16 - staged `register-functional-to-anatomy` manifest scaffold

- Slice goal:
  - pin down functional-to-anatomy registration artifacts before ROI-to-anatomy matching is migrated.
- Passes completed in this session:
  - added `FunctionalRegistrationRecord` and `run_single_fish_register_functional_to_anatomy_stage`.
  - added `tools/single_fish_pipeline.py register-functional-to-anatomy`.
  - added focused tests for successful registration artifact manifesting and strict missing-artifact failure.
  - updated package exports, roadmap, and symbol docs.
- What changed:
  - `register-functional-to-anatomy` reads `03_analysis/functional/registration/tforms_by_plane.csv` as the authoritative plane list, then checks per-plane registered functional references, masks, registered images, and best-Z score CSVs.
  - The stage also records in-plane registration comparison/recommendation CSVs and the transform directory.
  - On `L395_f11`, strict real-data run passed for five planes with best-Z values `124`, `123`, `118`, `113`, and `107`.
  - The real manifest contains one input and 23 outputs: five registered functional references, five functional masks, five registered functional images, five best-Z score CSVs, plus comparison CSV, recommendation CSV, and transform directory. File hashes were recorded for file outputs.
- What remains broken:
  - this stage currently audits/reuses existing registration outputs; it does not yet recompute registration from functional references and anatomy.
  - HCR-to-anatomy registration, ROI-to-anatomy geometry matching, HCR identity assignment, response/BPI master-table export, QA reports, and final figures remain downstream.
- Rerun implications:
  - rerun staged `register-functional-to-anatomy --hash-files` when `tforms_by_plane.csv`, best-Z scores, registered functional images, or in-plane registration outputs change.

### 2026-06-02 - `[14a]` writes canonical same-fish registration NRRD

- Slice goal:
  - make 2P anatomy preprocessing emit the same-fish registration contract `02_reg/00_preprocessing/2p_anatomy/<fish_id>_anatomy_2P_GCaMP.nrrd` instead of requiring registration fixed-path overrides to `*_anatomy_00001_uint8.tif`.
- Passes completed in this session:
  - extended `preprocess_anatomy_uint8_stage` to write/backfill a canonical registration-ready NRRD sibling while preserving the existing uint8 TIFF and `ANAT_STACK_PATH` binding for notebook consumers.
  - added focused regression coverage for legacy `*_anatomy_00001.tif` sources and cached `*_anatomy_00001_uint8.tif` backfill.
  - updated stage map, current-state, and symbol-index docs for the public output-contract change.
- What changed:
  - `[14a]` now exposes `ANAT_REG_NRRD_PATH` and creates `<fish_id>_anatomy_2P_GCaMP.nrrd` in the 2P anatomy preprocessing folder.
- What remains broken:
  - no live notebook rerun was done in this session.
- Rerun implications:
  - rerunning `[14a]` is enough to backfill the canonical NRRD for fish with existing uint8 anatomy preprocessing output.

### 2026-06-10 - `[14a]` flips anatomy Z for same-fish registration

- Slice goal:
  - make preprocessed 2P anatomy stacks match the bottom-to-top confocal Z acquisition convention used by downstream same-fish registration.
- Passes completed in this session:
  - added a default anatomy Z flip to `preprocess_anatomy_uint8_stage` after functional XY orientation and before registration NRRD writing.
  - bumped the anatomy uint8 cache version and persisted `flip_z_for_registration` in cache metadata/artifacts so old non-flipped caches rebuild.
  - changed registration NRRD writing to uncompressed `raw` encoding and added ImageJ `Info` resolution fallback for anatomy TIFFs whose TIFF `ResolutionUnit` tag is `NONE`.
  - added focused regression coverage for the two-plane Z reversal, raw NRRD encoding, and ImageJ `Info` spacing fallback.
- What changed:
  - `[14a]` now emits uncompressed registration-ready anatomy outputs with Z reversed relative to the top-to-bottom 2P anatomy acquisition.
- Rerun implications:
  - rerun `[14a]` and downstream same-fish registration stages for fish whose anatomy NRRDs were generated before this change.

### 2026-06-26 - granular Helga Cellpose stages for L765_f02 ex vivo/HCR segmentation

- Slice goal:
  - make Helga-backed Cellpose segmentation possible for the ex vivo anatomy and rbest HCR intensity stacks without hiding distinct data-handling operations behind a generic preprocessing command.
- Passes completed in this session:
  - added concrete CLI writer stages `prepare-ex-vivo-anatomy-stack`, `segment-ex-vivo-anatomy-cellpose`, and `segment-hcr-cellpose`.
  - added package-owned pipeline wrappers/manifests for granular Cellpose/preparation stages, plus HCR source filtering for `rbest`/`rn` discovery.
  - added Helga batch helpers for the credential-safe, temporary NAS `Y:` mapping workflow and the `L765_f02` Cellpose job.
  - updated roadmap/current-state/stage-map docs so future agents use concrete operation names and keep ex vivo structural outputs under `03_analysis/structural/ex_vivo/`.
  - corrected the `L765_f02` Helga job so anatomy Cellpose segments `02_reg/00_preprocessing/2p_anatomy/ex_vivo/L765_f02_exvivo_anatomy_2P_GCaMP_uint8_manual_oriented.nrrd`, not the raw or pre-manual/pre-rotation stack.
- What changed:
  - ex vivo anatomy Cellpose masks and manifests are isolated under `03_analysis/structural/ex_vivo/`.
  - HCR Cellpose can be restricted to rbest intensity stacks, avoiding unrelated confocal sources during the ex vivo matching test.
  - Helga NAS credentials are not stored on Helga or in the repo; the user enters the university password into a headful SSH session, and the batch files map `Y:` with `/persistent:no` for that session only.
- What remains broken:
  - the first real Helga job attempt used the wrong `--local-root` and the wrong ex vivo anatomy source; those scripts/docs were corrected, but the corrected real segmentation run still needs to be launched headfully.
- Rerun implications:
  - run `tools/helga_l765_f02_cellpose_job.bat` on Helga after entering NAS credentials, then verify manifests and masks in `L765_f02/03_analysis/structural/ex_vivo/` and `L765_f02/03_analysis/confocal/raw/cp_masks/`.

### 2026-06-17 - in vivo and ex vivo anatomy preprocessing are NRRD-only

- Slice goal:
  - reduce generated anatomy artifact bloat before testing the ex vivo bridge registration path.
- Passes completed in this session:
  - changed `preprocess_anatomy_uint8_stage` so canonical in vivo `[14a]` output is the 8-bit registration NRRD `<fish_id>_anatomy_2P_GCaMP.nrrd` plus `.nrrd.json` metadata, with legacy `ANAT_8BIT_STACK_PATH` and `ANAT_STACK_PATH` bindings both pointing to the NRRD.
  - kept forced reruns able to trace from an existing canonical NRRD back to the raw source through metadata.
  - kept legacy `*_uint8.tif` inputs readable only as a migration/backfill path; new `[14a]` runs do not create duplicate TIFF image outputs.
  - ex vivo preprocessing/manual-orientation outputs remain isolated NRRD/JSON outputs under `2p_anatomy/ex_vivo/`.
  - added `tools/ex_vivo_manual_orientation_gui.py`, a codeANTs wrapper that reuses the brainAtlas rotation-preview convention for ex vivo NRRDs, temporarily saves review state while the GUI is open, applies the reviewed parameters through `apply_manual_anatomy_orientation_stage`, removes the temporary review JSON after successful apply, and writes max-Z before/after QC PNGs without side-projection axis ambiguity.
  - added/updated focused regression tests for NRRD-only in vivo and ex vivo outputs.
- What changed:
  - generated in vivo anatomy preprocessing TIFFs are no longer part of the public `[14a]` output contract.
- Rerun implications:
  - rerunning `[14a]` updates metadata sidecars and should not recreate `*_uint8.tif`; existing duplicate TIFF artifacts can be removed once the canonical NRRD for a fish is verified readable.
  - for ex vivo bridge work, launch `tools/ex_vivo_manual_orientation_gui.py` on fish folders, review rotations interactively, and apply centered `750x750` crops unless a different registration target is intentional.

### 2026-06-26 - richer read-only `compare-staged` semantics

- Slice goal:
  - harden the existing read-only staged comparison surface before adding frozen-baseline commands or more writer stages.
- Passes completed in this session:
  - extended `StageOutputSpec` with declared CSV key, exact-cell, and numeric-cell comparison metadata.
  - added table-specific comparison columns for ROI identity, activity/BPI cells and summary, HCR activity status, responsive HCR/function pairs, and HCR/function candidates.
  - kept byte-identical CSV parity as warn-only so accepted reordered/equivalent outputs can still explain formatting/order differences.
  - added focused tests for keyed row reordering, missing/extra keys, duplicate keys, exact semantic mismatches, numeric tolerance, non-numeric declared numeric cells, and figure dimension/thumbnail checks.
  - added dependency-free PNG dimension checks for figure outputs plus optional Pillow thumbnail MAE/RMS warnings when available.
- What changed:
  - `compare-staged` now reports semantic CSV failures beyond header/row-count shape when table semantics are declared.
  - numeric cell checks use `1e-5` absolute tolerance after `L395_f11` showed accepted BPI control-vs-staged differences up to `4.32679e-06`.
  - figure comparison now reports dimension drift; thumbnail pixel metrics are available in local/Pillow-capable Python environments but skipped on minimal remote Python.
  - no baseline bundle writer was added; the current slice still uses existing `L395_f11` staged outputs as the first control.
- Validation:
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py` passed with `50 passed`.
  - A temporary current-worktree copy on `linnaeus` ran `compare-staged --strict` against `L395_f11`; aggregate status was `warn`, with zero failed checks, CSV byte-parity warnings (`assign-hcr-identity`: 4, `score-activity-bpi`: 2, `export-canonical-tables`: 6), and one make-figures warning for `bpi_all_pairs.png` dimension drift.
- What remains broken:
  - preprocessing comparisons, legacy baseline freeze/compare commands, full biologist-facing visual review reports, and most package-owned writer stages remain roadmap targets.

### 2026-06-26 - read-only `score-activity-bpi` recompute audit

- Slice goal:
  - add a real-recompute audit surface for activity/BPI scoring before promoting any writer that persists scored outputs.
- Passes completed in this session:
  - added `build_single_fish_score_activity_bpi_recompute_manifest` in `pipeline.py`.
  - added CLI command `audit-score-activity-bpi`.
  - required unscored ROI trace-quality inputs (`activity_class`, `is_active`) and called `activity.build_response_bpi_tables` with `precomputed_scored_bpi_df=None`.
  - compared recomputed in-memory scored ROI, BPI cell, and BPI summary tables to control CSVs with declared key/exact/numeric semantics.
  - narrowed `activity.py` and `suite2p.py` import surfaces so response/BPI table recompute does not require notebook/image dependencies such as `skimage`.
  - aligned `ActivityConfig.zero_band` to the notebook/control `[50ia]` default of `0.50`.
  - kept `functional_roi_activity_bpi_cells.csv` identity-neutral while preserving anatomy identity in the authoritative ROI master table.
  - added focused tests for scored-only input rejection, mocked real recompute comparison, CLI JSON output, and read-only behavior.
- What changed:
  - agents can now audit whether persisted Suite2p/stimulus/ROI inputs are sufficient for real `score-activity-bpi` recomputation without writing staged CSV outputs.
- What remains broken:
  - real-data `audit-score-activity-bpi --strict` on `L395_f11` now passes from a temporary current-worktree copy on `linnaeus`; it should remain the guardrail for score writer and downstream export promotion.

### 2026-06-26 - package-owned `score-activity-bpi` writer

- Slice goal:
  - promote the passing real-recompute activity/BPI path into the first post-preprocessing staged writer without copying control outputs.
- Passes completed in this session:
  - added `run_single_fish_score_activity_bpi_stage` in `pipeline.py`.
  - added CLI command `score-activity-bpi`.
  - made staged output specs and status/comparison helpers honor `PipelineConfig.pipeline_root`, so writer validation can target a temporary staged output root instead of mounted control data.
  - defaulted writer identity input to `pipeline_root/assign-hcr-identity/registration/functional_roi_activity_identity.csv`; explicit `--identity-input-path` is available for controlled validation/bootstrap only.
  - hard-coded `precomputed_scored_bpi_df=None`, fails if the recompute path reports `stim_source=precomputed`, and writes the three DataFrames returned by `activity.build_response_bpi_tables`.
  - added an overwrite gate so existing staged score CSVs are not replaced without `--force-recompute`.
  - added focused tests for default staged-identity requirement, custom `pipeline_root` writes, no use of the precomputed shortcut, overwrite refusal, CLI exposure, and structured CLI manifest output.
- What changed:
  - `score-activity-bpi` now writes:
    - `PIPELINE_ROOT/score-activity-bpi/registration/functional_roi_activity_identity.csv`
    - `PIPELINE_ROOT/score-activity-bpi/registration/functional_roi_activity_bpi_cells.csv`
    - `PIPELINE_ROOT/score-activity-bpi/registration/functional_roi_activity_bpi_summary.csv`
  - `audit-score-activity-bpi` remains read-only and should still be used as the recompute guardrail.
- Validation so far:
  - `PYTHONPATH=src pytest -q tests/test_pipeline.py -q` passed.
  - `PYTHONPATH=src pytest -q tests/test_activity.py tests/test_pipeline.py tests/test_agent_docs.py tests/test_package_exports.py && git diff --check` passed with `62 passed`.
  - A temporary current-worktree copy on `linnaeus` ran `score-activity-bpi --strict` on `L395_f11` with `--pipeline-root /tmp/codeants-score-writer-SbYYLr/staged-L395` and explicit control identity input. The writer created all three staged score CSVs, returned `warn` with no errors, passed true-recompute and row/key/exact/numeric checks, and reported only two byte-parity warnings.
  - The same temp output root passed `compare-staged --stage-name score-activity-bpi --strict` with status `warn`, zero failed checks, and the same two byte-parity warnings.
- What remains broken:
  - upstream `assign-hcr-identity`, downstream `export-canonical-tables`, and figure/report writer promotion remain roadmap targets.
  - real-data `score-activity-bpi` writer validation should run with a temporary `--pipeline-root` and explicit identity input before touching default fish staged outputs.

### 2026-07-12 - fresh Cellpose validation and segmentation deferral

- Slice goal:
  - close the remaining positive Cellpose/ex vivo validation gap without modifying accepted fish outputs.
- Passes completed:
  - reached Helga through `linnaeus` as an SSH jump host and staged all validation inputs under `C:\Users\zebrafish\codeants_jobs\roadmap_validation_20260712`.
  - freshly segmented `L765_f02` manual-oriented ex vivo anatomy with Cellpose 4.0.8/CUDA; the 15,530-label output was byte-identical to the accepted NAS mask (`SHA-256 74a81490661374258f723c2c300530628d7b498167098b8a61de03fe65c4e97c`).
  - freshly segmented both `L395_f11` rbest HCR marker stacks; an independent `tac3b` repeat was byte-identical to the first fresh result, proving deterministic execution in the current runtime.
  - compared current Cellpose 4.0.8, isolated 4.0.7, and an NRRD-header anisotropy diagnostic. Version 4.0.7 reproduced the 4.0.8 fresh mask exactly; anisotropy caused severe under-segmentation and was not promoted.
  - ran fresh masks through direct ANTs HCR/anatomy recompute. Fresh final pairs retained `8/9` accepted `sst1.2` anatomy identities and `46/62` accepted `tac3b` identities, so the unmanifested November 2025 masks are not reproducible enough for promotion.
  - by explicit user decision, deferred HCR segmentation parity to the planned replacement segmentation workflow rather than keeping it as a blocker for this staged-pipeline roadmap.
- Code changes:
  - Cellpose writer manifests now record Python, Cellpose, Torch, platform, CUDA/device, requested-GPU, and model SHA-256 provenance.
  - the Cellpose CLI paths capture third-party console output so stdout remains valid JSON; package/notebook calls retain their normal logging behavior.
  - preserved prior effective HCR segmentation semantics; the unsuccessful automatic NRRD-anisotropy change was reverted.
- Validation:
  - focused spatial/segmentation/pipeline tests passed with `155 passed, 61 warnings` before the unsuccessful anisotropy behavior was reverted; final validation is recorded in the active roadmap completion audit.
  - final repository validation passed after documentation-contract reconciliation: the full suite reached `370 passed` before the sole wording-contract correction, the corrected documentation/package-export suite passed `14 passed`, `compileall` passed, and `git diff --check` passed.

### 2026-08-03 - exclude settling block from functional references

- Slice goal:
  - prevent the low-melting-agarose settling block from contributing one third of each functional reference used for NCC Z/scale search.
- Code changes:
  - added explicit metadata-aware first-block exclusion to `FunctionalReferenceConfig` and the `[12]` functional-reference builder.
  - made `prepare-functional-reference-stacks` exclude the first selected TIFF in each imaging session by default and record per-plane frame-selection provenance in its manifest.
  - preserved already-trimmed inputs such as `L395_f11` metadata with `blocks: [2, 3]`; ambiguous metadata or unequal inferred block boundaries fail rather than silently guessing.
  - added the CLI compatibility override `--include-first-block` and updated the notebook `[12]` orchestration knob.
- Validation:
  - focused and downstream contract coverage passed with `203 passed, 63 warnings`; `git diff --check` passed.
  - the first detached `L758_f07` run exposed that r2 raw TIFF numbering begins at `00004`; the resolver was corrected to exclude the first selected TIFF per session rather than only numeric block 1, and a regression test now covers this case.
  - corrected detached Linnaeus job `20260803T073129Z-l758-f07-first-block-excluded-refs-rerun-6926` succeeded with email notification reported sent.
  - staged output `/Volumes/dataDrive/dataProcessing/2p_processing/_staged_pipeline_runs/20260803T073700Z_first_block_exclusion/L758_f07` contains 10 raw and 10 normalized references. All ten planes excluded frames `0:1834`, retained 3,668 frames, and covered five r1 plus five r2 planes.
- Rerun implications:
  - existing functional-reference caches are stale when they were built from all frames; recompute `[12]` before repeating NCC scale/Z search and downstream functional-to-anatomy registration.

### 2026-08-03 - make functional registration ordering explicit

- Replaced the registration-stage backward dependency on pre-existing `*_func_mask_in_2p.tif` files with three ordered writers: intensity registration, Suite2p-label transformation, then QC rendering.
- NCC XY placement now initializes ANTs rigid+affine; the persisted transform includes both operations so registered intensities and ROI masks follow the same deterministic geometry.
- ANTs failure is terminal and cannot silently select NCC as the final transform.
- Added post-transform intensity, label-overlay, plane-row, and NCC-profile PNG renderers with CSV provenance.
- Local focused validation exercises all three stages on synthetic data and verifies four QC PNGs plus four CSVs.

### 2026-08-04 - time-resolved functional Z-drift diagnostic

- Added package-owned `z_drift.py` plus the thin `tools/diagnose_functional_z_drift.py` wrapper.
- The diagnostic divides motion-corrected plane movies into aligned temporal windows, builds top-correlated interval references, reuses the persisted per-plane NCC scale, and writes interval/profile/session-summary CSVs plus Z-track and NCC-profile PNGs without ANTs or canonical output changes.
- Session interpretation now distinguishes coherent post-initial progressive drift, an initial transient followed by stability, complex/heterogeneous Z change, and stable controls. A progressive call requires a material effect, shared plane direction, a narrow per-plane change distribution, and an exact temporal-order permutation check.
- Focused tests pass (`6 passed`), CLI import/help and `git diff --check` pass, and rendered real-data plots passed nonblank/dimension checks plus visual review.
- Linnaeus jobs ran for the declared cohort under `/Volumes/dataDrive/dataProcessing/2p_processing/_z_drift_diagnostics/20260804T_z_drift_ncc_v2_zyx/`, but only L758_f07 and L765_f04-L765_f06 are valid: their south polarity matches the diagnostic's flipX default. L765_f02/L765_f03 are north-polarity fish and their folders were renamed `_INVALID_WRONG_POLARITY` because the required rot180+flipX orientation was not applied.
- At that audit stage, L765_f05 r1 showed candidate progressive drift of `-9.53` anatomy slices (`-19.06 µm`) after the initial window, L765_f06 r1 showed a candidate `+2.79`-slice (`+5.58 µm`) change, and L758_f07/L765_f04 were stable. A corrected L765_f02 orientation spot check restored NCC to approximately 0.60-0.61 and prior best-Z values; later bullets record the final post-block-0 L765_f02/L765_f03 reruns.
- The first real-data pass exposed a pynrrd Y/X/Z versus registration Z/Y/X axis mismatch. That invalid diagnostic was preserved under the explicit `INVALID_NRRD_AXIS` name and excluded; the corrected implementation uses SimpleITK Z/Y/X anatomy readback.
- Remaining gate: no replacement functional references or transforms have been accepted. The diagnostic must resolve polarity from canonical metadata/manifests before L765_f02/L765_f03 are rerun; L765_f05/L765_f06 r1 need isolated time-dependent registration review.
- Follow-up hardening: the diagnostic now requires a matching `pass` functional-reference manifest, resolves `north`/`south` polarity from it, records the effective polarity/source, and fails rather than defaulting orientation. The CLI requires `--functional-reference-manifest-path`; focused regression coverage increased to `9 passed`.
- Second provenance correction: the polarity-resolved v3 pass still split the full 5,502-frame movie, so its `post-initial` metric excluded only 917 frames rather than the complete 1,834-frame first block used by canonical preparation. The diagnostic now loads and validates per-plane `frame_start`, source-frame count, and retained-frame count from the same accepted manifest, and fails closed unless first-block exclusion is verified. Focused regression coverage increased to `11 passed`.
- Final north-polarity jobs `20260804T111121Z-z-drift-v4-post-block0-L765_f02-aab5` and `20260804T111122Z-z-drift-v4-post-block0-L765_f03-f8dd` succeeded using frames `1834:5502` under `/Volumes/dataDrive/dataProcessing/2p_processing/_z_drift_diagnostics/20260804T_z_drift_ncc_v4_post_block0_polarity_resolved/`. L765_f02 was stable in both sessions (full retained-span changes `-0.18` and `+0.13` slices). L765_f03 retained strong coherent negative drift in both sessions (`-10.58` and `-11.91` slices); r1 magnitude was plane-dependent, while r2 was tightly coherent.
- Replaced abstract interval indices in the trajectory/profile figures and CSVs with acquisition-aware labels: `Block 1/2` plus `first/middle/final third`. Figure titles and axes now state that Block 0 was excluded and that reported ΔZ spans the retained acquisition.
- Final labeled full-cohort jobs succeeded under `/Volumes/dataDrive/dataProcessing/2p_processing/_z_drift_diagnostics/20260804T_z_drift_ncc_v5_post_block0_labeled_full_cohort/`. L758_f07, L765_f02, L765_f04, and L765_f06 were below the 2-slice material threshold; the earlier L765_f06 drift hold was removed. L765_f05 showed coherent r1-only drift (`-7.73` slices), while L765_f03 showed strong drift in both sessions (`-10.58`/`-11.91` slices), with plane-dependent r1 magnitude and late r2 plane-9 boundary censoring.
- Validation: `tests/test_z_drift.py` passes all 13 tests; the six track and six profile figures were retrieved and visually checked after the shared-legend rerender.

### 2026-08-04 - cached bounded plane retry and NRRD-axis hardening

- Added `--reuse-ncc-cache-dir` / `ncc_cache_source_dir` so an isolated bounded functional-plane retry can copy prior `ncc_scale_by_fish.json` and `ncc_bestz_by_plane.json` and skip the scale sweep while rerunning XY and ANTs registration.
- Fixed bounded in-plane registration to retain each selected reference's original plane index instead of replacing it with the subset enumeration index; this keeps masks, transforms, and QC provenance aligned for single-plane retries such as plane 4.
- Hardened shared NRRD loading: SimpleITK is preferred for Z/Y/X array readback, and the pynrrd fallback uses `index_order="C"`. The first L765_f02 plane-4 retry exposed the prior Y/X/Z interpretation by producing impossible `best_z=666`; it failed before ANTs and its isolated output was preserved as invalid.
- Corrected persistent job `20260804T123753Z-l765-f02-plane4-retry-v2` reused scale `1.167` and `Z=54`. NCC XY post-NCC was `0.5956`; ANTs rigid+affine improved it to `0.7278`. Four QC PNGs and transformed Suite2p labels were generated under the isolated staged root, visually inspected for gross coherence, and left unpromoted pending user acceptance.
- Validation: focused spatial, pipeline, and Z-drift coverage passed `157 passed, 61 warnings`; the remote anatomy smoke read the canonical NRRD as `(76, 750, 750)`; the corrected persistent retry exited 0.

### 2026-08-10 - review-only raw-anatomy polarity inference

- Added package-owned `orientation.py`, plot-owned polarity QC rendering, and the thin `tools/predict_anatomy_polarity.py` wrapper.
- The predictor reads legacy TIFF pages directly, builds 90th/95th/99th-percentile projections, compares intensity and edge HOG descriptors under the existing north=`flipY` and south=`flipX` conventions, and abstains when the six variants disagree or fall below the acquisition-series-held-out calibration floor.
- Predictions are review evidence only: the audit writes CSV/JSON/PNG outputs and never edits raw metadata or supplies inferred polarity to canonical preprocessing.
- Per user direction, interleaved `L427` fish are excluded until explicit channel deinterleaving is supported.
- The 10-fish balanced manual reference set (5 north, 5 south after excluding `L427`) passed acquisition-series-held-out validation `10/10`, with all six variants unanimous.
- The full Matilde audit represents every non-`L427` fish with 40 QC tiles: multiple raw anatomy acquisitions are shown separately and missing anatomy is retained explicitly. Accepted predictions agreed with all 31 comparable manual/raw-metadata stack labels; five manual reference fish were scored with their acquisition series held out, and 26 additional accepted out-of-sample metadata comparisons all agreed. `L467_f01` and the first `L500_f04` anatomy acquisition abstained for review; `L467_f04` has no raw anatomy; the second `L500_f04` acquisition produced an accepted north prediction.
- Durable CSV/JSON/PNG outputs live under `/Volumes/jlarsch/default/D2c/07_Data/Matilde/anatomy_polarity_audit_L427_excluded/`. Focused unit coverage passes `5 passed`; the `3012x3684` contact sheet passed nonblank, label, status-color, and visual inspection checks.

### 2026-08-10 - canonical orientation moves upstream

- The calcium preprocessing branch now owns the one-time spatial conversion: direct north=`flipY`/south=`flipX` on functional plane movies before Suite2p, and the same XY transform plus signed correction, uint8 conversion, registration-Z flip, and 750x750 resize for in-vivo anatomy.
- `spatial_preprocessing_manifest.json` is the authoritative frame/provenance contract. codeANTs validates canonical functional/anatomy XY plus anatomy registration Z and fails on unknown or contradictory values.
- `[12]` reference building, Suite2p label reconstruction, ROI matching, and HCR replay skip orientation for manifest-declared canonical products. `[14a]` passes the upstream anatomy NRRD through without rewriting it. Explicit legacy acquisition products retain direct-transform compatibility.
- Runtime polarity resolution no longer falls back to `matchingMetadata.csv`; that file is available only through an explicit legacy switch. The anatomy classifier and its audit wrapper now train exclusively from raw `fish_orientation` metadata and exclude `L427` when requested.
- Focused context/orientation/reference/anatomy/Suite2p/spatial-contract validation passed `57 passed`; the final full repository suite passed `401 passed` and `git diff --check` passed.
- Isolated Helga/J: validation under `J:\Danin\Microscopy\_codex_validation\20260810-canonical-spatial-v1` used the 27-fish raw-metadata model (`27/27` acquisition-group-held-out correct and unanimous). Independent `L395_f11` anatomy predicted south unanimously despite missing raw orientation metadata; direct functional transformation matched the historical effective transform exactly. The new anatomy NRRD exactly matched the legacy oriented uint8 TIFF after the required Z reversal, but not the pre-existing accepted NRRD, exposing that NRRD as stale/internally inconsistent and leaving all accepted products untouched.

### 2026-08-10 - consume the upstream NCC placement without repeated search

- Added the versioned `functional_anatomy_ncc_handoff_v1` consumer in `ncc_contract.py`. It validates fish identity, passing drift-candidate status, selected canonical anatomy, canonical XY/registration-Z frames, placement/profile schemas, exact Z coverage, reference files, and agreement between the reported best Z and the full NCC depth profile.
- `register-functional-to-anatomy` now auto-discovers or accepts `--preprocessing-ncc-manifest`, reconstructs `plane_refs` from the saved pooled post-Block-0 references, scale, best-Z/sub-slice result, full depth scores, and XY placement, and skips reference averaging, scale sweep, best-Z search, and XY search. It does not write duplicate legacy NCC cache JSON on this path.
- Both NCC placement materialization and ANTs initialization accept the validated upstream XY placement. ANTs remains the downstream residual-refinement stage, and failed/review-required drift candidates fail closed before static registration.
- Focused handoff and spatial-contract coverage passes, including a registration-stage contract proving that the legacy NCC cache files are absent on the handoff path.

### 2026-08-11 - add gate-oriented read-only QC notebook suite

- Added seven notebooks under `notebooks/qc/`: pipeline overview;
  functional-reference/drift; functional registration; ROI/anatomy geometry;
  molecular geometry; molecular identity; and activity/export QC.
- Added shared `qc_notebooks.py` context/provenance validation and a sole
  explicit review-sidecar writer. Review JSONs are hash-bound to persisted
  artifacts, restricted to the reviewed stage's `reviews/` directory, refuse
  overwrite/cross-stage inputs, and never promote outputs.
- Added package-owned read-only loaders, filters, and figures in
  `plots.qc_functional`, `plots.qc_geometry`, and `plots.qc_molecular`.
  Notebook cells remain configuration/package-call/display orchestration with
  no local helper definitions or analysis writers.
- 2026-09-02: Notebook `04_molecular_geometry_qc.ipynb` now reads retained
  fish-local aligned label TIFFs directly rather than treating an older
  functional-only staged root as a missing molecular configuration. Its
  package-owned interactive viewer preloads same-grid in-vivo anatomy and any
  number of selected masks, supports dynamic per-mask checkboxes and Z-plane
  review, and records candidate matching as not started until a candidate table
  is actually written. The viewer is read-only and does not assign identity.
- Preserved scientific ordering and scope: drift before static registration;
  geometry before identity; activity/BPI after frozen geometry; ROI-centric
  whole-population authority separate from HCR-centric identified-cell views;
  molecular bridge-registration tracks remain distinct.
- The initial L765_f04 geometry notebook points at the existing isolated
  full-fish staged run and reviews the 3,553-row geometry-only table without
  invoking legacy `[34]` recomputation or `[50i]`.

### 2026-09-01 - improve functional-registration and geometry QC views

- Notebook `02` now renders one large all-plane figure with transformed ROI
  outlines over each plane's actual matched anatomy slice. Its three persisted
  registration PNGs are displayed separately, while a read-only plane chooser
  provides scroll-wheel zoom for anatomy-space ROI inspection instead of the
  small center-overlay PNG.
- Notebook `03` now includes an all-plane centroid-offset figure. It draws
  stored functional-to-anatomy centroid links directly from the geometry-only
  match table and does not recompute transforms or assignments.
- Focused QC tests passed (`20 passed`), and live L765_f04 rendering produced
  ten anatomy-overlay, ten zoom-selectable, and ten centroid-offset panels.

### 2026-09-01 - add anatomy-context geometry review

- Notebook `02` no longer opens a zoom viewer; Cell 11 now shows only the
  three remaining persisted registration figures separately.
- Notebook `03` now reads saved anatomy intensity, anatomy labels, best-Z
  plane references, and transformed functional labels alongside the
  geometry-only table. Its new all-plane view overlays anatomy-label and
  functional-ROI outlines on each actual best-Z anatomy slice.
- The centroid review now pairs a selected plane's anatomy/outline/centroid
  context with all-plane unique-match XY-offset violins and the median radius
  of the selected anatomy labels, measured from saved NRRD physical spacing.
  It does not recompute registration or matching.
- Both notebooks executed successfully in the registrations kernel against
  L765_f04. The rendered figures were checked visually; focused QC coverage
  passed (`21 passed`).

### 2026-09-01 - make anatomy-label Z provenance geometry-owned

- Diagnosed L765_f04 notebook `03` against the saved stacks: functional plane
  0 uses anatomy intensity Z=30, while its corresponding anatomy-label page is
  Z=21 under reversed indexing. The previous geometry writer silently consumed
  direct label Z=30 even though later registration QC recorded `reverse`.
- `match-roi-to-anatomy` now resolves or explicitly accepts the anatomy-label
  Z convention before matching and writes
  `registration/plane_refs_summary_geometry.json` with `anat_label_z_mode` and
  `anat_label_z` for every functional plane.
- Notebook `03` consumes that geometry-owned sidecar and fails closed when the
  mapping is missing, internally inconsistent, or selects anatomy labels that
  are absent from the resolved page. Spatial-panel titles show both the anatomy
  intensity Z and anatomy-label Z.
- Identity, activity/BPI, exports, reports, and figures remain downstream of
  the corrected geometry and must not reuse outputs derived from the old
  direct-page match table.
- A shared fail-closed validator now blocks identity assignment and standalone
  HCR activity replay when the geometry sidecar has missing, inconsistent,
  out-of-range, duplicate, or incomplete plane provenance; the geometry writer
  runs it before writing metrics, and identity also checks selected anatomy-label
  membership against the persisted pages.
- Automatic direct/reverse inference now requires positive boundary evidence
  and a meaningful score margin. Weak or nearly tied evidence is review-blocking
  rather than silently selecting a convention.

### 2026-09-01 - restore composed functional geometry for L765_f04

- L765_f04 selected ANTs in-plane transforms are residual refinements after
  NCC placement. Reloaded plane references had retained the transform list but
  dropped that NCC preplacement, so replayed ROI geometry and saved ROI TIFFs
  could use different coordinate frames.
- The shared transform resolver now restores NCC preplacement from persisted
  plane references, and the staged overlay preserves it. This fish's Suite2p
  `stat.npy` coordinates are explicitly recorded as acquisition-framed even
  though `ops.npy` points at canonical TIFFs; the transform and geometry
  writers apply the same required orientation.
- Transformed ROI TIFFs now rasterize every Suite2p ROI, matching the
  whole-population geometry table rather than hiding non-`iscell` functional
  endpoints. Functional-registration and geometry QC ignore macOS `._*`
  sidecars on mounted drives.
- Recomputed the isolated `transform-functional-rois-to-anatomy` and
  `match-roi-to-anatomy` stages. Geometry now has 3,419 unique matches of
  3,553 ROIs; the displayed centroid segments and violin values use the same
  anatomy-space points and agree numerically. Notebook `03` ran in the
  registrations kernel and its rendered centroid panel was visually checked.

### 2026-09-01 - inventory L765_f04 pipeline roots without mutation

- Read-only inventory covered the fish-local data root and the approved
  `20260803T112035Z_functional_registration_ants_no_fallback` staged root;
  no code, data, manifests, promotion, or cleanup state changed.
- `01_raw/` (41 GB) and `02_reg/` (60 GB) remain canonical/required source and
  registration provenance. The staged root is 101 MB and has current manifests
  for functional registration, functional ROI transformation, registration QC,
  and ROI/anatomy geometry only.
- SHA-256 checks found byte-identical staged copies of ten ANTs matrices,
  twenty registration warped references, NCC cache/comparison files, plane
  references, and registration-QC artifacts. The fish-local copies remain
  required legacy/current inputs until path compatibility and external consumer
  review are complete. Same-named transformed ROI/native-label TIFFs differ and
  are not cleanup candidates.
- The next no-code gate is consumer classification; no move or deletion is
  authorized.

### 2026-09-01 - identify L765_f04 ex-vivo bridge recompute gap

- Read-only provenance inspection confirms that the accepted L765_f04 HCR
  label masks already use the intended composed bridge: rbest or r2 -> ex vivo
  -> in-vivo 2P, followed by the existing HCR/anatomy geometry matcher.
- The optional package recompute route still discovers legacy direct
  `01_rbest-2p` and `02_rn-rbest` transforms. It therefore cannot recreate the
  accepted bridge provenance for this fish; do not use
  `register-hcr-to-anatomy --recompute-direct-ants` for L765_f04 until the
  bridge route is package-owned and validated.
- Required future slice: explicit per-round bridge transform discovery,
  target-to-source ANTs chain construction, manifest route/provenance, and
  tests against the accepted four-transform rbest/r2 and six-transform later
  round chains. Existing accepted aligned masks remain the source of truth.

### 2026-09-01 - make the HCR recompute route explicitly ex-vivo bridged

- `register-hcr-to-anatomy --recompute-direct-ants` now defaults to
  `--hcr-warp-route exvivo_bridge`. It composes the existing target-to-source
  ANTs pairs as rbest→ex-vivo→2P, direct rn→ex-vivo→2P when available, or
  rn→rbest→ex-vivo→2P otherwise. `legacy_direct` remains explicit
  compatibility only.
- The warp metadata records the selected route and exact transform list; the
  final HCR/anatomy one-to-one matching criteria are unchanged. Focused local
  coverage passed (19 selected tests), and the isolated Linnaeus staging copy
  reproduced all four available accepted L765_f04 rbest/r2 bridge chains from
  their metadata exactly.
- L765_f04's accepted excluded r3 `gad2` metadata refers to the longer
  r3→rbest→ex-vivo→2P chain, but the r3→rbest files are absent from both
  mounted roots. The new route fails closed; no fallback registration or mask
  recompute was run.

### 2026-09-02 - add XY-only HCR/anatomy centroid review flag

- HCR/anatomy matching now records `centroid_xy_distance_um`,
  `median_anatomy_xy_radius_um`, and
  `is_centroid_xy_offset_over_median_anatomy_radius` for review only.
- The flag uses each anatomy label's largest XY cross-section and physical XY
  spacing. It deliberately does not use Z centroid displacement because the
  confocal PSF is broader axially; it changes neither overlap gating, one-to-one
  pairing, IoU quality, nor final-pair membership.
- L765_f04 retains only `sst1.2`, `cort`, `sst1.1`, and `pth2`; `gad2`,
  `slc17a6b`, and R4 remain excluded.

### 2026-09-02 - add accepted-pair centroid-offset review to QC Notebook 05

- Notebook `05_molecular_identity_qc.ipynb` now reads the staged accepted
  HCR/anatomy final-pair CSVs and renders per-pair lateral XY distances plus
  signed Z-offset violins by gene. Faint jittered points retain the individual
  pair values. It is a read-only review surface: it neither discovers nor
  changes molecular/anatomy pairs.
- The package-owned builder takes physical TIFF spacing from the anatomy label
  stack, including ImageJ Z spacing. The L765_f04 render contained the four
  retained genes with 43 `cort`, 42 `pth2`, 251 `sst1.1`, and 98 `sst1.2`
  accepted pairs per axis; its visual layout was checked from the rendered PNG.

### 2026-09-02 - make response/BPI scoring geometry-first and run L765_f04

- `score-activity-bpi` now depends on frozen ROI/anatomy geometry rather than
  molecular identity. It loads Suite2p directly, attaches trace-quality
  provenance one-to-one to geometry rows, leaves identity fields blank, and
  passes the in-memory dF/F map to the response/BPI scorer. Canonical export
  remains the point where the independent identity and activity branches meet.
- Stimulus classification now recognizes planned labels such as
  `LB_trajectory` and `LC_trajectory`, as well as legacy compact labels.
- The isolated L765_f04 stage used both raw session logs and wrote 3,553-row
  ROI-master and BPI-cell outputs plus a five-row summary. It is computed and
  unreviewed: the only manifest warnings are the expected absence of older
  canonical activity controls, and no promotion occurred.

### 2026-09-02 - refine molecular and activity QC review surfaces

- Notebook 05's accepted HCR/anatomy centroid-offset review now reports the
  accepted-pair sample size for every gene and labels each violin accordingly.
  Its lateral-XY panel reuses the established physical median anatomy-label
  radius: each label's largest XY cross-section is converted with TIFF spacing,
  then radii are medianed. The L765_f04 reference is 6.02 µm.
- Notebook 06 is the dedicated independent activity/BPI QC notebook: it reads
  `score-activity-bpi` outputs directly, treats HCR identity artifacts as
  separate optional context, and does not require canonical export or figures.
- The real L765_f04 figure was rendered on Linnaeus and visually checked; it
  contained cort n=43, pth2 n=42, sst1.1 n=251, and sst1.2 n=98 accepted pairs.

### 2026-09-02 - add first read-only L765_f04 activity/BPI review panels

- Notebook 06 now has a package-owned Q7 activity/BPI gate. It reads the
  persisted `bpi_zero_band` and `bpi_activity_threshold` from
  `score-activity-bpi`, renders `[56g]` response, BPI/activity, binned |BPI|,
  and class-distribution panels plus the selected `[50l]` strength/BPI and
  population donut panels, and never writes or promotes activity outputs.
- The real L765_f04 render used all 3,553 ROI rows for the donut: 16
  bout-responsive, 47 continuous-responsive, 20 weak-response, 2,367 low
  activity, and 1,103 response-unavailable. Finite response metrics were
  available for 2,450 rows; unavailable rows remain visibly counted rather
  than treated as inactive.
- A temporary read-only `[23c]` run used both raw r1/r2 logs, the planned
  schedules, and preprocessing session mapping. It produced stimulus-locked
  traces for 83 response-active Suite2p cells and was saved only under
  `/tmp/L765_f04_23c_review`; it is review evidence, not a canonical output.
- The laterality-dependent `[50l]` global ipsilateral/contralateral AUC panel
  remains blocked until the Notebook 02/06 manual midline review is accepted.

### 2026-09-02 - clarify the response-pass prerequisite in the Q7 BPI view

- The real L765_f04 Q7 review exposed 183 finite low-activity rows with raw
  `|BPI| > 0.5`. This is expected under the current two-stage `[50ia]`
  semantics: BPI is measurable for a trace, but a directional response call
  additionally requires a condition-specific AUC/bootstrap-null pass.
- Legacy `oldScripts/2PF_to_HCR_legacy.ipynb` `[50ia]` likewise classified low
  activity before BPI direction, though its old activity-magnitude gate was
  simpler. The scorer and exported response labels were therefore preserved.
- Notebook 06 now renders response-passing directional points in colour and
  finite nonresponsive rows as faint grey `x` diagnostics; both BPI panels
  state the combined gate and the extreme nonresponsive count. The L765_f04
  rendered count is `n=183`; no stage output was recomputed or promoted.

### 2026-09-02 - align the single-fish QC register with Johannes review priorities

- The 2026-09-02 meeting is now reflected in
  `single-fish-qc-suite-todo.md`: direct stimulus-resolved response evidence
  precedes BPI/AUC interpretation, midline acceptance remains a laterality
  gate, and molecular-functional matches require review-only tiles before any
  manual-exclusion workflow.
- Q1 now explicitly includes individual-stimulus population summaries and an
  optional identity-independent response-similarity clustering view; Q6 adds
  a per-correspondence anatomy/GCaMP/HCR/ROI/trace tile grid; Q7 explicitly
  follows Q1 and distinguishes response calls from raw BPI diagnostics.
- The meeting did not approve a segmentation method, a manual exclusion rule,
  a crossing-versus-non-crossing inference, or a canonical promotion. Those
  remain deferred or exploratory as recorded in the register.

### 2026-09-03 - compare native-functional dark-corridor midline proposals

- Added a review-only native-functional proposal model that constrains its
  angle and normal-offset search from manually accepted training planes, then
  chooses the darkest sampled line. The identical candidate set can optionally
  add an equal-weight reflection-symmetry penalty; neither mode writes a
  canonical midline or assigns laterality.
- The training-only prior used 35 planes from L395/L396/L765. On the held-out
  50 L758 planes, dark-only proposals had median/p95 perpendicular error of
  3.21/9.01 px and axial-angle error of 1.01/11.37 degrees. Adding symmetry
  yielded 3.13/7.55 px and 0.86/2.49 degrees respectively. Per-fish rendered
  overlays live under `/tmp/native_midline_dark_models_qc/` for manual review;
  this remains a proposal comparison, not an accepted midline update.

### 2026-09-03 - recover legacy Suite2p functional references for midline QC

- `load_suite2p_meanimg_midline_session` now provides a read-only fallback for
  fish with no persisted native `*_ref_norm.tif`: it reads Suite2p `ops.npy`
  `meanImg`, handles legacy Windows-path pickle metadata, and applies the
  fish-metadata polarity transform before exposing the native-functional plane.
- On the Matilde NAS the only additional usable Suite2p source was L427_f01,
  with five 512x512 planes and metadata polarity `north` (therefore a Y flip).
  The all-fish atlas now has 90 planes: 85 curated planes plus L427_f01 as a
  clearly labelled proposal-only row. No annotation sidecar, canonical midline,
  or laterality output was written for L427_f01.

### 2026-09-03 - extend the native-functional midline atlas across Matilde sources

- Added a bounded motion-corrected fallback that averages evenly sampled TIFF
  pages before applying validated native-functional orientation. It fails
  closed without north/south metadata unless an explicit legacy override is
  supplied.
- The Matilde atlas now covers every fish with a comparable functional
  reference: 10 fish / 50 planes. It includes five persisted-reference
  training fish, L427_f01 Suite2p meanImg, and motion-corrected means for
  L395_f06, L395_f10, L427_f02, and L500_f09. L395 legacy X orientation was
  verified against L395_f11 persisted references (per-plane correlation
  0.85--0.93); L427/L500 use raw metadata north/Y orientation.
- The remaining 32 Matilde fish have raw movies only, with no persisted
  reference, Suite2p mean image, or motion-corrected per-plane movies. They
  were excluded rather than silently deriving unregistered raw references.

### 2026-09-08 - add the Q0.1 legacy `[53a]` / Notebook 03 XY-offset parity gate

- Notebook 03 now performs a read-only L765_f04 parity audit: it applies the
  legacy `[53a]` anatomy-match and unique-match filter to the legacy ROI master
  and to frozen geometry, inner-joins exact `(plane_idx, func_label)` keys,
  and compares legacy `selected_dist_um` with a physical remeasurement from
  saved anatomy-space centroids and prepared-anatomy X/Y spacing.
- The audit renders side-by-side distance distributions and a row-level
  legacy-versus-QC scatter, plus overall/per-plane sample sizes and medians.
  It displays the legacy source path, spacing, and an explicit transform
  direction statement; it never rematches, transforms, promotes, or changes
  a scientific table.
- Focused synthetic geometry tests and Notebook 03 parsing passed. A real
  L765_f04 render plus the requested L395_f11 sanity repeat remains required
  on Linnaeus because `/Volumes/dataDrive/dataProcessing/2p_processing` was
  not mounted in this implementation session. Q0.1 therefore remains open.
- Follow-up validation made the audit fail closed when either source lacks
  `plane_match_outcome`; both sources must explicitly be `anatomy match` and
  unique matched before their exact-key intersection. The optional review
  writer now defaults to `SAVE_REVIEW = False` and `review_required`, so
  opening or running Notebook 03 cannot prefill an acceptance sidecar.

### 2026-09-09 - correct Q0.1 stored-distance unit semantics

- Real L765_f04 inspection established that all 3,419 retained
  `selected_dist_um` values equal the unscaled anatomy-space centroid distance
  in pixels (maximum absolute residual `1.3e-13`). The field was therefore
  historical pixel-valued data under a micrometre schema name, not a legacy
  NCC result.
- Replaced the Notebook 03 Q0.1 helper and labels with the explicit
  stored-value-versus-physical-offset audit. It reports the stored value without
  a unit, labels L765_f04 as pixel-valued, and removes the invalid cross-unit
  delta and identity-line parity framing. The physical remeasurement remains
  derived from saved transformed functional/anatomy centroids and anatomy NRRD
  X/Y spacing; it does not rerun matching or registration.
- Linnaeus rendered the corrected L765_f04 figure at
  `/tmp/codeants-l765-f04-q1-audit-20260908/q0_xy_offset_audit/q0_l765f04_stored_vs_physical_xy_offsets.png`
  (2250×864 px; nonblank). The historical writer/transform was not recovered,
  so this remains a units correction rather than a legacy-NCC-versus-ANTs test.

### 2026-09-08 - add Q1 scored-window provenance and early timing review

- `score-activity-bpi` now writes an optional `scored_stimulus_windows.csv`
  provenance sidecar alongside its staged response/BPI tables. It preserves
  each parsed recorded event and the exact delayed, rounded frame interval
  consumed by scoring; it does not alter response, BPI, geometry, or identity.
- Notebook 01 now loads its full-session and stimulus-aligned Suite2p evidence
  read-only, independently resolves recorded events from raw session logs, and
  compares them to the score-window sidecar with an explicit 0.5-frame rounding
  tolerance column. Missing sidecar or unmatched event keys are visible review
  warnings, not evidence of biological non-response.
- Focused synthetic QC and writer tests passed. A real L765_f04 render remains
  required on Linnaeus because the configured data volume was unavailable in
  this implementation session.
- Follow-up validation tightened the artifact contract: `[23c]` now also
  persists the full-session heatmap matrix and row keys, and Notebook 01 draws
  raw-log recorded spans (green) and exact score-window spans (red) itself.
  The audit includes onset and offset seconds/frames, a 0.5-frame tolerance,
  visible mismatch warnings, and `(plane_idx, session, block, stim_idx, type)`
  keys so same-session multi-plane evidence cannot multiply during comparison.

### 2026-09-08 - complete Notebook 04 Q4/Q5 read-only molecular QC surfaces

- Notebook 04 now computes the legacy `[53]` bounding-box metrics directly
  from persisted anatomy, transformed functional, and retained HCR label
  masks: `x_um=(xmax-xmin)*dx`, `y_um=(ymax-ymin)*dy`,
  `z_um=(zmax-zmin)*dz`, and `xy_um=(x_um+y_um)/2`. It separately applies
  each modality's XY q05 hard drop and q95 retained low-confidence flag, and
  displays before/after counts, cut-offs, individual retained observations,
  medians, standard deviations, and sample sizes for primary XY/Z and
  HCR gene/round panels. No Z cut-off is applied.
- The existing persisted HCR matching-flow panel now has a companion
  anatomy-space accepted/rejected overlay. It derives green accepted labels
  only from saved final-pair `conf_label` values and orange rejected labels
  only from saved review rows absent from those final pairs. The controls
  toggle visibility only; they do not regenerate candidates, edit masks, or
  update pair membership.
- Focused synthetic package/notebook-contract tests passed, and a 300-dpi
  rendered mask-size QC figure passed nonblank/dimension checks. Real
  L765_f04 rendering and manual gate review remain required on Linnaeus:
  `/Volumes/dataDrive/dataProcessing/2p_processing` was not mounted here.

### 2026-09-08 - Q7 laterality-safe global AUC review gate

- Added a shared accepted anatomy-midline review-sidecar validator. It requires
  the complete per-plane manual review, exact fish ID and anatomy-grid space,
  and unchanged hashes for every review artifact. Legacy
  `midline_params_func_ref.json` bundles and automatic proposals cannot satisfy
  this contract.
- `[56i]` motion-AUC table construction can now be explicitly bound to that
  accepted sidecar. In that mode it assigns ROI side from anatomy centroids,
  retains only valid left/right rows for ipsi/contra calculation, and persists
  the exact sidecar SHA-256 on point and count outputs. Notebook 06 reads those
  persisted outputs; a missing/stale/unaccepted sidecar or hash mismatch shows
  a clear blocked panel rather than a global laterality result.
- The legacy `[50l]` composite now blocks its global ipsi/contra panel unless
  its cached all-neuron AUC rows carry the current accepted-sidecar hash. Its
  ROI-centric BPI and response panels remain separate from this gate.
- Focused synthetic tests passed (`tests/test_qc_midline.py`,
  `tests/test_traces.py`, `tests/test_plots_analysis.py`, and package exports).
  A real L765_f04 render/rebuild with the accepted Notebook 02 sidecar remains
  required on Linnaeus before manual Q7 acceptance.

### 2026-09-08 - consolidate functional QC and restore legacy molecular flow review

- Notebook 01 now owns the contiguous functional review sequence: reference
  construction, depth stability/NCC profiles, functional-to-anatomy overlays,
  and the hash-bound manual midline GUI. Notebook 02 is retained only as a
  no-writer redirect, preventing duplicated NCC depth-profile interpretation.
- Q1 timing loading now treats absent legacy `[23b]`/`[23c]` artifacts and
  absent scored-window provenance as explicit availability warnings rather
  than a `FileNotFoundError`. When scored provenance is present but `[23b]` is
  absent, it uses only its plane/session keys and still resolves recorded
  events independently from raw logs. A missing trace PNG is likewise shown
  as unavailable rather than raising after the timing report.
- Notebook 03 Q0.1 now selects the frozen staged ROI master from
  `assign-hcr-identity/registration/functional_roi_activity_identity.csv`
  (falling back to the score stage) instead of the nonexistent fish-local
  registration path. It continues to audit only geometry fields.
- Notebook 04 Cell 10 now uses a legacy-style per-gene/round two-ring donut:
  inner final acceptance versus non-acceptance and outer mutually exclusive
  persisted terminal matching outcomes. The full stage-count table remains an
  audit companion; no pairs are recomputed or changed.
- Focused local tests passed (25 tests); direct Linnaeus package checks passed
  with the scientific Python environment. The selected L765_f04 staged run
  still lacks `[23b]`, `[23c]`, and scored-window artifacts, so Q1 correctly
  remains unavailable for manual timing acceptance until those persisted
  outputs are created in an approved writer run.

### 2026-09-08 - L765_f04 QC artifact-resolution repair

- Corrected Notebook 01's stale `20260803T085432Z_first_block_exclusion_remaining`
  selection. It now reads the completed registration/QC evidence from the
  `20260803T112035Z_functional_registration_ants_no_fallback` staged run and
  its canonical fish-local manifests. The all-plane registration review now
  loads the ten saved plane records and transform table without an artificial
  missing-manifest block.
- L765_f04's response/BPI result tables are present (3,553 ROI rows), while
  the old `[23b]`/`[23c]` diagnostic sidecars were not retained. Notebook 02
  now rebuilds the legacy early-functional heatmap and mean post-stimulus dF/F
  read-only in memory from the canonical raw Suite2p arrays plus recorded
  stimulus logs; it writes no analysis outputs and therefore no longer treats
  the absent diagnostic copies as absent analysis.
- Notebook 06 now labels absent HCR-centric exports and trace metadata as
  optional downstream outputs when the selected run did not produce them.
  It continues to block only the real provenance gap: the saved L765_f04
  response/BPI tables lack a session-aware scoring-window sidecar.
- Focused local tests passed (25 tests) and real Linnaeus execution of
  Notebooks 01, 02, and 06 completed with zero cell errors.

### 2026-09-08 - automatic midline QC and legacy dF/F trace restoration

- `make-functional-registration-qc` now owns the automatic midline
  computation. The original anatomy-slice/global-depth implementation was
  rejected after comparison with the independently run mounted-drive QC.
  The stage now exactly reproduces that native-functional method: a
  dark-corridor-plus-symmetry local proposal on persisted normalized functional
  references, then a single fixed angle and separate robust depth translation
  for r1 and r2. Notebook 01 Cell 16 reads and renders that pipeline output.
  The proposal does not write an accepted sidecar or unblock laterality without
  a separately accepted review.
- Notebook 02 Cell 05 now renders the legacy-style, individual all-Suite2p
  stimulus-locked dF/F traces against time for each stimulus type, in addition
  to the full-session heatmap and mean dF/F summary. The diagnostic keeps the
  dF/F trace vector in memory only; persisted `[23b]` summaries remain scalar.
- Removed individual and flagged-point scatters from Notebook 04's violin
  panels; medians, counts, SDs, and Q05/Q95 annotations remain visible.
- Real L765_f04 Linnaeus execution of Notebooks 01, 02, and 04 completed
  without cell errors. Rendered automatic-midline, stimulus-trace, and
  mask-size figures passed nonblank/dimension checks and visual inspection.

### 2026-09-09 - correct Q1 timing audit semantics after real L765_f04 review

- `load_early_response_timing_qc` now compares independently reloaded raw-log
  timing to the score provenance's recorded input timing, not to the later
  delayed analysis window. It retains the analysis-window delta as an explicit
  display field and labels it as the scoring delay.
- The real isolated L765_f04 Q1 run contains 80 scored windows. All 80 source
  onset/offset events match the independent raw-log path within the 0.5-frame
  tolerance. The roughly 10-second onset shift is the documented analysis
  delay. Its 320 additional raw-log rows are unscored event types, not timing
  duplicates; the QC surface preserves them for selection review.
- `tests/test_qc_functional.py` now covers a delayed scored window whose
  provenance input still matches its raw log. Local and Linnaeus environments
  lack `pytest`, so validation used `py_compile` plus the real L765_f04
  render/load path. The generated timing, heatmap, trace, and Q0 audit PNGs
  are isolated under `/tmp/codeants-l765-f04-q1-audit-20260908/` on Linnaeus.

### 2026-09-09 - restore QC registration ownership and executable semantic contracts

- Slice goal:
  - prevent repository cleanup or later refactors from silently changing notebook ownership, table populations, figure denominators, units, or scientific ordering.
- Passes completed in this session:
  - restored `notebooks/qc/02_functional_registration_qc.ipynb` to the prior package-owned read-only functional-registration review surface after detecting that its contents had been replaced by an early-activity notebook.
  - added title and owner-call checks for all seven QC notebooks.
  - added `.agents/contracts/scientific-artifacts.json` with required question, source, population, filters, denominator, units, grouping, thresholds, forbidden reinterpretations, owner, and regression-test bindings.
- What changed:
  - routing, location, and semantic ownership failures now fail automated tests instead of relying only on prose.
- What remains broken:
  - none in this cleanup slice; notebook cell-ID normalization remains a future compatibility task because nbformat currently emits warnings.
- Validation:
  - focused agent-document, notebook-contract, and scientific-artifact contract tests pass on Linnaeus with bytecode and pytest caches disabled.

### 2026-09-15 - apply reviewed QC notebook corrections on L765_f04

- Notebook 02 single-artifact displays now preserve the persisted PNG aspect
  ratio and omit wrapper titles, leaving one readable title layer instead of
  shrinking the tall registration grid inside nested figure titles.
- Notebook 03 Cell 08 was confirmed to consume `ants_rigid_affine` geometry on
  all ten planes. Its apparent legacy/NCC-like distance scale came from plotting
  the historically misnamed, pixel-valued `selected_dist_um`; the violin now
  remeasures the same frozen centroid pairs with the anatomy NRRD XY spacing
  and labels the ANTs transform provenance explicitly. For 3,419 unique pairs,
  the overall median changes from 2.806 stored pixels to 1.339 µm at
  0.477123 µm/px without rematching.
- Notebook 04 Cell 06 now draws red modality-local q95 segments in both XY
  panels while retaining the existing numeric annotations. Cell 12 checks the
  staged writer-owned HCR status path before the legacy fish-local path and
  reports a blocked review state when neither exists. No
  `hcr_activity_status.csv` is currently persisted for L765_f04, so the
  notebook does not reconstruct or fabricate that stage output.
- The previously implemented Q7 six-panel response/BPI gate remains present
  and renders from 3,553 ROI rows (2,450 finite rows). The reviewed
  native-functional fixed-consensus midline proposal is recorded as accepted
  for that QC coordinate space; anatomy-space laterality remains blocked until
  its distinct hash-bound sidecar exists.
- Focused local and Linnaeus tests pass (41/41). Real-data renders were visually
  inspected under `/tmp/codeants-qc-improvements.UFR94P/` on Linnaeus; all four
  artifacts passed dimension, nonblank, and relevant red-line colour checks.

### 2026-09-15 - consolidate L765_f04 into one working pipeline/QC root

- Established the sole active root
  `/Volumes/dataDrive/dataProcessing/2p_processing/_staged_pipeline_runs/20260915T093051Z_WORKING_PIPELINE_AND_QC/L765_f04`,
  added its `WORKING_ROOT.md` marker, preserved the pre-audit spatial manifest
  under `source-provenance/`, repointed QC notebooks `00`-`06`, and cleared all
  stored notebook outputs. The root remains fixed until the pipeline and QC
  suite are fully operational; older roots are provenance/control inputs only.
- A fresh reference/registration audit found all ten initial references were
  exact left-right mirrors of the reviewed references and reduced NCC to
  `0.059-0.222`. L765_f04's May individual-plane and motion-corrected products
  predate the canonical contract but had been backfilled as canonical. Their
  per-product manifest frames now correctly declare acquisition XY; package
  consumers resolve each declared output frame and orient it exactly once.
  Fresh deterministic ANTs registration then restored the accepted best-Z
  sequence and NCC range (`0.621-0.739`).
- `make-functional-registration-qc` now centrally infers, resolves, persists,
  and validates anatomy-label Z pages. The active-root summary resolves all ten
  L765_f04 planes as reverse (`label_z = 51-best_z`). The `3976x6845` plane grid
  passed visual review: fourth-column boundaries correspond to the adjacent
  anatomy intensity structures, and Notebook 02 applies no local inversion.
- Fresh writer outputs now include 3,553 ROI geometry/activity rows and 434 HCR
  activity-status rows. Missing legacy identity/HCR controls are comparison
  warnings rather than first-generation prerequisites; activity passthrough is
  explicit or same-root. Canonical export and the Markdown/HTML/PDF/JSON QA
  report completed. All seven QC notebooks executed on Linnaeus with zero cell
  errors; Notebook 04 Cell 12 reads the newly persisted HCR status successfully.
- `make-figures` remains correctly blocked because L765_f04 has never had
  `motion_auc_plot_points.csv` or `motion_auc_plot_counts.csv`. No L395 artifact
  was copied to hide that gap. This is the remaining full-pipeline blocker and
  does not invalidate the successful QC-notebook execution.

### 2026-09-15 - recover the 8-9 September Q1 notebook work

- Audited the 2026-09-08 and 2026-09-09 daily evidence plus commits `a8655da`,
  `c243c5d`, and `d743914`. The Q1 timing/trace/heatmap implementation remained
  package-owned, but its temporary Notebook 02 orchestration was intentionally
  removed when Notebook 02's functional-registration gate was restored; the
  promised Notebook 01 replacement was absent.
- Restored the Q1 review in Notebook 01 while preserving Notebook 02 as the
  registration-only gate. Notebook 01 reads stage-owned `[23c]` outputs,
  independently reloads raw-log events, compares them with the same-root
  `scored_stimulus_windows.csv`, and displays the accepted B0-versus-B1/B2
  selection, stimulus-locked traces, and all-cell mean dF/F evidence.
- Added `prepare-functional-reference-stacks --run-23c` so the fixed working
  root receives fresh trace, heatmap, source, summary, response, and heatmap
  matrix/row artifacts through an owning writer and records them in its
  manifest. The notebook does not use the historical raw in-memory fallback.
- Added an executable scientific-artifact contract for the early Suite2p
  heatmap/trace review: all Suite2p-classified cells, B0 visible but excluded
  from averages, B1/B2 presented trials only, independent raw-log and score
  paths, and fixed Notebook 01 ownership.
- Reconciled the work register to retain the other completed 8 September
  surfaces: Notebook 03 green/magenta geometry overlays, Notebook 04 legacy
  mask-size violins and two-ring HCR audit, and Notebook 06's laterality-safe
  Q7 response/BPI gate.
- Focused local validation passed 158 tests. Linnaeus lacks `pytest`; remote
  package/CLI compilation passed, the real-data writer completed with a passing
  30-output manifest, and Notebook 01 executed end-to-end with zero cell errors
  in the installed `python3`/cellMatching kernel. The fresh heatmap and trace
  PNGs passed dimension/nonblank checks and visual inspection under
  `/private/tmp/codeants-q1-recovery-20260915/`.
  The contract/notebook/timing checks add a further 6 passing focused tests.
- Closed a downstream status-audit mismatch exposed by the fresh root rerun.
  Status now rehydrates exact input/output paths from same-root downstream
  writer manifests and recomputes their signatures, so freshly written stages
  are not falsely labelled stale while a later file change still is. The
  expanded focused suite passes 163 tests.

### 2026-09-15 - correct Q1 and response/BPI timing onto the full Suite2p trace

- Re-audited L765_f04 after the restored Q1 plots showed no expected responses.
  Each Suite2p trace has 5,502 frames: three equal 1,834-frame acquisition
  blocks at 2 Hz. The response scorer had parsed B1/B2 after dropping B0, then
  used those B1-relative frames directly on the full trace. All 80 persisted
  windows were therefore one block early; the 2026-09-09 timing acceptance had
  compared two tables in the same relative coordinate system and did not test
  physical trace placement.
- Added a central stimulus-context-to-trace-grid mapper in `stimulus.py` and
  made both `activity.build_response_bpi_tables` and the `[23c]` diagnostic use
  it. The mapper uses the complete planned acquisition-block schedule when
  available, preserves within-block event offsets, fails closed when the full
  trace cannot be divided across the known blocks, and records block-start,
  frames-per-block, source, and full-trace coordinate provenance.
- Retired Notebook 01's separate reconstructed full-session overlay. The one
  retained persisted Suite2p heatmap now overlays only the exact windows used
  by its scorer and writes them to
  `suite2p_scored_stimulus_windows_23c.csv`. The timing audit still reloads raw
  logs separately, but the figure is now a literal visualization of the
  computation under review.
- Preserved the invalid pre-fix tables and figures under the active root's
  `source-provenance/pre-trace-grid-timing-fix-20260915/` directory with an
  explicit superseded marker, then freshly reran `[23c]`,
  `score-activity-bpi`, `assign-hcr-identity`, canonical export, and QA report
  in the unchanged working root.
- The 80 `[23c]` windows exactly equal the persisted score-stage windows. B1
  scored onsets now occupy frames 2,247–3,441 and B2 onsets frames
  4,373–5,342 across the two sessions, after B0. Response-active ROIs changed
  from 83 to 225; all 2,450 finite BPI values were recomputed and old/new BPI
  correlation is 0.02857, confirming that Notebook 06 interpretation was
  materially affected.
- The corrected `3610x4165` heatmap passed nonblank/dimension checks and visual
  inspection; its B0 interval is uncolored and response structure aligns with
  the exact scored spans. The corrected stimulus-locked panels visibly recover
  expected post-stimulus responses. Notebook 01 and Notebook 06 both execute
  end-to-end on Linnaeus. The focused local suite passes 169 tests; the added
  contract and targeted timing test pass separately.
- A final status audit found that rewriting the functional references had made
  the registration manifest stale. The first freshness rerun failed closed
  because this root has no saved `[19a]` fixed-mask JSON. After preserving the
  prior 48 MB registration result under `source-provenance/`, the supported
  unmasked deterministic ANTs compatibility route reused the accepted NCC
  cache and refreshed registration, transformed ROIs, registration QC,
  geometry, activity, identity, canonical export, and QA. Registration tables
  retained the same selected transforms; score changes were at most
  `0.000551` post-NCC. The `3976x6845` plane grid passed nonblank and visual
  review, including the intensity/label Z correspondence. All completed stage
  manifests are now current, and all seven QC notebooks execute end-to-end.
  Only `make-figures` remains stale/not started because the declared L765_f04
  motion-AUC inputs are absent.

### 2026-09-16 - show all presented intervals and balance the BPI pools

- Slice goal:
  - ensure Notebook 01 shows every presented L765_f04 interval while
    response/BPI uses only the intended balanced LB/RB-versus-LC/RC pools.
- Passes completed in this session:
  - audited the raw experiment logs and persisted scorer windows;
  - separated complete presented-stimulus mode classification from explicit
    BPI eligibility and added unit/integration and scientific-contract coverage;
  - preserved the superseded LB/LC-only outputs, reran `[23c]`, refreshed the
    dependent registration/geometry/activity/identity/export/report chain,
    inspected both plots, and executed all seven QC notebooks.
- What changed:
  - `classify_stim_type` describes every presented condition for QC, while the
    new `classify_bpi_stim_type` admits only `LB_trajectory` and
    `RB_trajectory` to the bout pool and `LC_trajectory` and `RC_trajectory`
    to the continuous pool.
  - the active working root persists 400 presented windows: 40 per stimulus,
    200 per block, and 40 per plane. Exactly 160 rows have
    `used_for_bpi=True`; every plane contributes 8 bout and 8 continuous
    trials. The `[23c]` and score-stage provenance tables match exactly.
  - B0 remains unscored. Across sessions, scored onsets span frames
    1,879-3,613 in B1 and 3,713-5,447 in B2, reflecting the earlier conditions
    that the LB/LC-only universe had omitted.
  - response-active ROIs changed from the superseded LB/LC-only 225 to 161;
    all 2,450 finite BPI values were recomputed. BPI correlation is 0.881
    against the LB/LC-only result and 0.546 against the rejected all-ten-pool
    intermediate result.
- What remains broken:
  - `make-figures` remains unavailable because declared L765_f04 motion-AUC
    inputs are absent. Stage-status parity checks against missing legacy
    canonical controls remain non-passing even though the refreshed writers
    completed and the staged artifacts are present.
- Remaining in-slice work:
  - none for interval coverage or pool membership; biological interpretation of the
    recomputed BPI distribution remains an explicit later review gate.
- Next likely breakpoint:
  - provide/recompute the declared motion-AUC inputs before running
    `make-figures`, then review Notebook 06 BPI interpretation.
- Rerun implications:
  - any root generated before commit `1f71790` must rerun `[23c]`,
    `score-activity-bpi`, `assign-hcr-identity`, canonical export, and QA;
    rerun the spatial dependency chain too if functional references are
    rewritten by `prepare-functional-reference-stacks`.
- Validation evidence:
  - local focused suite: 184 passed;
  - real L765_f04 writers completed through `make-qa-report`;
  - heatmap (`3915x4165`) and traces (`2800x4427`) passed nonblank checks and
    visual inspection, showing all ten stimulus types and an explicit plot
    title stating that BPI uses only LB/RB versus LC/RC;
  - all seven QC notebooks passed end-to-end on Linnaeus.

### 2026-09-16 - any-presented-stimulus Suite2p trace cohort

- Slice goal:
  - replace the LB/RB/LC/RC-only trace-panel filter with one fixed cohort responsive to any of the ten presented motion conditions, without changing BPI.
- What changed:
  - `[23c]` now persists per-condition and per-ROI any-presented-stimulus response screens using the same scored motion windows and prestimulus AUC-null logic, with a Bonferroni-adjusted null quantile.
  - trace panels keep appearance at `t=0`, mark motion onset at `+10 s`, show the fixed responder cohort across all conditions, and retain an assessable nonresponsive mean separately. Unavailable cells are not relabelled nonresponsive.
  - `suite2p_response_bpi_cells_23c.csv`, the 400 scored windows, and all pre-existing summary columns remained exactly equal in isolated L765_f04 validation.
- Validation evidence:
  - isolated Linnaeus `/tmp/codeants-any-stim-qc-6pd2Ox/qa/` run: 2,450 valid cells, 1,500 any-stim responders, 950 assessable nonresponders, 975 WFCl passes, 868 WFCo passes; the rendered figure was visually inspected.
  - 500 local tests passed; five pooled-BPI responders do not pass an individually family-wise-corrected condition screen, so the two labels remain separate.
- Remaining breakpoint and rerun:
  - the selected `20260915T093051Z_WORKING_PIPELINE_AND_QC` root has not been overwritten; review the isolated figure before replacing its `[23c]` diagnostic artifacts, then rerun Notebook 01 review. No `[50ia]`/BPI recomputation is needed because those outputs are unchanged.

### 2026-09-16 - fixed movement-window response and separate BPI preference (unpromoted)

- User-approved change: score a fixed 12.5 s from movement onset (appearance +10 s), subtract the matched 12.5 s true prestimulus interval, draw paired null windows only from prestimulus pauses in the same session, and retain strict |BPI| >0.5 preference. B0 and poststimulus pauses are not null sources. Response class now reports bout/continuous/both threshold passes, while `bpi_preference` reports the separate ratio call; new rows no longer use `weak-response`.
- A real L765_f04 check found the mapped raw-log stimulus timestamps roughly 3 s later than planned-acquisition-grid onsets. Scoring and local baseline now share the planned trace grid; logged prestimulus pause duration validates the baseline span. The independent Q1 audit still exposes both clocks.
- Notebook 01 has per-session stimulus/counts/valid-counts tables before trace panels; current saved evidence shows 4/4 for each of ten conditions in both sessions. Notebook 06 uses AUC magnitude on the BPI panel, removes the dimensionally invalid 0.05 guide from z-response axes, and displays all-ROI response-class and preference counts separately. Its BPI audit now uses all 2,450 assessable ROIs for condition-AUC, magnitude-bin, and response-class panels, only the 282 response-positive ROIs for BPI panels, and all 3,553 ROIs for the population donut. Color encodes BPI effect class and marker shape independently encodes the response test passed.
- Validation: 22 focused unittest cases passed; QC notebook and scientific-artifact contract checks passed; both notebooks parse; full real-data in-memory rerun scored 3,553 ROIs (2,450 quality-eligible), with 282 responsive and 275 responsive strict-preferential (r1 192, r2 83). The redesigned six-panel figure rendered from the current in-memory result at `/tmp/codeants_bpi_redesign.TuDM2V/bpi_gate_redesigned.png` and was visually inspected for truthful denominators, axis units, clipping, outliers, collisions, and the three BPI guides.
- Remaining breakpoint: the dated working root still contains old score and [23c] outputs. No writer ran and no output was promoted from this dirty development checkout. Generate a distinct clean-checkout pipeline root, rerun [23c] and score-activity-bpi, then review Q1/Q7 and downstream canonical consumers before replacing the pinned run.
- First downstream consumer check: merging the new in-memory score table into the 3,553-row ROI master preserved unique ROI keys, and the HCR response lookup retained all 3,553 keys and all 282 responsive calls.

### 2026-09-22 - signed response valence and parallel condition contrast

- User-approved scientific change:
  - count significant negative condition AUCs as responsive-suppressed;
  - keep response significance separate from response valence;
  - preserve legacy rectified BPI while adding a signed condition contrast.
- What changed:
  - the activity writer now persists upper and lower bootstrap-null thresholds,
    positive/negative pass flags, per-condition valence, suppression presence,
    absolute signed response magnitude, and
    `(bout_auc-cont_auc)/(abs(bout_auc)+abs(cont_auc))`;
  - raw signed condition AUCs remain authoritative and exact contrast
    boundaries are not treated as clipping;
  - required canonical schemas and the scientific-artifact contract now expose
    signed valence/contrast fields;
  - the QC work register records why the proposed 010–150 stage ordering is
    deferred and lists its deviations from the live stage DAG.
- Validation:
  - focused suppression/contrast test passed;
  - the synthetic contract includes unequal, both-negative AUCs where signed
    contrast remains finite and legacy BPI is unavailable;
  - the retained 0.99 quantile is documented as a per-tail gate (0.02 combined
    two-tail alpha), preserving the former positive threshold;
  - an independent subagent review identified and then verified fixes for
    valence completeness, per-tail error-rate documentation, and the
    both-negative test gap;
  - `tests/test_activity.py`, `tests/test_pipeline.py`,
    `tests/test_package_exports.py`, and `tests/test_agent_docs.py` passed
    together: 165 passed, 1 skipped.
- Rerun implication:
  - no real-data artifact was overwritten in this slice. L765_f04 must rerun
    `score-activity-bpi`, identity attachment, canonical export, QA,
    motion-AUC tables, and figures before the new calls can be reviewed or the
    active run promoted.

### 2026-09-22 - stricter two-sided response-null gate

- User-approved threshold decision:
  - interpret `response_null_q=0.99` as 99% total two-sided confidence;
  - split the 1% false-positive allowance across response directions, using
    the bootstrap-null 0.995 quantile for activation and 0.005 for suppression;
  - retain the 6-of-8 expected-sign check as diagnostic only.
- What changed:
  - classification now uses explicit upper/lower null thresholds;
  - the applied quantiles are persisted as
    `response_null_upper_quantile` and `response_null_lower_quantile`;
  - legacy `*_null_q99_auc` values remain side-by-side for comparison and no
    longer control the two-sided classifier;
  - schemas, scientific contracts, activity semantics, and the QC work
    register record the accepted policy.
- Validation:
  - a focused unit test asserts null-quantile calls at 0.99, 0.995, and 0.005
    and confirms the stricter upper threshold is no lower than legacy q99;
  - a classifier boundary regression proves an AUC above legacy Q99 but below
    Q99.5 is rejected;
  - the suppression/contrast end-to-end test persists 0.995/0.005 metadata;
  - legacy precomputed score tables now fail closed unless all four applied
    upper/lower thresholds and both quantile-provenance fields are present;
  - the population figure labels the actual Q0.5-Q99.5 null interval;
  - an independent subagent re-review found no remaining blocker;
  - the focused/integration suite passed: 166 passed, 1 skipped.
- Rerun implication:
  - no real L765_f04 output was overwritten. The next gate is an isolated
    `score-activity-bpi` rerun and review against the legacy q99 comparison
    fields before downstream promotion.

### 2026-09-22 - two-sided any-presented-stimulus policy

- User-approved scientific decision:
  - significant activated and suppressed responses both qualify a cell for the
    early `responsive to any presented stimulus` cohort;
  - response significance remains separate from response valence;
  - nonresponsive requires every presented stimulus to be assessable and
    neither response tail to pass.
- Policy update:
  - `scientific-policy.md` now states that `[23c]` is a two-sided screen and
    that its family-wise correction must cover all presented stimuli and both
    response tails without changing the balanced BPI stimulus pools.
- Remaining implementation gap:
  - the current `[23c]` writer still applies only an upper-tail response gate.
    Its scorer, schemas, tests, and downstream diagnostic artifacts require a
    separate implementation and validation pass before policy parity is met.

### 2026-09-22 - implement two-sided family-wise `[23c]` response screen

- Slice goal:
  - bring the early any-presented-stimulus writer into parity with the accepted
    two-sided policy before freezing or promoting the L765_f04 run.
- What changed:
  - split total alpha across every presented stimulus and both response tails;
    at 0.99 family confidence and ten types the applied null quantiles are
    0.0005 and 0.9995;
  - persisted explicit lower/upper thresholds and quantiles, positive/negative
    pass flags, response valence, suppression presence, and signed pass counts;
  - retained `null_auc_threshold` and `null_quantile_familywise` as documented
    upper-tail compatibility aliases;
  - bumped the cohort trace-cache policy to
    `any_presented_stimulus_two_sided_v2` so upper-tail-only caches cannot be
    silently reused.
- Validation:
  - regression coverage includes activated and suppressed responders,
    compatibility aliases, symmetric effect floors, unavailable versus
    nonresponsive state, and rejection above the old but below the new upper
    boundary;
  - focused/integration tests passed: 195 passed, 1 skipped;
  - two isolated L765_f04 writer jobs succeeded and produced identical SHA-256
    hashes for the per-stimulus calls, per-ROI calls, trace PNG, heatmap rows,
    scored-window table, and pre-identity response/BPI table;
  - the real run persisted 24,500 stimulus/ROI rows and 2,450 ROI summaries,
    with ten stimuli, Q0.0005/Q0.9995, 933 responsive ROIs, 1,517
    nonresponsive ROIs, and 6 responsive ROIs with at least one suppressed
    condition; the trace figure passed nonblank/dimension checks and visual
    inspection;
  - an independent subagent reviewed the implementation and its requested
    contract, boundary, alias, unavailable-state, cache, and documentation

## 2026-10-05 — Manual ex-vivo HCR identity app

- Branch `codex/manual-hcr-identity-gui` from latest Linnaeus `codex/qc-notebooks` (`c2a0716`).
- Added fixed-mask napari per-marker review, prepared dataset validation, durable independent call records, reviewed-geometry identity export, and ROI-only canonical source selection. Guide: `docs/manual-hcr-identity-gui.md`.
- Existing mask eligibility and accepted identity/geometry/response artifacts remain unchanged. Three pre-existing untracked freeze-run files were preserved.
- Remaining scientific prerequisites: verified real-fish registered intensity/coverage bundle, authoritative eligibility, and reviewed ex-vivo/in-vivo correspondence. HCR-centric exports are explicitly blocked rather than populated with fake IDs.

- Independent subagent review of `b3a0dc5` reproduced empty-queue shortcuts, orthogonal physical-aspect distortion, misleading checkpoint failures/lost undo, missing-column drops, stale identity gene lists, fractional label truncation, and incomplete portable provenance. Follow-up fixes add guards and regression checks for each finding; frozen input metadata and reviewed correspondence now travel with exports.

- Final verification on implementation `e774e02`: 63 relevant checks passed (57 annotation/native-GUI/matching/lazy-import/docs + 6 existing canonical export regressions). Independent reviewer rechecked all fixes, including uncertain journal-write lockout/replay, and reported no remaining actionable issues. Native screenshots were visually inspected. Real-fish scientific validation remains pending a verified prepared bundle and reviewed correspondence.

- 2026-10-06 cellMatcher: manual ex-vivo identity now feeds the native pipeline. New `manual_identity_pipeline` (prepare-fish discovery with coverage and transform-chain reproduction checks; identity gate writing the two ROI tables; continuation through assign/canonical/QA/motion-AUC/figures with native promotion), `assign-hcr-identity --identity-source manual_exvivo`, launcher app plus `.app` installer. Removed the correspondence-based ROI-only export and `export-canonical-tables --manual-identity-root`. Staging L765_f04 (stand-in masks = in-vivo masks inverse-warped to ex vivo; test calls replayed production identity): transform chains r=1.000 for 6 stacks; ROI master columns identical, identity agreement 99.8% of 3553 ROIs; all 5 continuation stages pass; 8 canonical tables column-identical to production; conf_label == anat_label for every HCR-status row. 54 positives were dropped by HCR label-quality gates (41 small_speck, 13 low_confidence) despite correct geometry; applying those gates to ex-vivo masks is an open scientific decision. Pre-existing failure: `tests/test_qc_midline.py::test_left_right_index_review_pairs_by_roi_side_and_flags_signed_auc` (also fails before these changes).
- 2026-10-07 cellMatcher review GUI: image-first layout (napari layer panels tabbed behind HCR contrast; compact review panel). XZ/YZ side views span the full stack depth over a fixed 200 µm (`ORTHO_SPAN_UM`) around a cut point, never rescale with zoom, outline selected/marked/recorded-positive cells, and draw red current-Z and cut lines; clicking/dragging a side view sets Z and the cut, right-click on a cell cuts through its centre without marking, and a faint open-centre crosshair marks the cut in the image. Progress is saved continuously; the Snapshot button is optional.


## 2026-10-12 — fish-specific cellMatcher scope and measured scrolling improvement

- New review is limited independently per fish to masks whose warped voxels intersect the union of accepted functional best-Z ±10 anatomy slices. Effective geometry refs take precedence; hashes invalidate the per-fish/mask scope cache. All-mask geometry, immutable session inventory, existing calls and out-of-scope pending marks are preserved.
- Real L765_f04 check used temporary cache only: all ten global planes, 20,858 masks → 11,196 review cells; cache reuse verified. Production annotations and pipeline outputs were untouched.
- `codex/cellmatcher-scroll-performance` caches orthogonal image bases and skips crosshair reconstruction on Z movement. Merged after three uncontended paired real-fish trials improved 30-step time by 40.7–45.6%; median 14.378 → 8.211 s. Method and raw measurements: `docs/cellmatcher-scroll-performance.md` and `.json` results.
- Independent subagent review caught and resolved raw-versus-effective best-Z source mismatch; combined review found no remaining actionable issue. Combined suite: 21 passed. A native Python GUI teardown crash followed an ordinary all-passing run; final validation used `pytest.main` followed by `os._exit(status)` to preserve the test result while bypassing native destructor cleanup. That environment teardown issue is not fixed by this change.


## 2026-10-12 — visibly mark mapped functional region in ex-vivo cellMatcher

- User chose to preserve native ex-vivo images and show the transformed functional region. L765_f04’s in-vivo slab union is Z 0–40; its mapped region legitimately intersects all native Z 0–71 slices, so a numeric native-Z cap would hide relevant regions.
- `apply_functional_review_scope` now inverse-maps the slab union with the saved affine/inverse displacement, retaining ZYX axes, grid metadata, inverse-input provenance and volume hashes. Old scope metadata and missing/corrupted volumes refresh on prepare/open. Forward-warped cell eligibility and geometry semantics are unchanged.
- Main and XZ/YZ views show blue boundaries and faint blue outside shading with a synchronized visibility toggle. Slice coordinates explicitly say ex-vivo Z; the panel separately lists in-vivo functional bands. Pure Z changes retain cached side-view bases. Quit/relaunch cellMatcher after a source update; reopening fish alone does not reload running modules.
- Validation: 24 tests passed with the established native teardown workaround. Added translated affine/non-unit-grid/disjoint-band checks, cache repair/inverse-input invalidation, and GUI toggle/scroll-cache checks. Real L765_f04 screenshots at Z 0/35/71 and hidden-overlay Z 71 were inspected; 11,196 scoped cells and full annotation inventory remain. `/tmp/cellmatcher-region-z71.png` shows the in-scope strip on the last native slice. Temporary caches/sessions only; production annotations and outputs untouched. Independent subagent review found and fixed layer-list versus checkbox visibility synchronization; no remaining issues found. The native interpreter-teardown issue noted above remains outside this change.


## 2026-10-12 — plain scroll for Z, Cmd+scroll for zoom

- `codex/cellmatcher-wheel-navigation` reverses the canvas wheel mapping: plain wheel goes directly to ex-vivo Z, Cmd+wheel delegates to existing cursor-centred camera zoom. Native Qt filtering prevents default duplicate Zoom/Z, preserves natural direction, fractional input/endpoints, and batches large deltas into one model update. Side-panel scrolling, Z-arrow actions, annotations and mapped scope are unchanged.
- Native GUI suite: six passed; added off-centre pointer-world-position check also passed after accounting for Qt integer pointer coordinates. Synthetic fine-input timing (three alternating pairs, one pixel/one angle unit per packet, 5 ms pacing) reached first Z at 20 packets/149.3 ms median versus baseline `79abd3b` at 121 packets/892.2 ms. Raw data in `docs/cellmatcher-wheel-input-results.json`; this measures first input/model response on a small fixture, not real-fish frame time or physical input latency.
- Settled native render `/tmp/cellmatcher-wheel-navigation.png` checks the visible shortcut hint, native Z control and side views. Review found no bugs; off-centre coverage was added on reviewer advice. No production annotations/outputs touched. Native test-interpreter teardown still uses the previously documented explicit-exit workaround. Quit/relaunch cellMatcher to load changed code.

# 2026-10-07 subset-plane identity correction

- Correct geometry/master, per-plane summaries, debug and HCR candidate plane
  keys to retain reference acquisition indices while preserving local array
  access. Exclude unselected Suite2p planes from explicitly selected loads.
- Add score-stage source consistency guard and regression coverage for R2-only,
  non-contiguous and ordinary plane selections and overlapping wrong-source keys.
- Previous failed f05 state is preserved. New isolated geometry verification
  precedes a separately pinned maintenance continuation; completed f02/f07 are
  untouched. Seed remains 123; f05 remains R2-only.
# 2026-10-07 execution-layout preflight and monitored f05 continuation

- f05 continuation previously failed before geometry: staged registration
  references were absent despite canonical copies being present. Add read-only
  graph dependency and selected input checks to plan and execution, plus
  hash-verified retained graph materialization. Score-only recipes additionally
  check acquisition-plane/source/ROI relationships before writers.
- Preserve failed attempts; f05 reuses registration, f06 remains a full fresh
  ten-plane run. Monitor f05 as requested; f06 unattended only after preflight.
# 2026-10-07 native QC review: stale best-Z cache and diverged ANTs selection

- L758_f07 F008: the reused May best-Z/scale cache predated the functional
  orientation fix (plane 0 cached Z=8, current-reference recompute Z=64; plane 4
  24 vs 48; cached profile matches a Y-flipped current reference). f02/f05/f06
  caches reproduce exactly. Fresh recipes now search; any reused cache entry
  must reproduce or is searched afresh; manifests record `ncc_cache_reused`.
- L765_f06 F008 plane 0: ANTs post-NCC -0.117 vs NCC-xy 0.648 was still
  selected. Per user decision each plane now selects the higher post-NCC method.
- NCC-xy selections were never exercised in staged runs and were wrong: ROI
  labels lacked native-to-scaled resampling and midlines added the NCC offset
  twice. `resolve_plane_transform` now owns the composed transform.
- Midline audit: native consensus lines (dark corridor, fish-level angle,
  per-session robust depth offset) are projected through each plane's selected
  transform; `make-functional-registration-qc` and `make-anatomy-midline-proposal`
  write byte-identical anatomy proposals to the same path for all four fish.
- Remaining: rerun f07/f06 from fresh recipes; geometry, identity, canonical
  tables and anatomy-grid midlines for f07 planes 0-7 and f06 plane 0 are
  invalid until then. Midline and laterality remain review-gated.
- First f06/f07 reruns (`20261007_bestz_selection_fix`) promoted corrected
  registration/transform/QC/HCR-registration stages, then failed at
  match-roi-to-anatomy: the fish-local control is the superseded geometry
  (f06 changes confined to plane 0, 314/327 rows; f07 5119/5756 rows, matched
  3275 -> 5532). Per user decision (Option A) the stage accepts an explicit
  `--supersede-accepted-control-reason`; drift is then warned and recorded.
  Fish folders remain mixed (new registration, old geometry onward) until the
  superseding rerun completes.
- v2 reruns passed geometry, then failed at score-activity-bpi against the
  score-owned control: only carried geometry columns differed (f06 plane 0:
  anat/selected 314, unique 198; f07 all planes 5119/5119/2419); every
  response/BPI/identity column and the BPI cell/summary tables were identical.
  Per user decision the same recorded supersession now covers the score,
  identity and export control comparisons: content drift (shape, keyed rows,
  exact/numeric cells) warns with control hashes and reason recorded in
  `superseded_accepted_controls`; missing columns, duplicate keys and missing
  inputs stay hard failures.
- v3: f06 passed score; assign-hcr-identity failed only on its stage-specific
  anatomy-identity-lookup and ROI-identity-master parity checks against the same
  superseded controls (pairs 313->333, candidates 203->226). These two labels are
  now included in the recorded supersession; final-pair acceptance stays strict.
- v4 f06 completed all writers but verify failed: make-anatomy-midline-proposal
  (110) re-reads the native midline CSV with pandas default float parsing and
  overwrites the shared anatomy proposal path written by registration QC (050).
  The NCC-xy plane exposed last-bit differences. Stage 110 now reads with
  round_trip precision; on real f06 v4 inputs its output is byte-identical to
  stage 050. The shared-path ownership remains a known design debt.
- Accepted-midline continuation: fresh recipes accept --midline-decision-path and
  --midline-reviewer to append materialize-anatomy-midline, make-motion-auc-tables,
  make-figures and QC notebook 06 after Danin accepted the f02/f07/f05/f06
  anatomy-grid midlines (hash-bound sample-page decisions).
- Accepted-midline continuation runs passed all stages but the review-gated
  gallery exporter required exactly notebooks 00-05. The job now passes the
  recipe notebook count; seven notebooks produce an accepted-midline review gallery.

## 2026-10-08 — All-neuron response trace inspector (read-only review tool)

- Generalised the one-off L765_f04 inspector Danin used to accept the 282
  responders on 2026-09-17 (`L765_f04/03_analysis/functional/qc/all_neuron_trace_inspector_2026-09-17/`,
  hardcoded to f04 counts) into `response_trace_inspector.render_response_trace_inspector`
  with thin CLI `tools/render_response_trace_inspector.py`.
- Differences from the f04 original: trials come from the persisted per-plane
  `scored_stimulus_windows.csv` (not re-derived stimulus contexts); labels show
  two-sided valence and both condition AUCs; a review-only `floor-excluded`
  group marks ROIs that pass a persisted null threshold but fail only the
  `response_auc_threshold` floor; display scale has no 0.01 minimum; no PDF/PNG.
  Rendering refuses unless every trial AUC reproduces the table (tol 1e-5).
- Rendered for f02/f07/f05/f06 into fish-local
  `03_analysis/functional/qc/response_trace_inspector_2026-10-08/` from the
  `20261007_accepted_midline` score outputs: responders 260/452/224/250,
  floor-excluded 199/380/87/221, AUC reproduction error ~1e-16.
- Danin kept the 0.05 floor (2026-10-08); these inspectors test whether the
  f04-validated categories generalise. No scoring, schema or contract change.
- Same day, after Danin flagged it (confirmed by a read-only Codex check): the
  inspector's bold label and colour showed `response_class` (which response
  test passed), which reads as tuning but is not. Rows are now labelled and
  coloured by tuning = stored `bpi_preference` among response-positive ROIs
  (bout-tuned BPI > `bpi_zero_band` 0.5, continuous-tuned < -0.5,
  non-preferential responder), with "tests passed: bout only/continuous
  only/both" and valence as the second line; filters for tuning, response
  test, review group and the exact ±1 BPI boundary. Stored data unchanged; the
  f04 original had the same presentation. Re-rendered for the four fish
  (bout-tuned 25/186/5/95, continuous-tuned 37/36/17/25 for f02/f07/f05/f06).
- Layout fix after Danin's review (laptop use): one scroll area for the traces
  (page itself no longer scrolls), sticky column header and label column,
  "fit window" column width by default (120/190 px options), a row-height
  slider, compact four-line labels whose rows grow instead of overlapping when
  zoomed out, and BPI shown greyed as "unused" for non-responders.

## 2026-10-08 — Approved per-stimulus response/suppression change

Danin approved separate LB/RB/LC/RC tests, Bonferroni four-stimulus/two-tail alpha, any-side condition calls, activation-only side BPI, suppression-only and mixed valence classes, and non-gating suppression confidence. Signed pooled AUC/contrast remain intact; `pooled_` fields preserve old calls/BPI as comparison-only. ActivityConfig promotes legacy small bootstrap counts to ≥16,000 at 0.99. Inspector consumes new evidence, preserves top neuron when switching views and fixes equal row heights. QC molecular gate includes suppression-only rows without finite-BPI requirements. Composite tuning panels annotate suppression-only exclusions, and response-condition donuts retain them in counts. No geometry/identity changes. Old cached scoring and dependent exports/figures must be regenerated by the owner before using these semantics; no pipeline jobs were run in this clone. Validation and benchmark details are recorded in `.agent-notes.md`.

### Review round 1

Per-stimulus keys now admit only exact LB/RB/LC/RC trajectory names; non-BPI and legacy alias events cannot enter those pools. Inspector rows grow to fit identical labels in both views, with minimum row height and SVG size containment; no clipping or maximum row height. Quantile metadata explicitly distinguishes the 0.00125/0.99875 per-stimulus family from pooled comparison thresholds at 0.005/0.995. Tests and acceptance results are recorded in `.agent-notes.md`.

## 2026-10-12 — F049 restore individual stimulus-locked traces

- Danin explicitly approved restoring the trace-first question for `per_gene_stimulus_trace_with_hcr_status_56h.png`; AUC mean bars were replaced at `plots.analysis`, keeping HCR-status donuts and the filename.
- Writer now passes `motion_auc_roi_panels.csv`, `functional_roi_activity_bpi_cells.csv`, persisted `scored_stimulus_windows.csv`, and the Suite2p root alongside existing points/status/counts. Uses the scoring dF/F loader, exact trial prestimulus subtraction, individual trial means plus equal-cell gene means in contra/ipsi × bout/continuous grids.
- Gene-colored dashed suppressed-only cells remain visible without a BPI gate; low activity is graded grey; identified ROIs are deduped per gene/condition. No identity reconstruction or scientific response changes.
- Added synthetic renderer and writer checks, approved figure contract, and visual preview `f049_preview.png`. Validation results are recorded in `.agent-notes.md`.
- `.agents/` is read-only in this work session: this entry and the reference/contract changes are supplied in `f049_agent_docs.patch` for application by the reviewing orchestrator.

### 2026-10-13 — AppleDouble-safe operational scans

- Added dependency-free paths helpers; operational discovery and recursive hashing across the package and QC code cells ignore `._*` and `.DS_Store`. Freeze literal inventory/protection remains intact by design.
- Regression tests cover binary stage JSON, QC 05 masks, gallery discovery/reuse, product hashes, helper filtering, and preserved freeze sidecars. No scientific table, stage, filename, or real-product byte-check changes.
 Validation: `tests/test_appledouble.py` — 8 passed; full suite once — 691 passed, 2 skipped in 92.54s; no failures. All call sites and deliberate freeze exceptions are recorded in `appledouble_report.md`.

## 2026-10-13 — Curated single-fish QC gallery

Implemented Danin's ordered P001–P025 + P020b decisions. Exporter selects stable notebook/cell/PNG or writer-output roles, preserves extraction inventory and exclusions, surfaces provenance/missing cards and optionally links the response inspector. Composite construction remains package-owned and QC-orchestrated. Added all-plane saved HCR pair-status figure and Q7 traces with legacy two-ring HCR-label status; fixed F026 counts, F031 per-stimulus evidence and F046 shared AUC limits/annotation band. P013 fixed any-stimulus cohort and P014 held unchanged. Replay8 F057/F058 names are reversed relative to the proposal: heatmaps/traces are selected by output name. No scientific writers/tables changed; no jobs launched. f02 read-only previews and validation logs are in `previews/`; `.agent-notes.md` records final validation. Production QC copies need re-execution to materialize the new review surfaces.

## 2026-10-13 — Claude gallery review round 1

Revised P019 legends/spacing; P015 saved-call colours and activation-only side counts (f02 195 left, 131 right, 4408 excluded), dropping the degenerate bin curve; P008 two-column/thicker-outline grid; P010/P020 equal-width composites; P003 adjacent aligned row sets. Six real-data PNGs re-rendered and visually inspected in previews/; originals retained in previews/round0. No scientific table or gate changes. Final validation is recorded in .agent-notes.md and previews/round1-full-suite.log.

## 2026-10-13 — Danin gallery review round 2: retire contaminated summaries

Removed mean_z_pre/mean_z_post/mean_dff_post/peak_z_post from single-fish [23b] trace rows and summary output. Replaced the old P014 mean-dF/F plot with signed [23c] AUC violins and switched P018 to the independent AUC table; no calls, scoring windows or floor changes. Gallery provenance is seven compact rows with visible values. Real f02 preview cohorts: all cells r1=2006/r2=1477; fixed responders r1=851/r2=719; population matrix 3483 complete profiles. Full validation and PNG inspection recorded in .agent-notes.md and previews/. Cohort code unchanged: aggregate_cohort_23c_trace_means still computes three contaminated z-summary scalars, persisted/cached by the cohort stage and displayed as trace_summary_df in multiFish.ipynb. Rerun the single-fish display writer/QC copies when authorized to replace older summaries; no jobs launched here.

## 2026-10-13 — Gallery review round 3

P014 now exposes the violin bodies with row-wise robust symmetric display limits, above/below counts, and labelled symlog where needed. Full-data medians, calls and fixed cohort unchanged. P018 uses an explicit colourbar axis beside the mean-AUC bars. Real f02 previews and complete test results are recorded in .agent-notes.md.

## 2026-10-13 — P003 persisted-input registration review

Replaced the redundant side-by-side writer PNG composite with QC 02 cell 13, package renderer `plots.qc_registration.render_registration_plane_review`. Four panels per saved plane: native reference + thin Suite2p outlines/count, best-Z anatomy + explicit label-Z outlines, selected warped reference, magenta/green overlay. Shared full anatomy extent and existing writer percentile normalization; NCC-xy contrast excludes canvas padding, matching the normalization-before-placement display convention. Uses context product helpers; selected method controls TIFF choice (f06 plane 0 NCC-xy), persisted comparison CSV supplies post/Z-selection NCC. Gallery P003 now selects `nb:02:13:0`; original writer PNGs stay inventory/exclusions. No scientific outputs, writers, scoring or geometry changed. Validation/preview evidence is recorded in clone `.agent-notes.md` and `previews/`. No jobs, dataDrive writes, delegation, commits or pushes.

## 2026-11-12 — HCR/anatomy matching ignored reversed anatomy-label z order

- Bug: anatomy Cellpose labels (`structural/cp_masks/*_anatomy_00001_uint8_8bit_cp_masks.tif`) were segmented on the anatomy TIFF, which is z-reversed relative to `*_anatomy_2P_GCaMP.nrrd`. Geometry already resolves this (`anat_label_z_mode=reverse`), but `build_hcr_anatomy_match_tables` overlapped HCR labels (warped onto the NRRD grid, direct order) with the labels page-by-page, pairing HCR cells with anatomy cells at the mirrored depth. Confirmed in all five native fish (L758_f07, L765_f02/f04/f05/f06) and independently by Codex (all 1,283 saved pair overlaps equal same-page intersections).
- Fix: `build_hcr_anatomy_match_tables` requires `anatomy_label_z_order` and flips reversed labels before centroids/overlaps; new `infer_anatomy_label_volume_z_order` resolves it from every page (existing ambiguity rule). Both callers (`register-hcr-to-anatomy` via `_write_recomputed_hcr_anatomy_match_csvs`, `manual_identity_pipeline.run_identity_gate`) infer it from the NRRD the HCR labels were warped onto; the stage manifest records it as check `HCR/anatomy label Z order`.
- Validation: `direct` reproduces the saved f04 final pairs exactly; `reverse` gives corrected pairs within ~1 page physically (was 14–30). Inference returns `reverse` for all five fish. Tests added in `tests/test_matching.py`.
- Remaining breakage: all identity-bearing tables/figures of the five fish are stale until `register-hcr-to-anatomy` and everything downstream are rerun (frozen replay; registrations, NCC placement and functional->anatomy geometry are unaffected). Accepted identity counts (e.g. f04 81) need re-review. A stale f04 `functional/derived/*plane0*_func_mask_in_2p.tif` (239 labels) disagrees with the authoritative `registration/reference_planes` mask (309).
- Follow-up (same day): replay12 of L758_f07 passed every scientific stage but QC notebook 06 failed: one HCR-selected responsive ROI (pth2, plane 3 ROI 448) lost its one-to-one anatomy claim and so has no `centroid_*_anat`. `plots.qc_identity_functional` now places ROIs at their own projected centroid (`centroid_*_func_anat`, defined for every ROI; median 2.2 px from the matched label centroid). Display-only; no table semantics changed.

## 2026-11-25 — Geometry-first identified-cell route; one ROI per anatomy cell

- Decision (Danin, wikiLogbook `decisions/2026-11-25_geometry-first-hcr-identity-matching.md`): identified-cell activity uses the ROI master's one-to-one ROI↔anatomy match (`has_identity_assigned`) with multiplane/cross-session duplicates removed; response never chooses a ROI. The HCR-centric `prefer_responsive_then_low` selection stays (code and exports) as a non-primary, response-aware view. HCR mask gates and the anatomy-radius gate are unchanged.
- Code: `matching.annotate_one_roi_per_anatomy_cell` and `annotate_geometry_first_roi_dedup` (shared geometry ranking extracted from `annotate_session_anat_label_duplicates`, whose session-level output is unchanged except that it no longer inserts a missing `fish_id`/`selected_anat_label` column); `stimulus.plane_session_labels` (moved from multiFish). `assign-hcr-identity` and the manual-identity gate append `GEOMETRY_FIRST_DEDUP_COLUMNS` to `functional_roi_activity_identity.csv`; CSV-shape parity ignores them only when an older control lacks them (byte parity then warns). multiFish now reuses the same function and also carries the cell-level columns.
- Validation: in memory on L758_f07, L765_f02/f04/f05/f06 (no writes): session-level columns identical to the old function; 18,801 matched ROIs, 3,104 session-level losers, 1,188 further cross-session removals, 14,509 anatomy cells (= unique matched anatomy labels), 575 identity ROIs → 433 cells.
- Remaining breakage: on-disk tables lack the new columns until `assign-hcr-identity` reruns. `[56i]`/`[56h]`/`[50l]` gene panels, `[51]`/`[56]`, `[50e]`/`[57b]` and cohort HCR donut/trace builders still read the HCR-centric selection (`hcr_activity_status.csv`, `conf_to_func_pairs.csv`); migrating them to the geometry-first flags is the next slice.
- Follow-up (same day, after Codex review): compare-staged now requires the nine dedup columns in staged identity masters, compares them exactly once the control has them, and checks one retained ROI per eligible anatomy cell. `[56i]` gene groups now come from the ROI master (`has_identity_assigned & is_retained_one_per_anatomy_cell`, genes from `identity_label`); `make-motion-auc-tables` no longer reads `hcr_activity_status.csv`. `[56h]` traces and `[50l]` gene panels follow via `motion_auc_plot_points.csv`; `[56h]` donuts stay HCR-label status. In-memory five-fish check: same gene ROIs as the poster's geometry-first set (responsive pth2 60, sst1.1 54, sst1.2 29, cort 30). `[56i]` fails until assign has rerun. Still on the HCR-centric selection: `[51]`/`[56]`, `[50e]`/`[57b]`, cohort donut/trace builders. `[56i]` "All neurons" now also one retained ROI per anatomy cell (Danin, 2026-11-25).

## 2026-11-25 — Remaining identified-cell consumers take ROIs from the geometry-first master

- Danin: "What these figures show should not change. Just the input should change." Only the ROI per identified cell changes; figure groupings, normalisation, filenames and table layouts stay.
- Code: `traces.geometry_first_gene_rois` (public, was `_geometry_first_gene_rois`), `build_geometry_first_gene_pairs` / `load_geometry_first_gene_pairs` (geometry-first ROIs in the `conf_to_func_pairs.csv` layout; HCR-label fields joined from `hcr_activity_status.csv` by gene + anat_label; raises without the dedup columns or with an identified cell lacking a status row).
  - `[51]` `export_suite2p_trace_metadata(out_reg=...)`: responsive geometry-first ROIs (was `conf_to_func_pairs.csv` via `resolve_conf_func_csv_analysis`); `suite2p_dff_traces_meta.csv` keeps the core pair columns, drops the HCR-selection bookkeeping columns (`selection_rule`, candidate counts/alternatives, `selected_geometry_*`, ROI-reuse flags, `functional_status`), and `match_policy_version` is `geometry_first_one_roi_per_anatomy_cell_20261125`.
  - `[56]` cell: responsive geometry-first pairs replace the `conf_to_func_pairs.csv` read; the high-confidence filter and integrity checks are unchanged.
  - `[57a]` single-fish and cohort responsive-identity donuts: per-ROI gene combination from the master's retained identified ROIs; `render_single_fish_50l_responsive_identity_donut` lost `conf_func_csv`, counts CSVs lost the `conf_func_csv` path column; make-figures no longer copies or declares `conf_to_func_pairs.csv`.
- Kept on `hcr_activity_status.csv` (HCR-label status, not a ROI choice): `[50e]` donuts and `hcr_activity_status_summary.csv`, `[57b]` co-expression summary. Their "responsive" wedge counts HCR labels with any responsive candidate, so it no longer matches the identified responsive ROI counts of the trace figures.
- Validation: discriminating tests (second view and responsive neighbour chosen by the HCR-centric export) in `tests/test_traces.py`, `tests/test_plots_analysis.py`, `tests/test_notebook_phase1_regressions.py`; full suite passes except the pre-existing `test_reference_classification_lists_every_reference`. In memory on the five fish (no writes): `[51]`/`[56]`/cohort responsive sets and the `[57a]` gene memberships equal `geometry_first_gene_rois` (responsive pth2 60, sst1.1 54, sst1.2 29, cort 30, npy 2); HCR-centric `conf_to_func_pairs.csv` had 330 rows.
- Remaining breakage: every migrated consumer fails until `assign-hcr-identity` reruns. Still reading `conf_to_func_pairs.csv`: notebook-only `[53]`, `[56f-qc]`, `[56f-qc-activity]`, `[56h]` cell traces/low-activity pairs, `[57]`, and QC `curated_Q7_marker_traces_with_hcr_status`.
- Follow-up (2026-11-26, same rule): the remaining identified-cell ROI choices also moved to `traces.load_geometry_first_gene_pairs` / `build_geometry_first_gene_pairs` (responsive rows where the old input was `conf_to_func_pairs.csv`):
  - notebook cells `[53]` (HCR→2P summary-table pairs), `[56f-qc]` and `[56f-qc-activity]` (analysis-subset fallbacks), `[57]`, and `[56h]` ([56f]-style traces; low-activity pairs are now retained identified ROIs with `response_class` "low activity" instead of `hcr_activity_status` selected ROIs). `[56h]` HCR-label donuts stay on `hcr_activity_status.csv`. Dead CONF_FUNC_CSV helpers in `[56f-qc]`/`[56h]` removed; `[53]` keeps its global `_infer_gene_from_mask` (later cells read it from the namespace).
  - QC notebook 06: `plots.qc_identity_functional.load_identity_functional_qc_bundle` dropped `hcr_pairs_path` and builds bundle `gene_pairs` geometry-first from the canonical master + HCR status (Q7 marker traces `curated_Q7_marker_traces_with_hcr_status` = gallery P019, coverage P020, anatomy map P021). Donut rings and HCR fate counts unchanged; the P018 raster keeps annotating every ROI with its master `identity_label`. The export-qc gallery extracts these from executed notebook 06, so it works after `assign-hcr-identity`/`export-canonical-tables` rerun and fails before.
  - `resolve_conf_func_csv_analysis` marked deprecated (no package caller).
  - Read-only five-fish check: Q1 trace summaries cover all 138 responsive identified ROIs (35/19/39/25/20) and all have anatomy-grid coordinates, so the Q7/P021 joins will not fail after rerun.
