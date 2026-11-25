# Canonical Tables

**Purpose:** define authoritative data sources and correct table usage.

**Use this file when:** deciding which CSV/DF to use, joining tables, or validating output ownership.

## Authoritative table for whole-population analyses

### `functional_roi_activity_identity.csv` (`FUNC_ACTIVITY_IDENTITY_DF`)

- Authority:
  - whole-population identity
  - whole-population activity/BPI views after `[50ia]`
  - default figure filtering semantics unless a figure is explicitly HCR-centric
  - identified-cell activity (geometry-first route, decision 2026-11-25): rows with `has_identity_assigned` and `is_retained_one_per_anatomy_cell`
- One row per functional ROI (`plane_idx`, `func_label`).
- `plane_idx` is the original acquisition-plane index, not the position in a
  selected reference list. R2-only planes 5–9 retain those keys. Array/list
  positions remain internal; scoring verifies the matching Suite2p source path.
- Includes all segmented ROIs (including `suite2p_is_cell=False`).
- Carries geometry match status, identity annotation, and post-`[50ia]` response/BPI fields.
- This is the default source for whole-population analyses and figure filtering.
- It is not the candidate universe for HCR-centric identified-cell recovery; label-first HCR exports may intentionally evaluate local candidates outside the ROI-centric one-to-one competition outcome.
- Geometry-first dedup columns (appended by `assign-hcr-identity`, also the manual-identity gate, since 2026-11-25; `matching.annotate_geometry_first_roi_dedup`). They only flag rows: row count, order and all other columns are unchanged (the nine columns themselves are recomputed if already present). Ranking is geometry only: largest `selected_overlap_px`, then smallest `selected_dist_um`, then `plane_idx`, then `func_label`. Eligible rows are `has_unique_anat_match` with an integer-valued `selected_anat_label`. The stage parity check requires all nine columns in staged output, compares them exactly when the control has them, and checks one retained ROI per eligible anatomy cell.
  - `session_label`: functional session of `plane_idx` from preprocessing metadata (`stimulus.plane_session_labels`; `single_context` without metadata, `unknown` for unmapped planes).
  - Session level (same as the multiFish columns): `dedup_group_key`, `dedup_rank_within_session_anat`, `is_multiplane_duplicate_roi`, `is_retained_after_multiplane_dedup` (True for non-eligible rows), `dedup_outcome` (`not eligible` / `retained unique` / `retained best geometry` / `duplicate anatomy label within session`).
  - Cell level (the counting unit, one ROI per anatomy cell per fish across planes and sessions): `anatomy_cell_dedup_rank` (1 = retained, NA if not eligible), `is_retained_one_per_anatomy_cell` (False for non-eligible rows), `anatomy_cell_dedup_outcome` (`not eligible` / `retained unique` / `retained best geometry` / `duplicate anatomy cell within session` / `duplicate anatomy cell across sessions`, relative to the retained ROI's session).
  - Stage CSV-shape parity ignores these appended columns only when an older control lacks them; byte parity then warns.

Representative column groups:

- ROI/geometry: `plane_idx`, `func_label`, `selected_anat_label`, overlap/distance and match outcome fields.
- Identity: `anat_label`, `identity_label`, `has_identity_assigned`, `identity_display_label`.
- Suite2p provenance: `suite2p_is_cell`, `suite2p_activity_class`.
- Response/BPI: `response_is_active`, `response_class`,
  `response_summary_class`, per-condition response valence, signed condition
  AUCs and contrast, legacy rectified `bpi`, `bpi_category`, and
  trial/upper-and-lower-null-threshold fields.

## Derived helper tables

### `match-roi-to-anatomy/registration/plane_refs_summary_geometry.json`

- Authority:
  - direct-versus-reversed anatomy-label Z convention used by ROI/anatomy geometry matching
- Records the anatomy intensity `best_z`, resolved anatomy-label page, and label-Z mode for every functional plane.
- Geometry QC must use this geometry-owned sidecar rather than independently reinterpreting registration plane references.
- A missing, ambiguous, or table-inconsistent label-Z mapping blocks geometry review and all downstream identity/activity stages.

### `functional_roi_activity_bpi_cells.csv`

- Authority:
  - response/BPI scoring diagnostics written by `[50ia]`
- Per-ROI response/BPI scoring export from `[50ia]`.
- Persists the applied two-sided bootstrap-null gates explicitly: 0.995 upper
  and 0.005 lower at the default 0.99 total confidence. Legacy q99 AUC fields
  remain comparison-only and do not drive classification.
- Useful for response/BPI diagnostics.
- Not an independent identity source.

### `suite2p_presented_stimulus_response_23c.csv` and `suite2p_any_presented_response_23c.csv`

- Authority: early, pre-identity all-presented-stimulus response diagnostics and the fixed trace-panel cohort only.
- Per-stimulus and per-ROI screens use motion-window AUCs with a two-sided prestimulus null and one Bonferroni family across every presented stimulus and both tails.
- Explicit lower/upper thresholds, quantiles, signed pass flags, and valence own interpretation. `null_auc_threshold` and `null_quantile_familywise` are upper-tail compatibility aliases.
- These diagnostics do not replace `[50ia]` response/BPI fields or the ROI-centric master table.

### `anatomy_identity_lookup.csv`

- Authority:
  - convenience anatomy-label to identity join only
- Anatomy-label to identity lookup helper.
- Convenience join table only.

### `suite2p_traces/suite2p_dff_traces_meta.csv`

- Authority:
  - trace export metadata only
- Trace metadata/index for exported ROI traces.
- Should remain aligned to ROI-centric authoritative subset definitions.

## HCR geometry and quality authorities

- `register-hcr-to-anatomy/confocal/aligned/hcr_label_metrics.csv` owns per-label HCR size, measurement-space provenance, small-speck and low-confidence-segmentation flags, and table-driven analysis eligibility. QC notebooks only display it.
- Per-mask `*_matches.csv` and `*_review.csv` retain candidate pairs and explicit quality/radius gate failures. Per-mask `*_final_pairs.csv` contains only good one-to-one pairs passing both gates; the identity writer consumes these final pairs.
- `assign-hcr-identity/registration/functional_roi_activity_identity.csv` owns the identity-enriched ROI master. `score-activity-bpi` owns the identity-neutral response/BPI detail and scored cells. `export-canonical-tables` takes its ROI identity master from `assign-hcr-identity` and BPI cells/summary from `score-activity-bpi`; it must not replace identity with the score-stage detail table.

## HCR-centric identified-cell tables (non-authoritative; non-primary for identified-cell activity since 2026-11-25)

These tables keep their schemas and writers, but their selection prefers a responsive candidate. They are a response-aware view, not the source for identified-cell activity inference (see `scientific-policy.md`, geometry-first route). Some consumers still read them; see `current-state.md`.

### `hcr_activity_status.csv`

- Authority:
  - identified-cell activity status written by `[50]`
- Identified-label activity/status view for HCR-centric analyses.
- Starts from accepted HCR/anatomy labels and then evaluates local functional ROI candidates; it is not a whole-population ROI inventory.

### `conf_to_func_pairs.csv`

- Authority:
  - identified-cell responsive trace-ready export written by `[50]`
- Response-positive trace-ready mapping keyed by accepted HCR/anatomy labels.
- Response-aware HCR-centric view (non-primary since 2026-11-25): not for identified-cell counts or marker-vs-all comparisons; use the ROI master's geometry-first columns (`scientific-policy.md`). `[51]`, `[56]`, `[57a]` and the cohort trace build no longer read it (`traces.load_geometry_first_gene_pairs` gives the same layout from the ROI master).

## Concept authorities

- Whole-population identity -> `functional_roi_activity_identity.csv`.
- Identified-cell activity inference -> `functional_roi_activity_identity.csv`, geometry-first route (`has_identity_assigned` & `is_retained_one_per_anatomy_cell`; decision 2026-11-25).
- Identified-cell activity export -> HCR-centric tables from `[50]`. Non-primary and response-aware since 2026-11-25.
- Response semantics -> `[50ia]` / activity stage outputs.
- Geometry matching -> matching stage only.
- Figure semantics -> canonical tables plus subset filters; never infer identity or response state in plotting code.

## Usage guardrails

- Whole-population identity/activity/BPI: start from `functional_roi_activity_identity.csv`.
- Downstream stages may filter or join canonical tables, but they do not redefine the writer stage semantics.
- Do not substitute `conf_to_func_pairs.csv` for ROI-centric authoritative identity summaries.
- If starting from HCR-centric status for identified-cell reporting, keep scope explicit and avoid silent path mixing.

## Ambiguity ladder

- ROI-centric vs HCR-centric meaning -> `scientific-policy.md`, then `current-state.md`.
- Activity wording -> `activity-semantics.md`.
- Output ownership -> this file.
- If code conflicts with docs, follow policy docs unless they are clearly outdated.

## Manual ex-vivo identity source (2026-10-06)

`assign-hcr-identity --identity-source manual_exvivo` consumes a manual aligned bundle (`structural/ex_vivo/manual_identity/<dataset>/exports/<rev>/aligned`) with the HCR file contract: per-gene `*_cp_masks_in_2p_{labels_uint16.tif,matches,final_pairs,review}.csv`, `*_warp_meta.json`, and `hcr_label_metrics.csv`. All seven assign outputs keep their names and schemas (the ROI master also gains the geometry-first dedup columns, as for the automated route); in HCR-centric tables `conf_label` is the ex-vivo Cellpose mask ID and `conf_mask` points at the manual aligned labels. The manual identity gate first writes only the two ROI-centric tables plus a `warn` manifest (`identity_gate=awaiting_continuation`); continuation must reproduce them byte for byte. The persisted assign manifest's `identity_source` disables HCR-route control parity in assign, export-canonical-tables, make-qa-report, and make-figures. Complete calls (negatives, uncertain, unassessable, issues) and the per-label audit stay in the export folder. See `docs/manual-hcr-identity-gui.md`.

## Single-fish early display summary and signed responses (2026-10-13)

`suite2p_stimulus_locked_summary_23b.csv` owns trace row keys, sessions, trial counts and fixed any-presented-stimulus classification; its numeric trace payload remains hash-bound to those rows. It no longer persists `mean_z_pre`, `mean_z_post`, `mean_dff_post`, or `peak_z_post`. Do not recover scalar measurements from its 50 s display traces.

`suite2p_presented_stimulus_response_23c.csv` owns signed `mean_auc_dff` and per-stimulus calls for P014 and the P018 population matrix. `suite2p_any_presented_response_23c.csv` owns P014's fixed responder membership. These remain early response diagnostics and do not replace the authoritative ROI identity master or [50ia] calls. The identity-functional loader takes the presented-response path explicitly and validates ROI/session agreement with the trace payload summary.
