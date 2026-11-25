# Scientific Policy

**Purpose:** preserve scientific intent and matching semantics.

**Use this file when:** changing matching, identity assignment, analysis scope, or policy wording.

## Scientific goal

Map functional responses to molecular identity by placing three segmented modalities in shared 2P anatomy space:

- functional Suite2p ROIs
- 2P anatomy labels
- HCR/confocal masks with gene identity

## Core principle

The primary analysis unit is the **functional ROI**. The authoritative whole-population view is one row per functional ROI with geometry, identity, response, and BPI annotations layered in order.

Current conservative policy:

- `suite2p_is_cell=True` is treated as high-quality trace provenance.
- `suite2p_is_cell=False` remains in the master ROI inventory but is currently labeled low-quality trace and marked response-unavailable in `[50ia]`.
- This is a conservative trace-quality gate: these rows are treated as having no extractable cellular response information for the current trace analysis, not as a biological inactivity or absence claim.

## Response significance and valence

- A statistically significant positive response AUC is an activated response.
- A statistically significant negative response AUC is a suppressed response.
- Activated and suppressed responses both qualify as responsive. Response
  significance and response valence must remain separate in persisted tables
  and downstream interpretation.
- The early `[23c]` all-presented-stimulus screen is two-sided. A cell qualifies
  as `responsive to any presented stimulus` when at least one assessable
  stimulus passes either the positive or negative response gate.
- A cell is `nonresponsive` in that screen only when every presented stimulus
  is assessable and none passes either response gate. Otherwise its screen state
  is `unavailable`.
- Family-wise error control for the all-presented-stimulus screen must account
  for both the complete presented-stimulus vocabulary and the two tested tails.
- This broader response qualification does not add conditions to the balanced
  bout-versus-continuous BPI pools or change BPI preference semantics.

## Authoritative matching policy

1. Match functional ROIs to anatomy labels in shared anatomy space.
2. Decide geometry using geometric evidence only (overlap, distance, plausibility, assignment constraints).
3. Do not use activity, BPI, or identity to decide geometry.
4. Allow unmatched ROIs.
5. Assign molecular identity after geometry.
6. Add activity/BPI after geometry.
7. Downstream figures filter authoritative tables; they do not rebuild identity.

Short form: **geometry first, identity second, activity third, figures last**.

## Dual analysis paths

### ROI-centric (authoritative for whole-population)

- Canonical path for whole-population QA/activity/BPI summaries.
- Authoritative table: `functional_roi_activity_identity.csv`.
- Starts from the global functional ROI inventory, including Suite2p rows with `iscell=0`.
- Response classification then separates response-unavailable rows, low-activity/non-threshold-passing rows, and responsive/high-quality signal rows after geometry is fixed.

### Identified-cell activity: geometry-first route (decision 2026-11-25)

- Identified-cell activity analyses (marker traces, marker BPI, figures) use the ROI-centric one-to-one ROI↔anatomy match in `functional_roi_activity_identity.csv` (`has_identity_assigned`), counted as **one ROI per anatomy cell** (`is_retained_one_per_anatomy_cell`).
- Rationale: ROI↔anatomy assignment is per plane, so one anatomy cell can be matched in several functional planes 2–5 µm apart and again in the overlapping r1/r2 session; the retained ROI is chosen by geometry only (largest `selected_overlap_px`, then smallest `selected_dist_um`, then plane, then `func_label`). Response is never used to choose a ROI.
- HCR mask quality gates and the HCR↔anatomy anatomy-radius gate are unchanged.
- Decision record: wikiLogbook `decisions/2026-11-25_geometry-first-hcr-identity-matching.md` (Danin).

### HCR-centric (non-primary, response-aware)

- Starts from accepted HCR↔anatomy labels, then finds local ROI candidates.
- Its selection (`selection_rule = hcr_matched_anat_label_then_local_geometry_prefer_responsive_then_low`) prefers a responsive candidate. It was meant to stop other neurons out-competing HCR cells; preferring responsive ROIs was not intended (Danin, 2026-11-25).
- Since 2026-11-25 it is **not** the primary route for identified-cell activity inference. The code and its exports (`hcr_activity_status.csv`, `conf_to_func_pairs*.csv`, `hcr_func_candidates.csv`) remain as a response-aware, label-first view; do not use them to infer identified-cell activity.
- Must not silently replace the ROI-centric authoritative path.

## HCR label quality and anatomy plausibility

- `register-hcr-to-anatomy` writes one `hcr_label_metrics.csv` row per HCR label, keyed by fish, mask identity, and label ID. It retains one aligned label stack per mask; no filtered duplicate label stack is needed.
- The 200-native-voxel floor is expressed as a physical-volume threshold using the native HCR intensity spacing. When the native mask is unavailable, the backend measures the retained aligned stack using anatomy-grid spacing and records `measurement_space=aligned_2p`; this is a provenance-limited approximation, not a recovered native segmentation.
- Labels below the small-speck floor are excluded. Among non-small labels in each mask, equivalent-volume diameters above q95 are retained as `is_low_confidence_segmentation` but excluded from accepted identity and downstream functional claims. The q95 is not a bounding-box XY threshold.
- HCR/anatomy candidates must also have lateral centroid XY distance no greater than the fish-specific median equivalent XY radius of every anatomy label's maximal 2-D section across the complete 3-D label stack. The radius is computed with physical XY spacing, never hardcoded, and never applied to axial or 3-D distance.
- All failed candidates remain in the match/review audit tables with explicit gate flags and exclusion reasons. Only good one-to-one pairs that pass both quality and anatomy-radius gates enter `*_final_pairs.csv`. Response/BPI never changes these geometric or segmentation gates.

## Ambiguity ladder

- ROI-centric vs HCR-centric meaning: start here, then confirm migration caveats in `current-state.md`.
- Activity wording: defer to `activity-semantics.md`.
- Output ownership: defer to `canonical-tables.md`.
- If code conflicts with policy docs, follow policy docs unless they are clearly outdated.

## Why this split exists

Historical ROI-first and label-first flows can disagree under competition. ROI-centric is authoritative for whole-population inference and, since 2026-11-25, for identified-cell activity (geometry-first route, one ROI per anatomy cell); HCR-centric exports are a non-primary, response-aware view.

## Modalities and spaces

- Functional space: functional images + Suite2p ROIs.
- Anatomy space: segmented 2P anatomy; common matching space.
- HCR/confocal space: gene masks before warping.

Final matching decisions are expressed in anatomy space.

## Functional imaging sessions and planes

Some fish are acquired in more than one functional imaging session. After the first session, the Z focus can be shifted so that a new set of functional planes is visible. These later-session planes are scientifically separate planes, not repeated views of the earlier-session planes.

Policy:

- Plane indices are global within a fish after preprocessing.
- Session 1 (`r1`) owns its output planes, typically `0-4` for five-plane acquisitions.
- Session 2 (`r2`) owns its output planes, typically `5-9` when a second five-plane acquisition is appended after a Z-focus shift.
- The preprocessing metadata is the authority for the exact session-to-plane mapping; do not infer it from activity, identity, or downstream tables.
- Each plane must use the experiment log and metadata from the imaging session that produced that plane.
- Response/BPI and stimulus-window analyses are plane-session aware: r2 planes use r2 timing/metadata, r1 planes use r1 timing/metadata.
- Geometry matching remains per plane in shared anatomy space. Sessions do not change the rule that geometry is decided before identity and activity.
- Do not merge planes across sessions by local plane number. Use the global `plane_idx`/`plane` assigned after preprocessing.
- Figures and exports must preserve the global plane identity or explicitly document any session grouping.

## Matching guidance for refactors

Preferred structure:

1. Build plausible ROI↔anatomy candidates.
2. Gate by overlap and distance.
3. Score overlap-first with distance secondary.
4. Solve one-to-one assignment where required.
5. Allow unmatched ROIs.
6. Annotate matched anatomy with identity afterward.

## Decision rule when code and docs disagree

Refactor toward this policy while preserving reproducibility; do not introduce new analyses that depend on historical ambiguity.


## Manual ex-vivo identity review scope

Reviewer decision (2026-10-12): cellMatcher review scope is computed independently
for each fish from all of its globally indexed functional planes, including all
sessions. A cell enters review when any voxel of its ex-vivo mask, warped into
in-vivo anatomy intensity space, intersects the union of inclusive `best_z ±10`
anatomy-slice slabs. Disjoint slabs retain their gaps; native ex-vivo Z indices
and anatomy-label TIFF page polarity must not substitute for that fixed grid.
This spatial scope does not establish trace quality or responsiveness. All-mask
geometry/quality calculations remain unchanged. Existing calls are preserved;
out-of-scope cells must never receive automatic negative calls.
