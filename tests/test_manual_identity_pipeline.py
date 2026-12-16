"""Manual ex-vivo identity on a synthetic native fish tree with identity ANTs transforms."""
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

os.environ.setdefault('KMP_DUPLICATE_LIB_OK', 'TRUE')
ants = pytest.importorskip('ants')
tifffile = pytest.importorskip('tifffile')

from codeants_2pf_hcr import manual_identity_pipeline as mip
from codeants_2pf_hcr import pipeline as pipeline_module
from codeants_2pf_hcr.manual_identity import AnnotationSession, Dataset
from codeants_2pf_hcr.matching import GEOMETRY_FIRST_DEDUP_COLUMNS

FISH = 'Z001_f01'
SHAPE = (8, 40, 40)


def _image(path, zyx, dtype='float32'):
    image = ants.from_numpy(np.transpose(zyx, (2, 1, 0)).astype('float32'), spacing=(1., 1., 2.))
    if dtype != 'float32':
        image = image.clone(dtype)
    path.parent.mkdir(parents=True, exist_ok=True)
    ants.image_write(image, str(path))
    return image


def _identity_transforms(directory, stem, like):
    directory.mkdir(parents=True, exist_ok=True)
    ants.write_transform(ants.create_ants_transform(transform_type='AffineTransform', dimension=3),
                         str(directory / f'{stem}_0GenericAffine.mat'))
    field = ants.from_numpy(np.zeros((*like.shape, 3), dtype='float32'), origin=like.origin, spacing=like.spacing,
                            direction=like.direction, has_components=True)
    ants.image_write(field, str(directory / f'{stem}_1Warp.nii.gz'))
    ants.image_write(field, str(directory / f'{stem}_1InverseWarp.nii.gz'))


def make_fish(root):
    fish = root / FISH
    analysis, reg = fish / '03_analysis', fish / '02_reg'
    exvivo = np.zeros(SHAPE, dtype=np.uint16)
    # Cells exceed the HCR label-quality floor of 200 native voxels.
    exvivo[1:5, 3:11, 3:11] = 11
    exvivo[2:6, 22:30, 22:30] = 22
    exvivo[1:5, 3:11, 22:30] = 33
    anatomy = (exvivo > 0) * 100.0 + 5
    like = _image(reg / '00_preprocessing/2p_anatomy/ex_vivo' / f'{FISH}_exvivo_anatomy_2P_GCaMP_uint8_manual_oriented.nrrd', anatomy)
    _image(reg / '00_preprocessing/2p_anatomy' / f'{FISH}_anatomy_2P_GCaMP.nrrd', anatomy)
    _identity_transforms(reg / '04_exvivo-2p/transMatrices', f'{FISH}_exvivo_GCaMP_to_2p', like)
    _identity_transforms(reg / '03_rbest-exvivo/transMatrices', f'{FISH}_rbest_GCaMP_to_exvivo', like)
    _identity_transforms(reg / '05_rn-exvivo/transMatrices', f'{FISH}_r2_GCaMP_to_exvivo', like)
    for round_id, channel, gene, folder in (('rbest', 3, 'pth2', '03_rbest-exvivo'), ('r2', 2, 'sst1_2', '05_rn-exvivo')):
        signal = anatomy * (np.arange(SHAPE[2])[None, None, :] + 1)
        _image(reg / '00_preprocessing' / ('rbest' if round_id == 'rbest' else 'rn') / f'{FISH}_{round_id}_channel{channel}_{gene}.nrrd', signal)
        _image(reg / folder / 'aligned' / f'{FISH}_{round_id}_{gene}_in_exvivo.nrrd', signal)
    masks = analysis / 'structural/ex_vivo/cp_masks' / f'{FISH}_exvivo_anatomy_2P_GCaMP_uint8_manual_oriented_8bit_cp_masks.tif'
    masks.parent.mkdir(parents=True)
    tifffile.imwrite(masks, exvivo)
    manifests = analysis / 'structural/ex_vivo/manifests'
    manifests.mkdir(parents=True)
    (manifests / 'segment-ex-vivo-anatomy-cellpose_manifest.json').write_text(json.dumps(dict(
        stage_name='segment-ex-vivo-anatomy-cellpose', status='pass',
        inputs=[dict(label='prepared ex vivo anatomy stack', path='Y:\\x\\' + like_name(FISH))],
        outputs=[dict(label='ex vivo anatomy Cellpose masks', path=str(masks))])))
    invivo = np.select([exvivo == 11, exvivo == 22, exvivo == 33], [101, 102, 103], 0).astype(np.uint16)
    labels = analysis / 'structural/cp_masks' / f'{FISH}_anatomy_00001_uint8_8bit_cp_masks.tif'
    labels.parent.mkdir(parents=True)
    tifffile.imwrite(labels, invivo)
    functional = analysis / 'functional'
    (functional / 'pipeline_manifests').mkdir(parents=True)
    (functional / 'pipeline_manifests/native_layout.json').write_text(json.dumps(dict(fish_id=FISH, pipeline_root=str(fish), layout='existing-fish-tree-v1')))
    geometry = pd.DataFrame(dict(fish_id=FISH, plane_idx=[0, 0, 1, 1], func_label=[1, 2, 1, 2],
                                 selected_anat_label=[101., 102., 103., np.nan], has_unique_anat_match=[True, True, True, False],
                                 anat_label=[101., 102., 103., np.nan]))
    (functional / 'registration').mkdir(parents=True)
    (functional / 'registration/plane_refs_summary.json').write_text(json.dumps([
        dict(index=0, best_z=2), dict(index=1, best_z=4)]))
    geometry.to_csv(functional / 'registration/functional_roi_anatomy_matches.csv', index=False)
    score = geometry.assign(is_active=[True, False, True, False], identity_label='', has_identity_assigned=False,
                            identity_display_label='', bpi=[.5, -.2, .1, 0.])
    score_dir = functional / 'derived/score-activity-bpi/registration'
    score_dir.mkdir(parents=True)
    score.to_csv(score_dir / 'functional_roi_activity_identity.csv', index=False)
    return fish


def like_name(fish):
    return f'{fish}_exvivo_anatomy_2P_GCaMP_uint8_manual_oriented.nrrd'


def test_prepare_review_gate_writes_roi_tables_at_assign_location(tmp_path):
    fish = make_fish(tmp_path)
    manifest = mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None)
    assert manifest.parent.parent == fish / '03_analysis/structural/ex_vivo/manual_identity'
    dataset = Dataset(manifest)
    assert set(dataset.markers) == {'rbest-pth2', 'r2-sst1.2'}
    assert dataset.eligible == [11, 22, 33]
    validation = json.loads((manifest.parent / 'input_config.json').read_text())['transform_validation']
    assert all(v['chain_reproduction_pearson_r'] > .999 and v['coverage_fraction'] == 1 for v in validation.values())
    assert mip.prepare_fish_dataset(FISH, tmp_path) == manifest  # idempotent
    listed = mip.list_datasets(tmp_path)
    assert listed[0]['fish_id'] == FISH and listed[0]['datasets'] == [manifest.parent]

    session = AnnotationSession(dataset, mip.session_dir(dataset), 'tester')
    session.set_call('rbest-pth2', 11, 'positive')
    session.set_call('r2-sst1.2', 11, 'positive')
    session.set_call('r2-sst1.2', 22, 'positive')
    session.set_call('rbest-pth2', 33, 'positive', issue='registration_mismatch', blocking=True)
    session.set_call('rbest-pth2', 22, 'negative')
    frozen = session.freeze()
    session.close()

    # Pre-existing HCR-route identity outputs must be confirmed before replacement.
    assign = fish / '03_analysis/functional/derived/assign-hcr-identity/registration'
    assign.mkdir(parents=True)
    (assign / 'hcr_activity_status.csv').write_text('gene,anat_label\npth2,999\n')
    (assign / 'anatomy_identity_lookup.csv').write_text('old\n')
    plan = mip.plan_identity_gate(dataset, tmp_path)
    assert plan['retire'] == [str(assign / 'hcr_activity_status.csv')]
    assert plan['replace'] == [str(assign / 'anatomy_identity_lookup.csv')]
    with pytest.raises(PermissionError):
        mip.run_identity_gate(dataset, frozen, tmp_path, log=lambda *_: None)
    gate = mip.run_identity_gate(dataset, frozen, tmp_path, confirmed=plan['replace'] + plan['retire'], log=lambda *_: None)

    lookup = pd.read_csv(assign / 'anatomy_identity_lookup.csv')
    assert lookup[['anat_label', 'identity_label']].values.tolist() == [[101, 'sst1.2/pth2'], [102, 'sst1.2']]
    assert list(lookup.columns) == ['anat_label', 'identity_label', 'identity_gene_count', 'identity_genes']
    roi = pd.read_csv(assign / 'functional_roi_activity_identity.csv', keep_default_na=False)
    score = pd.read_csv(fish / '03_analysis/functional/derived/score-activity-bpi/registration/functional_roi_activity_identity.csv')
    assert list(roi.columns) == list(score.columns) + list(GEOMETRY_FIRST_DEDUP_COLUMNS)
    assert roi.is_retained_one_per_anatomy_cell.tolist() == [True, True, True, False]
    assert roi.identity_label.tolist() == ['sst1.2/pth2', 'sst1.2', '', '']
    assert roi.identity_display_label.tolist()[2:] == ['no identity assigned'] * 2
    assert not (assign / 'hcr_activity_status.csv').exists()
    retired = Path(gate['journal']) / 'retired' / 'hcr_activity_status.csv'
    assert retired.read_text().startswith('gene,anat_label')
    stage = json.loads((fish / '03_analysis/functional/pipeline_manifests/assign-hcr-identity_manifest.json').read_text())
    assert stage['parameters']['identity_source'] == 'manual_exvivo'
    assert stage['parameters']['identity_gate'] == mip.GATE_AWAITING
    assert stage['status'] == 'warn' and not any(c['status'] == 'fail' for c in stage['checks'])
    assert {Path(o['path']).name for o in stage['outputs']} == set(mip.ROI_TABLES)
    assert mip.read_gate(FISH, tmp_path)['status'] == mip.GATE_AWAITING

    aligned = Path(gate['aligned'])
    pairs = pd.read_csv(next(aligned.glob('*_channel3_pth2_cp_masks_in_2p_final_pairs.csv')))
    # conf_label is the ex-vivo mask ID; blocking-issue positives are not exported.
    assert pairs[['conf_label', 'twoP_label']].values.tolist() == [[11, 101]]
    meta = json.loads(next(aligned.glob('*pth2*_warp_meta.json')).read_text())
    assert meta['identity_source'] == 'manual_exvivo' and meta['filter_stats']['n_labels_after'] == 1
    metrics = pd.read_csv(aligned / 'hcr_label_metrics.csv')
    assert set(metrics.gene) == {'pth2', 'sst1.2'} and set(metrics.measurement_space) == {'native_exvivo'}
    # Each label file's metrics are found by the HCR-route mask_uid convention (stem without '_cp_masks').
    for label_path in aligned.glob('*_cp_masks_in_2p_labels_uint16.tif'):
        uid = label_path.name.removesuffix('_cp_masks_in_2p_labels_uint16.tif')
        assert uid == pipeline_module._hcr_mask_uid(label_path)
        assert set(metrics.loc[metrics.mask_uid.eq(uid), 'conf_label']) == set(np.unique(tifffile.imread(label_path))) - {0}
    audit = pd.read_csv(Path(gate['export']) / 'manual_identity_audit.csv').set_index(['exvivo_label_id', 'gene'])
    assert audit.loc[(33, 'pth2'), 'outcome'] == 'blocking_issue'
    assert audit.loc[(11, 'pth2'), 'outcome'] == 'exported'
    assert audit.loc[(22, 'pth2'), 'outcome'] == 'negative'


def test_continuation_requires_unchanged_gate_tables(tmp_path, monkeypatch):
    fish = make_fish(tmp_path)
    dataset = Dataset(mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None))
    session = AnnotationSession(dataset, mip.session_dir(dataset), 'tester')
    session.set_call('rbest-pth2', 11, 'positive')
    frozen = session.freeze()
    session.close()
    gate = mip.run_identity_gate(dataset, frozen, tmp_path, log=lambda *_: None)
    table = Path(next(iter(gate['outputs'])))
    table.write_text(table.read_text() + '\n')
    with pytest.raises(ValueError, match='changed since export'):
        mip.continue_after_gate(FISH, tmp_path, log=lambda *_: None)


def test_manual_identity_source_replaces_hcr_control_parity(tmp_path):
    from codeants_2pf_hcr.pipeline import (SingleFishPipelineConfig, _build_staged_comparison_checks,
                                           current_identity_source, resolve_pipeline_paths, stage_manifest_path)
    paths = resolve_pipeline_paths(SingleFishPipelineConfig(fish_id=FISH, local_root=tmp_path, pipeline_root=tmp_path / 'graph'))
    assert current_identity_source(paths) == 'hcr'
    manifest = stage_manifest_path(paths, 'assign-hcr-identity')
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps(dict(parameters=dict(identity_source='manual_exvivo'))))
    assert current_identity_source(paths) == 'manual_exvivo'
    checks = _build_staged_comparison_checks(paths, 'export-canonical-tables')
    assert checks and all(c.label.startswith('manual identity output present') for c in checks)


def test_functional_review_scope_union_edges_cache_and_complete_fish(tmp_path, monkeypatch):
    fish = make_fish(tmp_path)
    manifest = mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None)
    dataset = Dataset(manifest)
    refs = fish / '03_analysis/functional/registration/plane_refs_summary.json'
    refs.write_text(json.dumps([dict(index=0, best_z=5), dict(index=1, best_z=50)]))
    # Fixed-space masks: 11 touches the upper inclusive edge, 22 lies in the gap,
    # 33 touches the lower edge of the second plane. Their native centroids differ.
    warped = np.zeros((70, 40, 40), dtype=np.uint16)
    warped[15, 1, 1] = 11
    warped[25, 1, 1] = 22
    warped[40, 1, 1] = 33
    calls = []
    def warp(**kwargs):
        calls.append(kwargs)
        return warped, None
    monkeypatch.setattr('codeants_2pf_hcr.hcr_warp._warp_zyx_labels_with_ants', warp)
    monkeypatch.setattr(mip, '_functional_region_in_exvivo', lambda *args: np.ones(dataset.labels.shape, dtype=bool))
    scope = mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert dataset.review_eligible == [11, 33]
    assert dataset.eligible == [11, 22, 33]  # immutable annotation inventory
    assert scope['provenance']['fish_id'] == FISH
    assert scope['invivo_z_intervals'] == [[0, 15], [40, 60]]
    assert dataset.review_region.shape == dataset.labels.shape
    mip.apply_functional_review_scope(dataset, tmp_path)
    assert len(calls) == 1  # hashed cache is reusable
    refs.write_text(json.dumps([dict(index=0, best_z=5), dict(index=1, best_z=25)]))
    mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert dataset.review_eligible == [11, 22] and len(calls) == 2
    # Accepted geometry may override raw NCC best_z; that is the review authority.
    effective = refs.with_name('plane_refs_summary_geometry.json')
    effective.write_text(json.dumps([dict(index=0, best_z=5), dict(index=1, best_z=50)]))
    mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert dataset.review_eligible == [11, 33] and len(calls) == 3
    effective.write_text(json.dumps([dict(index=0, best_z=5), dict(index=1, best_z=25)]))
    mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert dataset.review_eligible == [11, 22] and len(calls) == 4
    effective.unlink()
    refs.write_text(json.dumps([dict(index=0, best_z=5)]))
    with pytest.raises(ValueError, match='fish inventory'):
        mip.apply_functional_review_scope(dataset, tmp_path)
    # Suite2p planes outside the accepted geometry (an eligible subset) are not
    # required; a plane missing from the geometry fish's references still is.
    for plane in range(4):
        (fish / f'03_analysis/functional/suite2P/plane{plane}').mkdir(parents=True, exist_ok=True)
    refs.write_text(json.dumps([dict(index=0, best_z=5), dict(index=1, best_z=50)]))
    mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert dataset.review_eligible == [11, 33]
    geometry_csv = fish / '03_analysis/functional/registration/functional_roi_anatomy_matches.csv'
    geometry_csv.unlink()
    with pytest.raises(ValueError, match=r'differ from fish inventory \[0, 1, 2, 3\]'):
        mip.apply_functional_review_scope(dataset, tmp_path)


def test_scope_preserves_existing_calls_and_blocks_new_outside_calls(tmp_path):
    fish = make_fish(tmp_path)
    dataset = Dataset(mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None))
    directory = mip.session_dir(dataset)
    with_session = AnnotationSession(dataset, directory, 'reviewer')
    with_session.set_call('rbest-pth2', 22, 'positive')
    with_session.close()
    dataset.review_eligible = [11, 33]
    session = AnnotationSession(dataset, directory, 'reviewer')
    try:
        assert session.rows[('rbest-pth2', 22)]['call'] == 'positive'
        with pytest.raises(ValueError, match='outside'):
            session.set_call('rbest-pth2', 22, 'negative')
        session.set_call('rbest-pth2', 11, 'positive')
        frozen = json.loads(session.freeze().read_text())
        assert len(frozen['annotations']) == 6
    finally:
        session.close()


def test_functional_region_inverse_affine_preserves_physical_z_and_disjoint_bands(tmp_path):
    from types import SimpleNamespace
    like = ants.from_numpy(np.zeros((8, 9, 24), dtype='float32'),
                           spacing=(.7, .9, 2.), origin=(13., -7., 21.),
                           direction=np.diag([-1., 1., 1.]))
    anatomy = tmp_path / 'native.nrrd'
    ants.image_write(like, str(anatomy))
    directory = tmp_path / 'transforms'
    _identity_transforms(directory, 'bridge', like)
    affine = directory / 'bridge_0GenericAffine.mat'
    ants.write_transform(ants.create_ants_transform(transform_type='AffineTransform', dimension=3,
                                                    translation=(0., 0., 6.)), str(affine))
    dataset = SimpleNamespace(manifest={'anatomy': {'path': str(anatomy)}},
                              labels=np.zeros((24, 9, 8), dtype=np.uint16))
    allowed = np.zeros(24, dtype=bool)
    allowed[0:3] = True
    allowed[10:12] = True
    region = mip._functional_region_in_exvivo(dataset, like, allowed,
        (directory / 'bridge_1Warp.nii.gz', affine), directory / 'bridge_1InverseWarp.nii.gz')
    expected = np.zeros_like(dataset.labels, dtype=bool)
    expected[3:6] = True  # 6 physical units / 2 units per Z slice
    expected[13:15] = True
    assert np.array_equal(region, expected)


def test_functional_region_missing_corrupted_cache_and_inverse_input_refresh(tmp_path):
    fish = make_fish(tmp_path)
    dataset = Dataset(mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None))
    first = mip.apply_functional_review_scope(dataset, tmp_path)
    cache = Path(first['region_in_exvivo']['path'])
    assert np.all(dataset.review_region)
    cache.write_bytes(b'corrupt')
    repaired = mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert np.all(dataset.review_region)
    assert np.load(cache, allow_pickle=False).shape == dataset.labels.shape
    cache.unlink()
    mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert cache.is_file()
    inverse = fish / '02_reg/04_exvivo-2p/transMatrices' / f'{FISH}_exvivo_GCaMP_to_2p_1InverseWarp.nii.gz'
    field = ants.image_read(str(inverse))
    values = field.numpy()
    values[..., 2] = 2.0
    ants.image_write(field.new_image_like(values), str(inverse))
    updated = mip.apply_functional_review_scope(dataset, tmp_path, log=lambda *_: None)
    assert updated['provenance'] != repaired['provenance']
    assert updated['region_in_exvivo']['sha256'] != repaired['region_in_exvivo']['sha256']
    inverse.unlink()
    with pytest.raises(FileNotFoundError, match='saved inverse warp'):
        mip.apply_functional_review_scope(dataset, tmp_path)


def _apply_channel_offset(fish, shift_x_um):
    """Store a reviewed channel offset for rbest pth2 and regenerate its aligned stack with the full chain."""
    source = fish / '02_reg/00_preprocessing/rbest' / f'{FISH}_rbest_channel3_pth2.nrrd'
    offset = ants.create_ants_transform(transform_type='AffineTransform', dimension=3)
    offset.set_parameters([1, 0, 0, 0, 1, 0, 0, 0, 1, shift_x_um, 0, 0])
    path = source.with_name(f'{source.stem}_channel_offset_0GenericAffine.mat')
    ants.write_transform(offset, str(path))
    stack = next(s for s in mip.discover_marker_stacks(mip.fish_pipeline_paths(FISH, fish.parent)) if s['gene'] == 'pth2')
    fixed = ants.image_read(str(fish / '02_reg/00_preprocessing/2p_anatomy/ex_vivo' / like_name(FISH)))
    aligned = ants.apply_transforms(fixed=fixed, moving=ants.image_read(str(source)),
                                    transformlist=[str(p) for p in stack['transforms']], interpolator='linear')
    ants.image_write(aligned, str(stack['image']))
    return path


def test_channel_offset_joins_chain_and_refresh_keeps_calls_on_unchanged_stacks(tmp_path):
    fish = make_fish(tmp_path)
    manifest = mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None)
    dataset = Dataset(manifest)
    session = AnnotationSession(dataset, mip.session_dir(dataset), 'tester')
    session.set_call('r2-sst1.2', 22, 'positive')
    session.close()

    offset = _apply_channel_offset(fish, shift_x_um=2.0)
    stacks = {s['gene']: s for s in mip.discover_marker_stacks(mip.fish_pipeline_paths(FISH, tmp_path))}
    # Applied first, in the source's own space; other stacks are untouched.
    assert stacks['pth2']['transforms'][-1] == offset
    assert offset not in stacks['sst1.2']['transforms']
    with pytest.raises(ValueError, match='Input hash mismatch'):
        Dataset(manifest)  # the regenerated stack invalidates the old manifest

    assert mip.prepare_fish_dataset(FISH, tmp_path, refresh=True, log=lambda *_: None) == manifest
    refreshed = Dataset(manifest)
    assert refreshed.markers['rbest-pth2']['transform_provenance'][-1] == str(offset)
    validation = refreshed.manifest['transform_validation']['rbest-pth2']
    assert validation['chain_reproduction_pearson_r'] > .999
    assert len(list((manifest.parent / 'superseded').glob('*/dataset_manifest.json'))) == 1
    assert len(list(mip.session_dir(refreshed).glob('dataset_manifest.superseded-*.json'))) == 1
    reopened = AnnotationSession(refreshed, mip.session_dir(refreshed), 'tester')
    assert reopened.rows[('r2-sst1.2', 22)]['call'] == 'positive'
    assert reopened.revision == 1
    reopened.close()


def test_refresh_refuses_to_move_calls_on_a_changed_stack(tmp_path):
    fish = make_fish(tmp_path)
    dataset = Dataset(mip.prepare_fish_dataset(FISH, tmp_path, log=lambda *_: None))
    session = AnnotationSession(dataset, mip.session_dir(dataset), 'tester')
    session.set_call('rbest-pth2', 11, 'positive')
    session.close()
    before = (mip.session_dir(dataset) / 'dataset_manifest.json').read_text()
    _apply_channel_offset(fish, shift_x_um=2.0)
    with pytest.raises(ValueError, match=r"Changed marker stacks already have calls: \['rbest-pth2'\]"):
        mip.prepare_fish_dataset(FISH, tmp_path, refresh=True, log=lambda *_: None)
    assert (mip.session_dir(dataset) / 'dataset_manifest.json').read_text() == before
    assert not (mip.session_dir(dataset) / 'writer.lock').exists()
