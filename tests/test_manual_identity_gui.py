"""Real Qt widget interactions on a deterministic three-dimensional fixture."""
import os

import pytest

pytest.importorskip('napari')

from codeants_2pf_hcr.manual_identity import AnnotationSession
from codeants_2pf_hcr.apps.manual_identity import create_viewer
from test_manual_identity import make_dataset


def test_viewer_mark_approve_workflow_and_controls(tmp_path):
    import json
    import numpy as np
    from qtpy.QtWidgets import QApplication, QDockWidget, QPushButton
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=bool(os.environ.get('MANUAL_IDENTITY_SCREENSHOT')), controls=controls)
    try:
        app = QApplication.instance()
        assert not viewer.layers['Ex-vivo masks'].editable
        # Selecting never moves the view.
        center = tuple(viewer.camera.center)
        controls['select_cell'](22)
        assert tuple(viewer.camera.center) == center
        assert 'Selected cell 22' in controls['header'].text()
        # Click-to-mark toggles pending marks, persisted without new calls.
        controls['toggle_mark'](11)
        controls['toggle_mark'](22)
        controls['toggle_mark'](22)
        assert controls['pending']['pth2-r1'] == {11}
        assert json.loads((tmp_path / 'session/session.json').read_text())['view']['pending'] == {'pth2-r1': [11]}
        assert session.revision == 0 and 'Approve 1 as positive' in controls['approve_button'].text()
        controls['approve']('positives')
        assert session.rows[('pth2-r1', 11)]['call'] == 'positive'
        assert session.rows[('pth2-r1', 22)]['call'] == 'unreviewed'
        assert session.rows[('cort-r1', 11)]['call'] == 'unreviewed'
        assert controls['pending']['pth2-r1'] == set()
        # Marker stacks stay independent; one approval is one undo step.
        controls['stack'].setCurrentIndex(1)
        controls['toggle_mark'](11)
        controls['approve']('with_negatives')
        assert session.rows[('cort-r1', 11)]['call'] == 'positive'
        assert session.rows[('cort-r1', 22)]['call'] == 'negative'
        controls['undo'].click()
        assert session.rows[('cort-r1', 22)]['call'] == 'unreviewed'
        controls['undo'].click()
        assert session.rows[('cort-r1', 11)]['call'] == 'unreviewed'
        controls['redo'].click()
        assert session.rows[('cort-r1', 11)]['call'] == 'positive'
        # Single-cell call still records uncertain/unassessable for the selected cell.
        controls['select_cell'](22)
        controls['detail'].setChecked(True)
        controls['calls']['uncertain'].click()
        assert session.rows[('cort-r1', 22)]['call'] == 'uncertain'
        # Histogram auto contrast stays within the stack's intensities.
        hist = controls['histogram']
        hist.controls['auto'].click()
        low, high = viewer.layers['HCR: cort-r1'].contrast_limits
        data = dataset.marker_data('cort-r1')[0]
        assert data.min() <= low < high <= data.max()
        # Cut-offs never leave the 0–255 intensity range, whatever the input.
        layer = viewer.layers['HCR: cort-r1']
        hist.controls['low'].setValue(-50)
        hist.controls['high'].setValue(400)
        assert (hist.controls['low'].value(), hist.controls['high'].value()) == (0.0, 255.0)
        layer.contrast_limits_range = (-100, 1000)
        layer.contrast_limits = (-20, 600)
        assert tuple(layer.contrast_limits) == (0.0, 255.0) and tuple(layer.contrast_limits_range) == (0.0, 255.0)
        layer.contrast_limits = (10, 200)
        assert tuple(layer.contrast_limits) == (10.0, 200.0)
        assert hist.controls['canvas'].figure.axes[0].get_xlim() == (0.0, 255.0)
        # Our panels cannot be closed; every dock can be restored.
        docks = viewer.window._qt_window.findChildren(QDockWidget)
        ours = [d for d in docks if d.windowTitle() in ('Identity review', 'HCR contrast')]
        assert len(ours) == 2 and not any(d.features() & QDockWidget.DockWidgetClosable for d in ours)
        panels = [d for d in docks if 'console' not in d.windowTitle().lower()]
        for dock in docks:
            dock.hide()
        controls['restore_panels']()
        assert all(not d.isHidden() for d in panels) and len(panels) < len(docks) + 1
        # Every review button explains itself.
        controls['detail'].setChecked(True)
        assert all(b.toolTip() for b in controls['panel'].findChildren(QPushButton))
        # Side views span the full depth across the visible area; Z spacing is twice XY.
        controls['update_orthos']()
        bounds = controls['ortho_state']['ortho']
        widths = (bounds['x1'] - bounds['x0'], bounds['y1'] - bounds['y0'])
        for label, width in zip(controls['orthogonal_labels'], widths):
            pixmap = label.pixmap()
            assert pixmap.height() / pixmap.width() == pytest.approx(8 * 2 / width, rel=.05)
        # Zooming does not rescale the side views.
        sizes = [label.pixmap().size() for label in controls['orthogonal_labels']]
        for zoom in (0.5, 3.0, 7.0):
            viewer.camera.zoom = zoom
            app.processEvents()
            controls['update_orthos']()
            assert [label.pixmap().size() for label in controls['orthogonal_labels']] == sizes
        # Clicking a side view jumps to that Z slice and moves the other view's cut.
        controls['pick_ortho']('xz', 0.5, 0.99)
        assert viewer.dims.current_step[0] == 7
        assert controls['ortho_state']['cursor'][1] == bounds['x0'] + widths[0] // 2
        controls['pick_ortho']('yz', 0.0, 0.0)
        assert viewer.dims.current_step[0] == 0 and controls['ortho_state']['cursor'][0] == bounds['y0']
        # Right-click on a cell cuts the side views through its centre without moving Z or the view.
        z_before, center = viewer.dims.current_step[0], tuple(viewer.camera.center)
        controls['cut_through'](None, 22)
        cell_z, cell_y, cell_x = [int(v) for v in np.argwhere(dataset.labels == 22).mean(0).round()]
        assert controls['ortho_state']['cursor'] == [cell_y, cell_x]
        assert viewer.dims.current_step[0] == z_before and tuple(viewer.camera.center) == center
        # The image crosshair leaves the cell at its centre uncovered.
        segments = viewer.layers['Side-view crosshair'].data
        assert segments
        for seg in segments:
            assert min(np.hypot(*(pt - [cell_y, cell_x])) for pt in seg) >= 14
        path = os.environ.get('MANUAL_IDENTITY_SCREENSHOT')
        if path:
            controls['toggle_mark'](11)
            viewer.window.resize(1500, 1000)
            app.processEvents()
            from qtpy.QtTest import QTest
            QTest.qWait(400)
            viewer.screenshot(path=path, canvas_only=False)
    finally:
        viewer.close()
        session.close()


def test_launcher_lists_fish_and_gates_actions(tmp_path):
    from qtpy.QtCore import QSettings
    from codeants_2pf_hcr.apps.cellmatcher import build_launcher
    from test_manual_identity_pipeline import FISH, make_fish
    # Keep the reviewer's real launcher preferences untouched.
    QSettings.setDefaultFormat(QSettings.IniFormat)
    QSettings.setPath(QSettings.IniFormat, QSettings.UserScope, str(tmp_path / 'settings'))
    data = tmp_path / 'data'
    make_fish(data)
    (data / 'Z002_f01').mkdir()
    app, window = build_launcher()
    try:
        window.root.setText(str(data))
        window.refresh()
        assert [window.table.item(r, 0).text() for r in range(window.table.rowCount())] == [FISH, 'Z002_f01']
        window.table.selectRow(1)
        assert not window.prepare_button.isEnabled() and not window.review_button.isEnabled()
        assert 'No ex-vivo Cellpose masks' in window.status.text()
        window.table.selectRow(0)
        assert window.prepare_button.isEnabled() and not window.review_button.isEnabled()
        assert not window.continue_button.isEnabled()
        from codeants_2pf_hcr import manual_identity_pipeline as mip
        mip.prepare_fish_dataset(FISH, data, log=lambda *_: None)
        window.refresh()
        window.table.selectRow(0)
        assert window.review_button.isEnabled()
        assert window.table.item(0, 3).text() == 'not started'
        window.reviewer.setText('GUI reviewer')
        window.show_viewers = False
        viewer, controls = window.open_review()
        lock = next((data / FISH).rglob('session/writer.lock'))
        labels = [b.text() for b in controls['panel'].findChildren(type(controls['undo']))]
        assert 'Finish && export identity' in labels
        controls['detail'].setChecked(True)
        controls['calls']['positive'].click()
        viewer.window._qt_window.close()
        app.processEvents()
        assert not lock.exists() and window.viewers == []
        assert window.table.item(0, 3).text().startswith('1/')
        path = os.environ.get('MANUAL_IDENTITY_LAUNCHER_SCREENSHOT')
        if path:
            window.show()
            app.processEvents()
            window.grab().save(path)
    finally:
        window.close()


def test_functional_scope_limits_queue_and_bulk_negatives_preserves_pending(tmp_path):
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    session.view['pending'] = {'pth2-r1': [22]}
    dataset.review_eligible = [11]
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        assert controls['cells'].count() == 1
        assert controls['cells'].itemData(0) == 11
        controls['toggle_mark'](22)
        assert controls['pending']['pth2-r1'] == {22}
        controls['approve']('with_negatives')
        assert session.rows[('pth2-r1', 11)]['call'] == 'negative'
        assert session.rows[('pth2-r1', 22)]['call'] == 'unreviewed'
        controls['save_view']()
        assert session.view['pending']['pth2-r1'] == [22]
    finally:
        viewer.close()
        session.close()


def test_z_scroll_reuses_images_and_invalidates_changed_content(tmp_path):
    from qtpy.QtWidgets import QApplication, QCheckBox
    from qtpy.QtTest import QTest
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        state = controls['ortho_state']
        update = controls['update_orthos']
        crosshair = viewer.layers['Side-view crosshair']
        update()
        bases = state['ortho_bases']
        initial = [label.pixmap().toImage() for label in controls['orthogonal_labels']]
        events = []
        crosshair.events.data.connect(lambda event: events.append(event))
        viewer.dims.set_current_step(0, (viewer.dims.current_step[0] + 3) % 8)
        QTest.qWait(80)  # Exercise the real debounced dims-event connection.
        QApplication.instance().processEvents()
        assert state['ortho_bases'] is bases
        assert not events
        assert any(label.pixmap().toImage() != image for label, image in zip(controls['orthogonal_labels'], initial))
        # Returning to the same Z gives exactly the same pixels (no accumulated cursors).
        viewer.dims.set_current_step(0, (viewer.dims.current_step[0] - 3) % 8)
        update()
        assert all(label.pixmap().toImage() == image for label, image in zip(controls['orthogonal_labels'], initial))

        def changed(action):
            before = state['ortho_bases']
            action()
            update()
            assert state['ortho_bases'] is not before

        for layer in (viewer.layers['Ex-vivo GCaMP'], viewer.layers['HCR: pth2-r1']):
            changed(lambda: setattr(layer, 'contrast_limits', (0, 60)))
            changed(lambda: setattr(layer, 'gamma', 1.4))
            changed(lambda: setattr(layer, 'opacity', 0.6))
            changed(lambda: setattr(layer, 'visible', False))
            changed(lambda: layer.events.data())  # In-place refresh also invalidates.
        changed(lambda: controls['toggle_mark'](11))
        changed(lambda: session.set_call('pth2-r1', 22, 'positive'))
        changed(lambda: controls['select_cell'](22))
        positive_toggle = next(box for box in controls['panel'].findChildren(QCheckBox)
                               if box.text() == 'Show recorded positives (green)')
        changed(lambda: positive_toggle.setChecked(False))
        crosshair_toggle = next(box for box in controls['panel'].findChildren(QCheckBox)
                                if box.text() == 'Faint crosshair in image')
        crosshair_toggle.setChecked(False)
        assert not crosshair.visible
        crosshair_toggle.setChecked(True)
        assert crosshair.visible
        changed(lambda: controls['stack'].setCurrentIndex(1))
        changed(lambda: state.__setitem__('ortho_width', 300))
        changed(lambda: controls['cut_through']([0, 4, 4]))
        assert events
        # Cached and explicitly rebuilt pixels agree after all invalidations.
        images = [label.pixmap().toImage() for label in controls['orthogonal_labels']]
        state.pop('ortho_cache_key')
        update()
        assert all(label.pixmap().toImage() == image for label, image in zip(controls['orthogonal_labels'], images))
    finally:
        viewer.close()
        session.close()


def test_mapped_region_overlay_toggle_sideviews_and_z_cache(tmp_path):
    import numpy as np
    from qtpy.QtWidgets import QApplication
    from qtpy.QtTest import QTest
    dataset = make_dataset(tmp_path / 'data')
    dataset.review_region = np.zeros(dataset.labels.shape, dtype=bool)
    dataset.review_region[:, :, :12] = True
    dataset.review_scope = {'invivo_z_intervals': [[0, 10], [30, 40]]}
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        scope = controls['layers']['scope']
        state = controls['ortho_state']
        update = controls['update_orthos']
        update()
        assert scope.visible and not scope.editable
        assert scope.data[3, 10, 3] == 0  # unshaded inside
        assert scope.data[3, 10, 11] == 2  # blue boundary
        assert scope.data[3, 10, 18] == 1  # shaded outside
        assert viewer.dims.axis_labels[0] == 'Ex-vivo Z'
        assert 'in-vivo Z 0–10, 30–40' in controls['scope_info'].text()
        bases = state['ortho_bases']
        viewer.dims.set_current_step(0, 7)
        QTest.qWait(80)
        QApplication.instance().processEvents()
        assert state['ortho_bases'] is bases
        controls['scope_toggle'].setChecked(False)
        assert not scope.visible and state['ortho_bases'] is not bases
        hidden = [w.pixmap().toImage() for w in controls['orthogonal_labels']]
        controls['scope_toggle'].setChecked(True)
        assert scope.visible
        assert any(w.pixmap().toImage() != old for w, old in zip(controls['orthogonal_labels'], hidden))
        scope.visible = False  # napari layer-list action stays in sync
        assert not controls['scope_toggle'].isChecked()
        controls['save_view']()
        assert session.view['show_functional_region'] is False
        assert session.revision == 0 and controls['cells'].count() == 2
    finally:
        viewer.close()
        session.close()


def test_native_wheel_scrolls_z_command_wheel_zooms_and_buttons_still_step(tmp_path):
    from qtpy.QtCore import Qt, QPoint, QPointF
    from qtpy.QtGui import QWheelEvent
    from qtpy.QtWidgets import QApplication, QAbstractSlider
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=True, controls=controls)
    try:
        app = QApplication.instance()
        from qtpy.QtTest import QTest
        QTest.qWait(150)
        app.processEvents()
        canvas = viewer.window._qt_viewer.canvas.native
        viewer.dims.set_current_step(0, 4)
        changes = []
        viewer.dims.events.current_step.connect(lambda event: changes.append(viewer.dims.current_step[0]))
        def wheel(angle=0, pixels=0, modifiers=Qt.NoModifier, inverted=False, phase=Qt.NoScrollPhase, pos=None):
            pos = pos or QPointF(canvas.width() / 2, canvas.height() / 2)
            event = QWheelEvent(pos, pos, QPoint(0, pixels), QPoint(0, angle),
                                Qt.NoButton, modifiers, phase, inverted)
            app.sendEvent(canvas, event)
            if modifiers:
                QTest.qWait(80)  # Native camera syncs the model on canvas draw.
                app.processEvents()
            return event
        zoom = viewer.camera.zoom
        assert wheel(120).isAccepted()
        assert viewer.dims.current_step[0] == 3 and viewer.camera.zoom == zoom
        assert changes == [3]  # no default zoom or duplicate Z callback
        wheel(-360)
        assert viewer.dims.current_step[0] == 6 and changes == [3, 6]
        wheel(-1200)
        assert viewer.dims.current_step[0] == 7
        wheel(1200)
        assert viewer.dims.current_step[0] == 0
        viewer.dims.set_current_step(0, 4)
        wheel(120, inverted=True)
        assert viewer.dims.current_step[0] == 5  # preserve natural-scroll convention
        wheel(120, modifiers=Qt.ControlModifier)
        assert viewer.dims.current_step[0] == 5 and viewer.camera.zoom != zoom
        zoom_after = viewer.camera.zoom
        wheel(pixels=20, modifiers=Qt.ControlModifier)
        assert viewer.dims.current_step[0] == 5 and viewer.camera.zoom != zoom_after
        import numpy as np
        off_center = QPointF(round(canvas.width() * .25), round(canvas.height() * .35))
        camera = viewer.window._qt_viewer.canvas.view.camera
        world_before = camera._scene_transform.imap((off_center.x(), off_center.y()))
        wheel(120, modifiers=Qt.ControlModifier, pos=off_center)
        world_after = camera._scene_transform.imap((off_center.x(), off_center.y()))
        assert np.allclose(world_before, world_after, atol=1e-6)
        assert viewer.dims.current_step[0] == 5
        # Slider arrow actions remain the same Dims path.
        slider = viewer.window._qt_viewer.dims.slider_widgets[0].slider
        slider.triggerAction(QAbstractSlider.SliderSingleStepAdd)
        assert viewer.dims.current_step[0] == 6
        slider.triggerAction(QAbstractSlider.SliderSingleStepSub)
        assert viewer.dims.current_step[0] == 5
        # Pixel trackpad events accumulate independently of angle deltas, with
        # one model update for a multi-slice event and no residual after gesture end.
        wheel(pixels=-10, phase=Qt.ScrollBegin)
        assert viewer.dims.current_step[0] == 5
        wheel(pixels=-10, phase=Qt.ScrollUpdate)
        assert viewer.dims.current_step[0] == 6
        wheel(pixels=0, phase=Qt.ScrollEnd)
        wheel(angle=60)
        assert viewer.dims.current_step[0] == 6
        wheel(angle=60)
        assert viewer.dims.current_step[0] == 5
        revision = session.revision
        wheel(120, modifiers=Qt.ControlModifier)
        assert session.revision == revision
        # Wheel handling is confined to the canvas; side-panel scrolling remains native.
        assert 'Cmd+scroll' in canvas.toolTip()
    finally:
        viewer.close()
        session.close()


class _Mouse:
    """Minimal stand-in for napari's mouse event, mutated between generator steps like the real one."""

    def __init__(self, button, position, pos):
        self.button, self.position, self.pos = button, tuple(position), tuple(pos)
        self.type, self.modifiers = 'mouse_press', ()


def _drag(callback, viewer, button, start_world, start_screen, moves):
    """Press at start, move through (world, screen) points, release at the last point."""
    event = _Mouse(button, start_world, start_screen)
    steps = callback(viewer, event)
    next(steps)
    for world, screen in moves:
        event.type, event.position, event.pos = 'mouse_move', tuple(world), tuple(screen)
        next(steps)
    event.type = 'mouse_release'
    with pytest.raises(StopIteration):
        next(steps)


def test_left_button_marks_despite_jitter_and_right_drag_pans(tmp_path):
    import numpy as np
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        click = controls['click_or_pan']
        assert viewer.camera.mouse_pan is False and viewer.camera.mouse_zoom is True
        # napari re-applies the active layer's pan setting on layer changes; left-drag panning stays off.
        for layer in list(viewer.layers):
            viewer.layers.selection.active = layer
            assert viewer.camera.mouse_pan is False
        spacing = np.asarray(dataset.manifest['grid']['spacing_xyz'])[::-1]
        cell = np.argwhere(dataset.labels == 11).mean(0).round() * spacing
        # A left click whose pointer wobbles a few pixels still marks the cell where the button went down.
        _drag(click, viewer, 1, cell, (100, 100), [(cell + [0, 0.5, 0.5], (103, 102))])
        marked = {k: set(v) for k, v in controls['pending'].items() if v}
        assert marked and all(v == {11} for v in marked.values())
        # A long left drag is neither a click nor a pan.
        center = tuple(viewer.camera.center)
        _drag(click, viewer, 1, cell, (100, 100), [(cell + [0, 20, 20], (160, 160))])
        assert {k: set(v) for k, v in controls['pending'].items() if v} == marked
        assert tuple(viewer.camera.center) == center
        # A right drag moves the view so the pressed image point stays under the pointer; nothing is marked.
        _drag(click, viewer, 2, cell, (100, 100), [(cell + [0, 0, 10], (140, 100))])
        assert np.allclose(np.subtract(viewer.camera.center, center)[-2:], [0, -10])
        assert {k: set(v) for k, v in controls['pending'].items() if v} == marked
        # A right click without dragging still only moves the side-view cut to the cell.
        center = tuple(viewer.camera.center)
        _drag(click, viewer, 2, cell, (100, 100), [])
        cell_y, cell_x = [int(v) for v in np.argwhere(dataset.labels == 11).mean(0).round()[1:]]
        assert controls['ortho_state']['cursor'] == [cell_y, cell_x]
        assert tuple(viewer.camera.center) == center
    finally:
        viewer.close()
        session.close()


def test_c_key_toggles_hcr_and_stays_in_sync_with_checkbox(tmp_path):
    from app_model.types import KeyBinding
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        box = controls['hcr_visible']
        marker = next(layer for layer in viewer.layers if layer.name.startswith('HCR: '))
        assert 'C' in box.text() and box.isChecked() and marker.visible
        press_c = viewer.keymap[KeyBinding.from_str('C')]
        press_c(viewer)
        assert not marker.visible and not box.isChecked()
        press_c(viewer)
        assert marker.visible and box.isChecked()
        assert session.revision == 0  # display only; nothing journaled
    finally:
        viewer.close()
        session.close()


def test_marking_works_with_mask_outlines_hidden(tmp_path):
    import numpy as np
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        viewer.layers['Ex-vivo masks'].visible = False
        spacing = np.asarray(dataset.manifest['grid']['spacing_xyz'])[::-1]
        cell = np.argwhere(dataset.labels == 11).mean(0).round() * spacing
        _drag(controls['click_or_pan'], viewer, 1, cell, (100, 100), [])
        assert {k: set(v) for k, v in controls['pending'].items() if v} == {controls['stack'].currentData(): {11}}
        pending = controls['layers']['pending']
        assert pending.visible and 11 in pending.colormap.color_dict  # still drawn orange
        _drag(controls['click_or_pan'], viewer, 1, cell, (100, 100), [])  # click again unmarks
        assert not any(controls['pending'].values())
        # Outside the grid nothing happens.
        _drag(controls['click_or_pan'], viewer, 1, cell * 0 - 50, (100, 100), [])
        assert not any(controls['pending'].values())
    finally:
        viewer.close()
        session.close()


def test_x_key_toggles_mask_outlines_whichever_layer_is_active(tmp_path):
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        masks = viewer.layers['Ex-vivo masks']
        keys = viewer.window._qt_viewer._key_map_handler  # napari's own dispatch: layer shortcuts first
        for layer in viewer.layers:
            viewer.layers.selection.active = layer
            before, label = masks.visible, masks.selected_label
            keys.press_key('x')
            keys.release_key('x')
            assert masks.visible is not before, layer.name
            assert masks.selected_label == label  # napari's Labels X (swap label) did not run
        assert session.revision == 0
    finally:
        viewer.close()
        session.close()


def test_unmarking_a_cell_removes_its_yellow_outline(tmp_path):
    import numpy as np
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        selected = controls['layers']['selected']
        spacing = np.asarray(dataset.manifest['grid']['spacing_xyz'])[::-1]
        cell = np.argwhere(dataset.labels == 11).mean(0).round() * spacing
        click = lambda: _drag(controls['click_or_pan'], viewer, 1, cell, (100, 100), [])
        click()  # mark: orange, outlined
        assert 11 in selected.colormap.color_dict
        sides_marked = [w.pixmap().toImage() for w in controls['orthogonal_labels']]
        click()  # unmark: no outline in the image or the side views
        assert 11 not in selected.colormap.color_dict
        assert controls['ortho_state']['outline_selected'] is False
        assert any(w.pixmap().toImage() != old for w, old in zip(controls['orthogonal_labels'], sides_marked))
        queue = controls['queue']
        queue.setCurrentIndex((queue.currentIndex() + 1) % queue.count())  # a list refresh keeps it off
        assert 11 not in selected.colormap.color_dict
        controls['select_cell'](11)  # choosing the cell on purpose outlines it again
        assert 11 in selected.colormap.color_dict
    finally:
        viewer.close()
        session.close()


def test_approving_a_marked_positive_returns_it_to_unreviewed(tmp_path):
    dataset = make_dataset(tmp_path / 'data')
    session = AnnotationSession(dataset, tmp_path / 'session', 'GUI reviewer')
    controls = {}
    viewer = create_viewer(dataset, session, show=False, controls=controls)
    try:
        controls['toggle_mark'](11)
        controls['approve']('positives')
        assert session.rows[('pth2-r1', 11)]['call'] == 'positive'
        # Mark the positive cell 11 (removal) and the unreviewed cell 22 (addition), then approve once.
        controls['toggle_mark'](11)
        controls['toggle_mark'](22)
        assert 'Approve 1 as positive, 1 back to unreviewed' in controls['approve_button'].text()
        controls['approve']('positives')
        assert session.rows[('pth2-r1', 11)]['call'] == 'unreviewed'
        assert session.rows[('pth2-r1', 22)]['call'] == 'positive'
        assert not controls['pending']['pth2-r1']
        controls['undo'].click()  # the removal is its own undo step
        assert session.rows[('pth2-r1', 11)]['call'] == 'positive'
        assert session.rows[('pth2-r1', 22)]['call'] == 'positive'
        # A removal alone is enough to approve; other stacks are untouched.
        controls['toggle_mark'](11)
        controls['approve']('positives')
        assert session.rows[('pth2-r1', 11)]['call'] == 'unreviewed'
        assert all(session.rows[('cort-r1', n)]['call'] == 'unreviewed' for n in (11, 22))
    finally:
        viewer.close()
        session.close()
