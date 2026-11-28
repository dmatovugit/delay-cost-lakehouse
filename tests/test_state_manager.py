import pytest

from python.state_manager import (
    load_state,
    mark_sync_success,
    get_last_sync_version
)


def test_missing_state_file(tmp_path):

    path = tmp_path / "state.json"

    state = load_state(path)

    assert state["baseline_completed"] is False

    assert state["last_sync_version"] is None


def test_initial_version_zero(tmp_path):

    path = tmp_path / "state.json"

    mark_sync_success(0, path)

    state = load_state(path)

    assert state["baseline_completed"] is True

    assert state["last_sync_version"] == 0


def test_version_advancement(tmp_path):

    path = tmp_path / "state.json"

    mark_sync_success(0, path)

    mark_sync_success(5, path)

    assert get_last_sync_version(path) == 5


def test_version_cannot_move_backward(tmp_path):

    path = tmp_path / "state.json"

    mark_sync_success(10, path)

    with pytest.raises(ValueError):

        mark_sync_success(5, path)

    assert get_last_sync_version(path) == 10


def test_negative_version_rejected(tmp_path):

    path = tmp_path / "state.json"

    with pytest.raises(ValueError):

        mark_sync_success(-1, path)


def test_atomic_state_write(tmp_path):

    path = tmp_path / "state.json"

    mark_sync_success(0, path)

    assert path.exists()

    assert not path.with_suffix(".json.tmp").exists()


def test_same_version_is_allowed(tmp_path):

    path = tmp_path / "state.json"

    mark_sync_success(5, path)

    mark_sync_success(5, path)

    assert get_last_sync_version(path) == 5