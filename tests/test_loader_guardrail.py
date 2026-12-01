import pytest

from python import state_manager


# ==========================================
# TEST STATE FACTORY
# ==========================================

def make_state(
    baseline_completed=True,
    last_sync_version=0,
    pending_batch=None
):

    return {
        "schema_version": 1,
        "baseline_completed": baseline_completed,
        "last_sync_version": last_sync_version,
        "last_successful_sync_utc": None,
        "pending_batch": pending_batch
    }


# ==========================================
# MOCK STATE LOADER
# ==========================================

def mock_state(monkeypatch, state):

    monkeypatch.setattr(
        state_manager,
        "load_state",
        lambda *args, **kwargs: state.copy()
    )


# ==========================================
# TEST 1: VALID INITIAL BASELINE
# ==========================================

def test_valid_initial_baseline(monkeypatch):

    mock_state(
        monkeypatch,
        make_state()
    )

    result = state_manager.validate_incremental_load(0)

    assert result["baseline_completed"] is True
    assert result["last_sync_version"] == 0


# ==========================================
# TEST 2: BASELINE NOT COMPLETED
# ==========================================

def test_baseline_not_completed(monkeypatch):

    mock_state(
        monkeypatch,
        make_state(
            baseline_completed=False,
            last_sync_version=None
        )
    )

    with pytest.raises((RuntimeError, ValueError)):

        state_manager.validate_incremental_load(0)


# ==========================================
# TEST 3: CHANGE TRACKING DISABLED
# ==========================================

def test_change_tracking_disabled(monkeypatch):

    mock_state(
        monkeypatch,
        make_state()
    )

    with pytest.raises((RuntimeError, ValueError)):

        state_manager.validate_incremental_load(None)


# ==========================================
# TEST 4: WATERMARK AHEAD OF SOURCE
# ==========================================

def test_watermark_ahead_of_source(monkeypatch):

    mock_state(
        monkeypatch,
        make_state(last_sync_version=5)
    )

    with pytest.raises((RuntimeError, ValueError)):

        state_manager.validate_incremental_load(3)


# ==========================================
# TEST 5: PENDING EXTRACTION BATCH
# ==========================================

def test_pending_batch_blocks_load(monkeypatch):

    mock_state(
        monkeypatch,
        make_state(
            pending_batch={
                "batch_type": "incremental",
                "from_version": 0,
                "to_version": 5
            }
        )
    )

    with pytest.raises((RuntimeError, ValueError)):

        state_manager.validate_incremental_load(5)


# ==========================================
# TEST 6: VALID ADVANCED WATERMARK
# ==========================================

def test_valid_advanced_watermark(monkeypatch):

    mock_state(
        monkeypatch,
        make_state(last_sync_version=5)
    )

    result = state_manager.validate_incremental_load(10)

    assert result["baseline_completed"] is True
    assert result["last_sync_version"] == 5