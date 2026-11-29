
from unittest.mock import MagicMock

import pytest

from python import extract_changes as extractor


# ==========================================
# FILE NAMING AND SQL GENERATION
# ==========================================

def test_changes_filename():

    result = extractor.changes_filename(
        "flights",
        0,
        25
    )

    assert result == (
        "flights_changes_"
        "v0000000000_v0000000025.parquet"
    )


def test_quote_identifier():

    assert extractor.quote_identifier(
        "FlightID"
    ) == "[FlightID]"

    assert extractor.quote_identifier(
        "Column]Name"
    ) == "[Column]]Name]"


def test_change_query_preserves_deleted_keys():

    query = extractor.build_change_query(
        "dbo.Flights",
        "FlightID",
        ["FlightID", "CarrierDelay"]
    )

    assert "CT.[FlightID]" in query

    assert "S.[CarrierDelay]" in query

    assert "LEFT JOIN" in query

    assert "CHANGETABLE" in query


def test_change_query_version_boundaries():

    query = extractor.build_change_query(
        "dbo.Flights",
        "FlightID",
        ["FlightID", "CarrierDelay"]
    )

    assert "CT.SYS_CHANGE_VERSION <= ?" in query

    assert "[_change_version]" in query

    assert "[_change_operation]" in query

    assert query.count("?") == 2


# ==========================================
# CHANGE TRACKING WATERMARK VALIDATION
# ==========================================

def test_valid_watermark():

    cursor = MagicMock()

    cursor.fetchone.side_effect = [
        (10,),
        (0,),
        (0,),
        (0,)
    ]

    result = extractor.validate_watermark(
        cursor,
        0
    )

    assert result == 10


def test_change_tracking_disabled():

    cursor = MagicMock()

    cursor.fetchone.return_value = (None,)

    with pytest.raises(
        RuntimeError,
        match="not enabled"
    ):

        extractor.validate_watermark(
            cursor,
            0
        )


def test_watermark_ahead_of_source():

    cursor = MagicMock()

    cursor.fetchone.return_value = (5,)

    with pytest.raises(
        RuntimeError,
        match="exceeds"
    ):

        extractor.validate_watermark(
            cursor,
            10
        )


def test_expired_watermark():

    cursor = MagicMock()

    cursor.fetchone.side_effect = [
        (20,),
        (5,)
    ]

    with pytest.raises(
        RuntimeError,
        match="Expired watermark"
    ):

        extractor.validate_watermark(
            cursor,
            0
        )


def test_table_change_tracking_unavailable():

    cursor = MagicMock()

    cursor.fetchone.side_effect = [
        (10,),
        (None,)
    ]

    with pytest.raises(
        RuntimeError,
        match="unavailable"
    ):

        extractor.validate_watermark(
            cursor,
            0
        )


# ==========================================
# SYNCHRONIZATION STATE AND RECOVERY
# ==========================================

def test_baseline_required(monkeypatch):

    monkeypatch.setattr(
        extractor,
        "initialize_directories",
        MagicMock()
    )

    monkeypatch.setattr(
        extractor,
        "load_state",
        lambda: {
            "baseline_completed": False,
            "last_sync_version": None,
            "pending_batch": None
        }
    )

    with pytest.raises(
        RuntimeError,
        match="Baseline extraction"
    ):

        extractor.main()


def test_no_changes_preserves_watermark(monkeypatch):

    monkeypatch.setattr(
        extractor,
        "initialize_directories",
        MagicMock()
    )

    monkeypatch.setattr(
        extractor,
        "load_state",
        lambda: {
            "baseline_completed": True,
            "last_sync_version": 0,
            "pending_batch": None
        }
    )

    create_batch = MagicMock(
        return_value=None
    )

    save_state = MagicMock()

    mark_success = MagicMock()

    monkeypatch.setattr(
        extractor,
        "create_changes_batch",
        create_batch
    )

    monkeypatch.setattr(
        extractor,
        "save_state",
        save_state
    )

    monkeypatch.setattr(
        extractor,
        "mark_sync_success",
        mark_success
    )

    extractor.main()

    create_batch.assert_called_once_with(0)

    save_state.assert_not_called()

    mark_success.assert_not_called()


def test_pending_batch_recovery(monkeypatch):

    batch = {
        "batch_type": "changes",
        "from_version": 0,
        "version": 10,
        "files": []
    }

    monkeypatch.setattr(
        extractor,
        "initialize_directories",
        MagicMock()
    )

    monkeypatch.setattr(
        extractor,
        "load_state",
        lambda: {
            "baseline_completed": True,
            "last_sync_version": 0,
            "pending_batch": batch
        }
    )

    create_batch = MagicMock()

    upload = MagicMock()

    mark_success = MagicMock()

    monkeypatch.setattr(
        extractor,
        "create_changes_batch",
        create_batch
    )

    monkeypatch.setattr(
        extractor,
        "upload_changes",
        upload
    )

    monkeypatch.setattr(
        extractor,
        "mark_sync_success",
        mark_success
    )

    extractor.main()

    create_batch.assert_not_called()

    upload.assert_called_once_with(batch)

    mark_success.assert_called_once_with(10)


def test_upload_failure_preserves_watermark(monkeypatch):

    batch = {
        "batch_type": "changes",
        "from_version": 0,
        "version": 10,
        "files": []
    }

    state = {
        "baseline_completed": True,
        "last_sync_version": 0,
        "pending_batch": None
    }

    monkeypatch.setattr(
        extractor,
        "initialize_directories",
        MagicMock()
    )

    monkeypatch.setattr(
        extractor,
        "load_state",
        lambda: state
    )

    monkeypatch.setattr(
        extractor,
        "create_changes_batch",
        MagicMock(return_value=batch)
    )

    save_state = MagicMock()

    mark_success = MagicMock()

    monkeypatch.setattr(
        extractor,
        "save_state",
        save_state
    )

    monkeypatch.setattr(
        extractor,
        "upload_changes",
        MagicMock(
            side_effect=RuntimeError(
                "Simulated upload failure"
            )
        )
    )

    monkeypatch.setattr(
        extractor,
        "mark_sync_success",
        mark_success
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated upload failure"
    ):

        extractor.main()

    save_state.assert_called_once()

    mark_success.assert_not_called()

    assert state["last_sync_version"] == 0

    assert state["pending_batch"] == batch
