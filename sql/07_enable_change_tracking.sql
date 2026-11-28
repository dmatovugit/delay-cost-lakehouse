USE OpsDB;
GO

-- ==========================================
-- 1. BASELINE SAFETY CHECK
-- ==========================================

IF (SELECT COUNT_BIG(*) FROM dbo.Flights) <> 274747
BEGIN
    THROW 50001,
        'Baseline row count validation failed.',
        1;
END;

IF
(
    SELECT COUNT(*)
    FROM dbo.BTSLoadAudit
    WHERE CarrierCode = 'OO'
      AND DataYear = 2026
      AND DataMonth BETWEEN 1 AND 4
      AND LoadStatus = 'COMPLETED'
) <> 4
BEGIN
    THROW 50002,
        'Baseline audit validation failed.',
        1;
END;
GO


-- ==========================================
-- 2. ENABLE DATABASE CHANGE TRACKING
-- ==========================================

IF NOT EXISTS
(
    SELECT 1
    FROM sys.change_tracking_databases
    WHERE database_id = DB_ID()
)
BEGIN

    ALTER DATABASE OpsDB
    SET CHANGE_TRACKING = ON
    (
        CHANGE_RETENTION = 14 DAYS,
        AUTO_CLEANUP = ON
    );

END;
GO


-- ==========================================
-- 3. ENABLE TABLE CHANGE TRACKING
-- ==========================================

IF NOT EXISTS
(
    SELECT 1
    FROM sys.change_tracking_tables
    WHERE object_id = OBJECT_ID('dbo.Flights')
)
BEGIN

    ALTER TABLE dbo.Flights
    ENABLE CHANGE_TRACKING
    WITH (TRACK_COLUMNS_UPDATED = ON);

END;
GO


IF NOT EXISTS
(
    SELECT 1
    FROM sys.change_tracking_tables
    WHERE object_id = OBJECT_ID('dbo.Aircraft')
)
BEGIN

    ALTER TABLE dbo.Aircraft
    ENABLE CHANGE_TRACKING
    WITH (TRACK_COLUMNS_UPDATED = ON);

END;
GO


IF NOT EXISTS
(
    SELECT 1
    FROM sys.change_tracking_tables
    WHERE object_id = OBJECT_ID('dbo.Airports')
)
BEGIN

    ALTER TABLE dbo.Airports
    ENABLE CHANGE_TRACKING
    WITH (TRACK_COLUMNS_UPDATED = ON);

END;
GO


-- ==========================================
-- 4. VALIDATE DATABASE CONFIGURATION
-- ==========================================

SELECT
    DB_NAME(database_id) AS DatabaseName,
    is_auto_cleanup_on,
    retention_period,
    retention_period_units_desc,
    max_cleanup_version
FROM sys.change_tracking_databases
WHERE database_id = DB_ID();
GO


-- ==========================================
-- 5. VALIDATE TABLE CONFIGURATION
-- ==========================================

SELECT
    OBJECT_SCHEMA_NAME(object_id) AS SchemaName,
    OBJECT_NAME(object_id) AS TableName,
    is_track_columns_updated_on,
    begin_version,
    cleanup_version,
    min_valid_version
FROM sys.change_tracking_tables
ORDER BY TableName;
GO


-- ==========================================
-- 6. CURRENT CHANGE TRACKING VERSION
-- ==========================================

SELECT
    CHANGE_TRACKING_CURRENT_VERSION()
        AS CurrentVersion;
GO


-- ==========================================
-- 7. MINIMUM VALID VERSIONS
-- ==========================================

SELECT
    'dbo.Flights' AS TableName,
    CHANGE_TRACKING_MIN_VALID_VERSION(
        OBJECT_ID('dbo.Flights')
    ) AS MinValidVersion

UNION ALL

SELECT
    'dbo.Aircraft',
    CHANGE_TRACKING_MIN_VALID_VERSION(
        OBJECT_ID('dbo.Aircraft')
    )

UNION ALL

SELECT
    'dbo.Airports',
    CHANGE_TRACKING_MIN_VALID_VERSION(
        OBJECT_ID('dbo.Airports')
    );
GO