
USE OpsDB;
GO

SET NOCOUNT ON;

DECLARE @LastSyncVersion BIGINT = 0;

-- ==========================================
-- 1. CURRENT CHANGE TRACKING VERSION
-- ==========================================

SELECT
    @LastSyncVersion AS LastSyncVersion,
    CHANGE_TRACKING_CURRENT_VERSION()
        AS CurrentVersion;


-- ==========================================
-- 2. MINIMUM VALID CHANGE TRACKING VERSIONS
-- ==========================================

SELECT
    OBJECT_NAME(object_id) AS TableName,
    begin_version,
    min_valid_version,
    CHANGE_TRACKING_MIN_VALID_VERSION(object_id)
        AS MinimumValidVersion
FROM sys.change_tracking_tables
ORDER BY TableName;


-- ==========================================
-- 3. SOURCE TABLE ROW COUNTS
-- ==========================================

SELECT
    'dbo.Aircraft' AS TableName,
    COUNT_BIG(*) AS [RowCount]
FROM dbo.Aircraft

UNION ALL

SELECT
    'dbo.Airports',
    COUNT_BIG(*)
FROM dbo.Airports

UNION ALL

SELECT
    'dbo.Flights',
    COUNT_BIG(*)
FROM dbo.Flights;


-- ==========================================
-- 4. MONTHLY FLIGHT DISTRIBUTION
-- ==========================================

SELECT
    YEAR(FlightDate) AS FlightYear,
    MONTH(FlightDate) AS FlightMonth,
    COUNT_BIG(*) AS [RowCount]
FROM dbo.Flights
GROUP BY
    YEAR(FlightDate),
    MONTH(FlightDate)
ORDER BY
    FlightYear,
    FlightMonth;


-- ==========================================
-- 5. MAY LOAD AUDIT
-- ==========================================

SELECT *
FROM dbo.BTSLoadAudit
WHERE DataYear = 2026
AND DataMonth = 5
AND CarrierCode = 'OO'
ORDER BY LoadAuditID;


-- ==========================================
-- 6. CHANGE TRACKING OPERATION SUMMARY
-- ==========================================

SELECT
    'Aircraft' AS TableName,
    SYS_CHANGE_OPERATION AS ChangeOperation,
    COUNT_BIG(*) AS ChangeCount
FROM CHANGETABLE(
    CHANGES dbo.Aircraft,
    @LastSyncVersion
) AS CT
GROUP BY SYS_CHANGE_OPERATION

UNION ALL

SELECT
    'Airports',
    SYS_CHANGE_OPERATION,
    COUNT_BIG(*)
FROM CHANGETABLE(
    CHANGES dbo.Airports,
    @LastSyncVersion
) AS CT
GROUP BY SYS_CHANGE_OPERATION

UNION ALL

SELECT
    'Flights',
    SYS_CHANGE_OPERATION,
    COUNT_BIG(*)
FROM CHANGETABLE(
    CHANGES dbo.Flights,
    @LastSyncVersion
) AS CT
GROUP BY SYS_CHANGE_OPERATION

ORDER BY
    TableName,
    ChangeOperation;


-- ==========================================
-- 7. CHANGE TRACKING VERSION DISTRIBUTION
-- ==========================================

SELECT
    SYS_CHANGE_VERSION AS ChangeVersion,
    SYS_CHANGE_OPERATION AS ChangeOperation,
    COUNT_BIG(*) AS ChangeCount
FROM CHANGETABLE(
    CHANGES dbo.Flights,
    @LastSyncVersion
) AS CT
GROUP BY
    SYS_CHANGE_VERSION,
    SYS_CHANGE_OPERATION
ORDER BY
    ChangeVersion,
    ChangeOperation;


-- ==========================================
-- 8. SAMPLE CHANGED FLIGHT RECORDS
-- ==========================================

SELECT TOP (10)
    CT.SYS_CHANGE_VERSION,
    CT.SYS_CHANGE_CREATION_VERSION,
    CT.SYS_CHANGE_OPERATION,
    CT.FlightID,
    F.FlightDate,
    F.CarrierCode
FROM CHANGETABLE(
    CHANGES dbo.Flights,
    @LastSyncVersion
) AS CT
LEFT JOIN dbo.Flights AS F
    ON CT.FlightID = F.FlightID
ORDER BY
    CT.SYS_CHANGE_VERSION,
    CT.FlightID;


-- ==========================================
-- 9. RECONCILIATION
-- ==========================================

SELECT
    75994 AS ExpectedMayFlights,
    COUNT_BIG(*) AS ActualMayFlights,
    COUNT_BIG(*) - 75994 AS Difference,
    CASE
        WHEN COUNT_BIG(*) = 75994
            THEN 'PASS'
        ELSE 'FAIL'
    END AS ValidationStatus
FROM dbo.Flights
WHERE FlightDate >= '20260501'
AND FlightDate < '20260601'
AND CarrierCode = 'OO';
