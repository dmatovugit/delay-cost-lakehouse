USE OpsDB;
GO

-- ==========================================
-- 1. TABLE POPULATION
-- ==========================================

SELECT 'dbo.Aircraft' AS TableName,
       COUNT_BIG(*) AS [RowCount]
FROM dbo.Aircraft

UNION ALL

SELECT 'dbo.Airports', COUNT_BIG(*)
FROM dbo.Airports

UNION ALL

SELECT 'dbo.Flights', COUNT_BIG(*)
FROM dbo.Flights

UNION ALL

SELECT 'stg.BTSFlights', COUNT_BIG(*)
FROM stg.BTSFlights

UNION ALL

SELECT 'dbo.BTSLoadAudit', COUNT_BIG(*)
FROM dbo.BTSLoadAudit;
GO


-- ==========================================
-- 2. MONTHLY LOAD AUDIT
-- ==========================================

SELECT
    CarrierCode,
    DataYear,
    DataMonth,
    SourceRows,
    StagedRows,
    InsertedRows,
    LoadStatus,
    StartedAt,
    CompletedAt,
    DATEDIFF(
        MILLISECOND,
        StartedAt,
        CompletedAt
    ) / 1000.0 AS DurationSeconds
FROM dbo.BTSLoadAudit
ORDER BY DataYear, DataMonth;
GO


-- ==========================================
-- 3. MONTHLY SOURCE RECONCILIATION
-- ==========================================

WITH Expected AS
(
    SELECT *
    FROM
    (
        VALUES
            (1, 66168),
            (2, 62073),
            (3, 73391),
            (4, 73115),
            (5, 0),
            (6, 0)
    ) AS x(FlightMonth, ExpectedRows)
),
Actual AS
(
    SELECT
        MONTH(FlightDate) AS FlightMonth,
        COUNT_BIG(*) AS ActualRows
    FROM dbo.Flights
    WHERE CarrierCode = 'OO'
      AND FlightDate >= '20260101'
      AND FlightDate <  '20260701'
    GROUP BY MONTH(FlightDate)
)
SELECT
    e.FlightMonth,
    e.ExpectedRows,
    ISNULL(a.ActualRows, 0) AS ActualRows,
    ISNULL(a.ActualRows, 0)
        - e.ExpectedRows AS Difference,
    CASE
        WHEN e.ExpectedRows =
             ISNULL(a.ActualRows, 0)
        THEN 'PASS'
        ELSE 'FAIL'
    END AS ValidationStatus
FROM Expected AS e
LEFT JOIN Actual AS a
    ON e.FlightMonth = a.FlightMonth
ORDER BY e.FlightMonth;
GO


-- ==========================================
-- 4. BASELINE TOTAL VALIDATION
-- ==========================================

SELECT
    274747 AS ExpectedRows,
    COUNT_BIG(*) AS ActualRows,
    COUNT_BIG(*) - 274747 AS Difference,
    CASE
        WHEN COUNT_BIG(*) = 274747
        THEN 'PASS'
        ELSE 'FAIL'
    END AS ValidationStatus
FROM dbo.Flights;
GO


-- ==========================================
-- 5. CARRIER AND DATE RANGE
-- ==========================================

SELECT
    CarrierCode,
    MIN(FlightDate) AS EarliestFlight,
    MAX(FlightDate) AS LatestFlight,
    COUNT_BIG(*) AS TotalFlights
FROM dbo.Flights
GROUP BY CarrierCode;
GO


-- ==========================================
-- 6. REFERENTIAL INTEGRITY
-- ==========================================

SELECT
    'Missing Aircraft' AS Validation,
    COUNT_BIG(*) AS InvalidRows
FROM dbo.Flights AS f
LEFT JOIN dbo.Aircraft AS a
    ON f.TailNumber = a.TailNumber
WHERE f.TailNumber IS NOT NULL
  AND a.TailNumber IS NULL

UNION ALL

SELECT
    'Missing Origin Airport',
    COUNT_BIG(*)
FROM dbo.Flights AS f
LEFT JOIN dbo.Airports AS a
    ON f.Origin = a.AirportCode
WHERE a.AirportCode IS NULL

UNION ALL

SELECT
    'Missing Destination Airport',
    COUNT_BIG(*)
FROM dbo.Flights AS f
LEFT JOIN dbo.Airports AS a
    ON f.Destination = a.AirportCode
WHERE a.AirportCode IS NULL;
GO


-- ==========================================
-- 7. CHANGE TRACKING VALIDATION
-- ==========================================

SELECT
    CHANGE_TRACKING_CURRENT_VERSION()
        AS CurrentVersion;

SELECT
    OBJECT_NAME(object_id) AS TableName,
    begin_version,
    min_valid_version
FROM sys.change_tracking_tables;
GO