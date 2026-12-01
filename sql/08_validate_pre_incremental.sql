USE OpsDB;
GO

-- 1. Current Change Tracking watermark

SELECT
    CHANGE_TRACKING_CURRENT_VERSION()
        AS CurrentVersion;


-- 2. Minimum valid Change Tracking versions

SELECT
    OBJECT_NAME(object_id) AS TableName,
    begin_version,
    min_valid_version,
    CHANGE_TRACKING_MIN_VALID_VERSION(object_id)
        AS MinimumValidVersion
FROM sys.change_tracking_tables;


-- 3. Source table row counts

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


-- 4. Monthly flight distribution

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


-- 5. Load audit history

SELECT *
FROM dbo.BTSLoadAudit;


-- 6. Existing unprocessed flight changes

SELECT
    SYS_CHANGE_OPERATION AS ChangeOperation,
    COUNT_BIG(*) AS ChangeCount
FROM CHANGETABLE(
    CHANGES dbo.Flights, 0
) AS CT
GROUP BY SYS_CHANGE_OPERATION;