USE OpsDB;
GO

-- ==========================================
-- Create staging schema
-- ==========================================

IF SCHEMA_ID('stg') IS NULL
BEGIN
    EXEC('CREATE SCHEMA stg');
END;
GO

-- ==========================================
-- Create BTS staging table
-- ==========================================

IF OBJECT_ID('stg.BTSFlights', 'U') IS NULL
BEGIN

    CREATE TABLE stg.BTSFlights
    (
        StagingID BIGINT IDENTITY(1,1)
            NOT NULL,

        FlightDate DATE NOT NULL,
        CarrierCode VARCHAR(5) NOT NULL,
        FlightNumber VARCHAR(10) NULL,
        TailNumber VARCHAR(12) NULL,

        Origin CHAR(3) NOT NULL,
        OriginCityName VARCHAR(200) NULL,
        OriginState CHAR(2) NULL,

        Destination CHAR(3) NOT NULL,
        DestCityName VARCHAR(200) NULL,
        DestState CHAR(2) NULL,

        CRSDepTime SMALLINT NULL,
        DepTime SMALLINT NULL,
        CRSArrTime SMALLINT NULL,
        ArrTime SMALLINT NULL,

        DepDelay DECIMAL(10,2) NULL,
        ArrDelay DECIMAL(10,2) NULL,

        Cancelled BIT NULL,
        Diverted BIT NULL,

        CarrierDelay DECIMAL(10,2) NULL,
        WeatherDelay DECIMAL(10,2) NULL,
        NASDelay DECIMAL(10,2) NULL,
        SecurityDelay DECIMAL(10,2) NULL,
        LateAircraftDelay DECIMAL(10,2) NULL,

        SourceFile VARCHAR(255) NOT NULL,
        LoadBatchID UNIQUEIDENTIFIER NOT NULL,

        LoadedAt DATETIME2(3) NOT NULL
            DEFAULT SYSUTCDATETIME(),

        CONSTRAINT PK_BTSFlights_Staging
            PRIMARY KEY CLUSTERED (StagingID)
    );

END;
GO

-- ==========================================
-- Create staging index
-- ==========================================

IF NOT EXISTS
(
    SELECT 1
    FROM sys.indexes
    WHERE object_id = OBJECT_ID('stg.BTSFlights')
    AND name = 'IX_BTSFlights_LoadBatchID'
)
BEGIN

    CREATE NONCLUSTERED INDEX
        IX_BTSFlights_LoadBatchID
    ON stg.BTSFlights
    (
        LoadBatchID
    );

END;
GO