USE OpsDB;
GO

IF OBJECT_ID('dbo.BTSLoadAudit', 'U') IS NULL
BEGIN

    CREATE TABLE dbo.BTSLoadAudit
    (
        LoadAuditID BIGINT IDENTITY(1,1)
            PRIMARY KEY,

        LoadBatchID UNIQUEIDENTIFIER NOT NULL,

        SourceFile VARCHAR(255) NOT NULL,
        CarrierCode VARCHAR(5) NOT NULL,

        DataYear SMALLINT NOT NULL,
        DataMonth TINYINT NOT NULL,

        SourceRows BIGINT NOT NULL,
        StagedRows BIGINT NULL,
        InsertedRows BIGINT NULL,

        LoadStatus VARCHAR(20) NOT NULL,

        StartedAt DATETIME2(3) NOT NULL
            DEFAULT SYSUTCDATETIME(),

        CompletedAt DATETIME2(3) NULL,

        ErrorMessage NVARCHAR(4000) NULL,

        CONSTRAINT CK_BTSLoadAudit_Month
            CHECK (DataMonth BETWEEN 1 AND 12),

        CONSTRAINT CK_BTSLoadAudit_Status
            CHECK
            (
                LoadStatus IN
                (
                    'STARTED',
                    'COMPLETED',
                    'FAILED'
                )
            ),

        CONSTRAINT UQ_BTSLoadAudit_Batch
            UNIQUE (LoadBatchID)
    );

END;
GO

IF NOT EXISTS
(
    SELECT 1
    FROM sys.indexes
    WHERE object_id = OBJECT_ID('dbo.BTSLoadAudit')
    AND name = 'UX_BTSLoadAudit_CompletedMonth'
)
BEGIN

    CREATE UNIQUE NONCLUSTERED INDEX
        UX_BTSLoadAudit_CompletedMonth
    ON dbo.BTSLoadAudit
    (
        CarrierCode,
        DataYear,
        DataMonth
    )
    WHERE LoadStatus = 'COMPLETED';

END;
GO