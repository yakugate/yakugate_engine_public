-- A master number for each sender of an account (17 Nov 2026): the twin of
-- migrations/config/mysql/0181_sender_master_numbers.sql, which says what it
-- means. sender compares exactly (a binary collation). Run again, it changes
-- nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF OBJECT_ID(N'sender_master_numbers', N'U') IS NULL
BEGIN
  CREATE TABLE [sender_master_numbers] (
    [account_id] BIGINT NOT NULL,
    [sender] NVARCHAR(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [master_number] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [updated_by] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_sender_master_numbers_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_sender_master_numbers_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_sender_master_numbers] PRIMARY KEY ([account_id], [sender])
  );
  CREATE INDEX [idx_sender_master] ON [sender_master_numbers] ([master_number]);
END;

INSERT INTO [sender_master_numbers] ([account_id], [sender], [master_number], [updated_by])
SELECT DISTINCT a.[id], CAST(j.[value] AS NVARCHAR(32)), c.[master_number], N'config/0181'
  FROM [sms_service_config] a
  JOIN [companies] c ON c.[id] = a.[company_id]
 CROSS APPLY OPENJSON(CASE WHEN ISJSON(a.[allowed_sender_ids]) = 1 THEN a.[allowed_sender_ids] ELSE N'[]' END) j
 WHERE c.[master_number] IS NOT NULL AND c.[master_number] <> N''
   AND j.[type] = 1 AND j.[value] <> N'' AND j.[value] <> N'*' AND LEN(j.[value]) <= 32
   AND NOT EXISTS (SELECT 1 FROM [sender_master_numbers] x
                    WHERE x.[account_id] = a.[id] AND x.[sender] = CAST(j.[value] AS NVARCHAR(32)) COLLATE Latin1_General_100_BIN2);

INSERT INTO [sender_master_numbers] ([account_id], [sender], [master_number], [updated_by])
SELECT DISTINCT s.[account_id], s.[sender], c.[master_number], N'config/0181'
  FROM [sender_ids] s
  JOIN [sms_service_config] a ON a.[id] = s.[account_id]
  JOIN [companies] c ON c.[id] = a.[company_id]
 WHERE s.[status] = 'approved' AND s.[sender] <> N''
   AND c.[master_number] IS NOT NULL AND c.[master_number] <> N''
   AND NOT EXISTS (SELECT 1 FROM [sender_master_numbers] x
                    WHERE x.[account_id] = s.[account_id] AND x.[sender] = s.[sender] COLLATE Latin1_General_100_BIN2);

COMMIT;
