-- The transaction type of each sender of an account (18 Nov 2026): the twin of
-- migrations/config/mysql/0183_sender_msg_types.sql, which says what it
-- means. sender compares exactly (a binary collation). Run again, it changes
-- nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF OBJECT_ID(N'sender_msg_types', N'U') IS NULL
BEGIN
  CREATE TABLE [sender_msg_types] (
    [account_id] BIGINT NOT NULL,
    [sender] NVARCHAR(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [msg_type] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_sender_msg_types_msg_type] DEFAULT (N'transactional'),
    [updated_by] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_sender_msg_types_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_sender_msg_types_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_sender_msg_types] PRIMARY KEY ([account_id], [sender])
  );
END;

INSERT INTO [sender_msg_types] ([account_id], [sender], [msg_type], [updated_by])
SELECT DISTINCT a.[id], CAST(j.[value] AS NVARCHAR(32)), N'transactional', N'config/0183'
  FROM [sms_service_config] a
 CROSS APPLY OPENJSON(CASE WHEN ISJSON(a.[allowed_sender_ids]) = 1 THEN a.[allowed_sender_ids] ELSE N'[]' END) j
 WHERE j.[type] = 1 AND j.[value] <> N'' AND j.[value] <> N'*' AND LEN(j.[value]) <= 32
   AND NOT EXISTS (SELECT 1 FROM [sender_msg_types] x
                    WHERE x.[account_id] = a.[id] AND x.[sender] = CAST(j.[value] AS NVARCHAR(32)) COLLATE Latin1_General_100_BIN2);

INSERT INTO [sender_msg_types] ([account_id], [sender], [msg_type], [updated_by])
SELECT DISTINCT s.[account_id], s.[sender], N'transactional', N'config/0183'
  FROM [sender_ids] s
 WHERE s.[status] = 'approved' AND s.[account_id] IS NOT NULL AND s.[sender] <> N''
   AND NOT EXISTS (SELECT 1 FROM [sender_msg_types] x
                    WHERE x.[account_id] = s.[account_id] AND x.[sender] = s.[sender] COLLATE Latin1_General_100_BIN2);

COMMIT;
