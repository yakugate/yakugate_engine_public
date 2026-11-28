-- Master numbers for the senders added while the old Admin API still ran
-- (release 1.3.0, 23 Nov 2026, test finding MIG-F3): the twin of
-- migrations/config/mysql/0202_sender_master_numbers_window.sql and the
-- carrier of the Admin API's migration on SQL Server (the engine owns the
-- whole schema there). p13-backend/migrations/0043_sender_master_numbers_window.sql
-- (portal repo) says why: config/0181 copies each company's master number
-- onto its accounts' senders once; this makes the copy again for the accounts
-- and approved senders made or changed since 0181 ran (a day of margin). A
-- sender that has a number keeps it; nothing is changed or removed.
-- admin-twin: 0043_sender_master_numbers_window.sql
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF OBJECT_ID(N'sender_master_numbers', N'U') IS NOT NULL
BEGIN
  DECLARE @since DATETIME2(0) = (SELECT DATEADD(DAY, -1, applied_at) FROM schema_migrations
                                  WHERE version = N'config/0181_sender_master_numbers.sql');
  IF @since IS NOT NULL
  BEGIN
    BEGIN TRAN;

    INSERT INTO [sender_master_numbers] ([account_id], [sender], [master_number], [updated_by])
    SELECT DISTINCT a.[id], CAST(j.[value] AS NVARCHAR(32)), c.[master_number], N'admin/0043'
      FROM [sms_service_config] a
      JOIN [companies] c ON c.[id] = a.[company_id]
     CROSS APPLY OPENJSON(CASE WHEN ISJSON(a.[allowed_sender_ids]) = 1 THEN a.[allowed_sender_ids] ELSE N'[]' END) j
     WHERE c.[master_number] IS NOT NULL AND c.[master_number] <> N''
       AND j.[type] = 1 AND j.[value] <> N'' AND j.[value] <> N'*' AND LEN(j.[value]) <= 32
       AND (a.[created_at] >= @since OR a.[updated_at] >= @since)
       AND NOT EXISTS (SELECT 1 FROM [sender_master_numbers] x
                        WHERE x.[account_id] = a.[id] AND x.[sender] = CAST(j.[value] AS NVARCHAR(32)) COLLATE Latin1_General_100_BIN2);

    INSERT INTO [sender_master_numbers] ([account_id], [sender], [master_number], [updated_by])
    SELECT DISTINCT s.[account_id], s.[sender], c.[master_number], N'admin/0043'
      FROM [sender_ids] s
      JOIN [sms_service_config] a ON a.[id] = s.[account_id]
      JOIN [companies] c ON c.[id] = a.[company_id]
     WHERE s.[status] = 'approved' AND s.[sender] <> N''
       AND c.[master_number] IS NOT NULL AND c.[master_number] <> N''
       AND (s.[created_at] >= @since OR s.[updated_at] >= @since OR a.[created_at] >= @since)
       AND NOT EXISTS (SELECT 1 FROM [sender_master_numbers] x
                        WHERE x.[account_id] = s.[account_id] AND x.[sender] = s.[sender] COLLATE Latin1_General_100_BIN2);

    COMMIT;
  END
END;
