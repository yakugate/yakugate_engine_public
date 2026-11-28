-- bulk_rows.quote as NVARCHAR(MAX) (bulk campaigns, 19 Nov 2026; agent
-- E-bulk): the staged quote is the one a live message's queue row carries;
-- with a receipt price it is longer than 400. The default constraint is
-- dropped and made again around the change (SQL Server refuses to change a
-- column a default names). The twin of
-- migrations/campaign/mysql/0003_bulk_rows_quote_text.sql.
--
-- Run again without harm: nothing is done once the column is MAX.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'bulk_rows', N'quote') <> -1
BEGIN
  IF OBJECT_ID(N'DF_bulk_rows_quote', N'D') IS NOT NULL
    ALTER TABLE [bulk_rows] DROP CONSTRAINT [DF_bulk_rows_quote];
  ALTER TABLE [bulk_rows] ALTER COLUMN [quote] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NOT NULL;
  ALTER TABLE [bulk_rows] ADD CONSTRAINT [DF_bulk_rows_quote] DEFAULT (N'') FOR [quote];
END;
