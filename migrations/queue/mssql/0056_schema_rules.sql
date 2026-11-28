-- SQL Server only: the tables added in 1.2.2 and 1.3.0 brought in line with
-- the SQL Server schema rules (release 1.3.0 night, 23 Nov 2026, test finding
-- REGB-F9: internal/dal/mssql TestSchemaParity, a fresh MySQL install against
-- a fresh SQL Server one). Their hand-written SQL Server files missed:
--   - the text widths rule of 2 Nov 2026 (config/0170, queue/0049, hot/0075):
--     NVARCHAR(n) is NVARCHAR(2n), n characters of any kind (an emoji is two
--     UTF-16 units), so a sender, a name or a note that fits on MySQL fits
--     here too;
--   - the collation of a text column (Latin1_General_100_CI_AS_SC, as
--     MySQL's case-blind one), types and defaults as schemagen.Map gives
--     them, and primary keys named PK_<table>.
-- Left as it is (needs a check first, not a release-night change): msg_type
-- NVARCHAR(1) where MySQL has CHAR(1) (queue templates, mo_queue, the
-- summaries, the day templates, usage_buckets): it is in the summaries' and
-- usage_buckets' keys, which the writers match by a Unicode parameter, so a
-- change of type is a question of how those lookups use the key.
-- The twin of the same-named MySQL file, which does nothing (MySQL is the
-- reference). One batch, one transaction.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

-- Nothing of the queue store's own differs but msg_type (left as it is,
-- above) and a key's name.

-- The primary key of smpp_part_resend (queue/0052) by the base's name.
IF EXISTS (SELECT 1 FROM sys.key_constraints WHERE name COLLATE Latin1_General_100_BIN2 = N'pk_smpp_part_resend')
  EXEC sys.sp_rename N'pk_smpp_part_resend', N'PK_smpp_part_resend', N'OBJECT';

COMMIT;
