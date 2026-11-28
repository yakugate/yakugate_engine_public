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

-- The columns as they should be: a NULL type, collation or default keeps
-- the column's own.
DECLARE @want TABLE (tbl SYSNAME NOT NULL, col SYSNAME NOT NULL, typ NVARCHAR(40) NULL, coll SYSNAME NULL, def NVARCHAR(MAX) NULL);
INSERT INTO @want (tbl, col, typ, coll, def) VALUES
  (N'bundle_plans', N'price', NULL, NULL, N'((0.0000))'),
  (N'bundle_plans', N'currency', N'CHAR(3)', NULL, NULL),
  (N'bundles', N'price', NULL, NULL, N'((0.0000))'),
  (N'bundles', N'currency', N'CHAR(3)', NULL, NULL),
  (N'login_block_history', N'block_ref', NULL, N'Latin1_General_100_CI_AS_SC', NULL),
  (N'login_block_history', N'level', N'TINYINT', NULL, NULL),
  (N'monitor_resolved', N'kind', N'NVARCHAR(128)', NULL, NULL),
  (N'monitor_resolved', N'subject', N'NVARCHAR(382)', NULL, NULL),
  (N'monitor_resolved', N'deployment_id', N'NVARCHAR(128)', NULL, NULL),
  (N'monitor_resolved', N'instance', N'NVARCHAR(256)', NULL, NULL),
  (N'monitor_resolved', N'severity', N'NVARCHAR(32)', NULL, NULL),
  (N'monitor_resolved', N'title', N'NVARCHAR(510)', NULL, NULL),
  (N'monitor_resolved', N'note', N'NVARCHAR(1000)', NULL, NULL),
  (N'monitor_resolved', N'resolved_by', N'NVARCHAR(128)', NULL, NULL),
  (N'monitor_resolved', N'resolved_by_name', N'NVARCHAR(256)', NULL, NULL),
  (N'monitor_resolved', N'cleared_by', N'NVARCHAR(128)', NULL, NULL),
  (N'monitor_resolved', N'cleared_why', N'NVARCHAR(32)', NULL, NULL),
  (N'rate_card_rates', N'match_sender', N'NVARCHAR(64)', NULL, NULL),
  (N'rate_card_rates', N'created_by', N'NVARCHAR(382)', NULL, NULL),
  (N'route_sender_rate_cards', N'sender', N'NVARCHAR(64)', NULL, NULL),
  (N'route_sender_rate_cards', N'updated_by', N'NVARCHAR(382)', NULL, NULL),
  (N'sender_master_numbers', N'sender', N'NVARCHAR(64)', NULL, NULL),
  (N'sender_master_numbers', N'master_number', N'NVARCHAR(128)', NULL, NULL),
  (N'sender_master_numbers', N'updated_by', N'NVARCHAR(128)', NULL, NULL),
  (N'sender_msg_types', N'sender', N'NVARCHAR(64)', NULL, NULL),
  (N'sender_msg_types', N'msg_type', N'NVARCHAR(32)', NULL, NULL),
  (N'sender_msg_types', N'updated_by', N'NVARCHAR(128)', NULL, NULL),
  (N'sender_rate_cards', N'sender', N'NVARCHAR(64)', NULL, NULL),
  (N'sender_rate_cards', N'updated_by', N'NVARCHAR(382)', NULL, NULL),
  (N'usage_buckets', N'sender', N'NVARCHAR(40)', NULL, NULL),
  (N'vendor_sender_rate_cards', N'sender', N'NVARCHAR(64)', NULL, NULL),
  (N'vendor_sender_rate_cards', N'updated_by', N'NVARCHAR(382)', NULL, NULL),
  (N'vendor_status_codes', N'retry_on', N'NVARCHAR(16)', NULL, NULL);

-- What follows is the same in the three stores' files: each column of @want
-- that differs from it (type, collation or default) is changed. A key or
-- index that names such a column is dropped first and made again after, as
-- it was (SQL Server will not change the type or collation of a column a key
-- uses, nor widen one a primary key uses); a default on such a column is
-- dropped and made again (with its new text when @want gives one). No
-- foreign key uses these columns. A table that is not there, or a
-- memory-optimized one, is passed over. Run again, it changes nothing.
DECLARE @work TABLE (object_id INT NOT NULL, column_id INT NOT NULL, tbl NVARCHAR(300) NOT NULL, col SYSNAME NOT NULL,
  typ NVARCHAR(40) NOT NULL, coll SYSNAME NULL, nullable BIT NOT NULL, df SYSNAME NULL, df_def NVARCHAR(MAX) NULL,
  PRIMARY KEY (object_id, column_id));
INSERT INTO @work
SELECT c.object_id, c.column_id, QUOTENAME(w.tbl), w.col,
       COALESCE(w.typ, x.cur), COALESCE(w.coll, c.collation_name), c.is_nullable,
       dc.name, COALESCE(w.def, dc.definition)
  FROM @want w
  JOIN sys.tables o ON o.name = w.tbl AND o.is_memory_optimized = 0
  JOIN sys.columns c ON c.object_id = o.object_id AND c.name = w.col
  JOIN sys.types t ON t.user_type_id = c.user_type_id
  LEFT JOIN sys.default_constraints dc ON dc.object_id = c.default_object_id
 CROSS APPLY (SELECT UPPER(t.name) + CASE
        WHEN t.name IN (N'nvarchar', N'nchar') THEN N'(' + CASE WHEN c.max_length = -1 THEN N'MAX' ELSE CAST(c.max_length / 2 AS NVARCHAR(10)) END + N')'
        WHEN t.name IN (N'varchar', N'char') THEN N'(' + CASE WHEN c.max_length = -1 THEN N'MAX' ELSE CAST(c.max_length AS NVARCHAR(10)) END + N')'
        WHEN t.name IN (N'decimal', N'numeric') THEN N'(' + CAST(c.precision AS NVARCHAR(10)) + N',' + CAST(c.scale AS NVARCHAR(10)) + N')'
        ELSE N'' END AS cur) x
 WHERE x.cur <> COALESCE(w.typ, x.cur)
    OR (w.coll IS NOT NULL AND COALESCE(c.collation_name, N'') <> w.coll)
    OR (w.def IS NOT NULL AND COALESCE(dc.definition, N'') <> w.def);

-- The keys and indexes in the way, as they are.
DECLARE @ix TABLE (drop_sql NVARCHAR(MAX) NOT NULL, make_sql NVARCHAR(MAX) NOT NULL, is_pk BIT NOT NULL);
INSERT INTO @ix (drop_sql, make_sql, is_pk)
SELECT CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1
            THEN N'ALTER TABLE ' + tbl.n + N' DROP CONSTRAINT ' + QUOTENAME(i.name) + N';'
            ELSE N'DROP INDEX ' + QUOTENAME(i.name) + N' ON ' + tbl.n + N';' END,
       CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1
            THEN N'ALTER TABLE ' + tbl.n + N' ADD CONSTRAINT ' + QUOTENAME(i.name)
                 + CASE WHEN i.is_primary_key = 1 THEN N' PRIMARY KEY ' ELSE N' UNIQUE ' END + i.type_desc + N' (' + cols.k + N');'
            ELSE N'CREATE ' + CASE WHEN i.is_unique = 1 THEN N'UNIQUE ' ELSE N'' END + i.type_desc + N' INDEX ' + QUOTENAME(i.name)
                 + N' ON ' + tbl.n + N' (' + cols.k + N')'
                 + ISNULL(N' INCLUDE (' + (SELECT STRING_AGG(CAST(QUOTENAME(COL_NAME(ic.object_id, ic.column_id)) AS NVARCHAR(MAX)), N', ')
                                              WITHIN GROUP (ORDER BY ic.index_column_id)
                                         FROM sys.index_columns ic
                                        WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 1) + N')', N'')
                 + ISNULL(N' WHERE ' + i.filter_definition, N'') + N';' END,
       i.is_primary_key
  FROM sys.indexes i
 CROSS APPLY (SELECT QUOTENAME(OBJECT_SCHEMA_NAME(i.object_id)) + N'.' + QUOTENAME(OBJECT_NAME(i.object_id)) AS n) tbl
 CROSS APPLY (SELECT STRING_AGG(CAST(QUOTENAME(COL_NAME(ic.object_id, ic.column_id))
                  + CASE WHEN ic.is_descending_key = 1 THEN N' DESC' ELSE N'' END AS NVARCHAR(MAX)), N', ')
                 WITHIN GROUP (ORDER BY ic.key_ordinal) AS k
                FROM sys.index_columns ic
               WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0) cols
 WHERE i.type IN (1, 2)
   AND EXISTS (SELECT 1 FROM sys.index_columns ic JOIN @work w ON w.object_id = ic.object_id AND w.column_id = ic.column_id
                WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id);

DECLARE @sql NVARCHAR(MAX) = N'';
SELECT @sql = @sql + drop_sql + NCHAR(10) FROM @ix WHERE is_pk = 0;  -- the other indexes before the primary key
SELECT @sql = @sql + drop_sql + NCHAR(10) FROM @ix WHERE is_pk = 1;
SELECT @sql = @sql + N'ALTER TABLE ' + tbl + N' DROP CONSTRAINT ' + QUOTENAME(df) + N';' + NCHAR(10) FROM @work WHERE df IS NOT NULL;
SELECT @sql = @sql + N'ALTER TABLE ' + tbl + N' ALTER COLUMN ' + QUOTENAME(col) + N' ' + typ
     + CASE WHEN coll IS NOT NULL AND (typ LIKE N'%CHAR%' OR typ LIKE N'%TEXT%') THEN N' COLLATE ' + coll ELSE N'' END
     + CASE WHEN nullable = 1 THEN N' NULL' ELSE N' NOT NULL' END + N';' + NCHAR(10) FROM @work;
SELECT @sql = @sql + N'ALTER TABLE ' + tbl + N' ADD CONSTRAINT ' + QUOTENAME(df) + N' DEFAULT ' + df_def + N' FOR ' + QUOTENAME(col) + N';' + NCHAR(10)
  FROM @work WHERE df IS NOT NULL;
SELECT @sql = @sql + make_sql + NCHAR(10) FROM @ix WHERE is_pk = 1;  -- the primary key first
SELECT @sql = @sql + make_sql + NCHAR(10) FROM @ix WHERE is_pk = 0;
IF @sql <> N'' EXEC sys.sp_executesql @sql;

-- The primary key of monitor_resolved (Admin API admin/0039, carried by
-- config/0175) by the base's name.
IF EXISTS (SELECT 1 FROM sys.key_constraints WHERE name COLLATE Latin1_General_100_BIN2 = N'pk_monitor_resolved')
  EXEC sys.sp_rename N'pk_monitor_resolved', N'PK_monitor_resolved', N'OBJECT';

COMMIT;
