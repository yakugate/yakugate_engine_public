-- SMS bundles on the record of the charging moment (18 Nov 2026): the twin of
-- migrations/hot/mysql/0087_bundle_cols.sql, which says what each column
-- holds. The day tables made before get the columns from the template at
-- start (schema_clones). Run again, it changes nothing.
IF COL_LENGTH(N'tpl_day_mt', N'bundle_id') IS NULL ALTER TABLE [tpl_day_mt] ADD [bundle_id] BIGINT NULL;
IF COL_LENGTH(N'tpl_day_mt', N'bundle_units') IS NULL ALTER TABLE [tpl_day_mt] ADD [bundle_units] INT NULL;
IF COL_LENGTH(N'tpl_day_mt', N'bundle_left') IS NULL ALTER TABLE [tpl_day_mt] ADD [bundle_left] BIGINT NULL;
IF COL_LENGTH(N'tpl_day_sub', N'bundle_id') IS NULL ALTER TABLE [tpl_day_sub] ADD [bundle_id] BIGINT NULL;
IF COL_LENGTH(N'tpl_day_sub', N'bundle_units') IS NULL ALTER TABLE [tpl_day_sub] ADD [bundle_units] INT NULL;
IF COL_LENGTH(N'tpl_day_sub', N'bundle_left') IS NULL ALTER TABLE [tpl_day_sub] ADD [bundle_left] BIGINT NULL;
IF COL_LENGTH(N'tpl_day_dlr', N'bundle_id') IS NULL ALTER TABLE [tpl_day_dlr] ADD [bundle_id] BIGINT NULL;
IF COL_LENGTH(N'tpl_day_dlr', N'bundle_units') IS NULL ALTER TABLE [tpl_day_dlr] ADD [bundle_units] INT NULL;
IF COL_LENGTH(N'tpl_day_dlr', N'bundle_left') IS NULL ALTER TABLE [tpl_day_dlr] ADD [bundle_left] BIGINT NULL;
