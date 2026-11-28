-- The incoming log's status filter (11 Nov 2026): the twin of the mysql file
-- of the same name, which says why. On the template only: day tables made from
-- now on have the key; days made before keep theirs. Run again, it changes
-- nothing. One day by hand (ONLINE needs Enterprise or Developer):
--
--   CREATE INDEX [idx_result_final] ON [mo_sub_<company>_<YYYYMMDD>] ([result], [final_of]) WITH (ONLINE = ON);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mo_sub') AND name = N'idx_result_final')
  CREATE INDEX [idx_result_final] ON [tpl_day_mo_sub] ([result], [final_of]);
