-- The outgoing log's two searches that timed out on production (10 Nov 2026):
-- the twin of the mysql file of the same name, which says why. On the
-- templates only: a day table made from now on has the keys (the cloner
-- copies the template's indexes); days made before keep theirs. Run again, it
-- changes nothing. One day by hand, in a quiet hour (ONLINE needs Enterprise
-- or Developer; without it the table is locked while it runs):
--
--   CREATE INDEX [idx_status_final] ON [dlr_<company>_<YYYYMMDD>] ([status], [final_of]) WITH (ONLINE = ON);
--   CREATE INDEX [idx_vendor_msgid] ON [sub_<company>_<YYYYMMDD>] ([vendor_id], [msg_id]) WITH (ONLINE = ON);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_dlr') AND name = N'idx_status_final')
  CREATE INDEX [idx_status_final] ON [tpl_day_dlr] ([status], [final_of]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_sub') AND name = N'idx_vendor_msgid')
  CREATE INDEX [idx_vendor_msgid] ON [tpl_day_sub] ([vendor_id], [msg_id]);
