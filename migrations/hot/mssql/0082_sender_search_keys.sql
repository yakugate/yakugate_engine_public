-- Search the outgoing and rejected logs by sender (11 Nov 2026): the twin of
-- the mysql file of the same name, which says why. The clustered key (id)
-- rides in each index, so one sender's rows come newest first off it. On the
-- templates only: day tables made from now on have the keys; days made
-- before keep theirs. Run again, it changes nothing. One day by hand
-- (ONLINE needs Enterprise or Developer):
--
--   CREATE INDEX [idx_sender] ON [mt_<company>_<YYYYMMDD>] ([sender]) WITH (ONLINE = ON);
--   CREATE INDEX [idx_sender] ON [rejects_<company>_<YYYYMMDD>] ([sender_id]) WITH (ONLINE = ON);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mt') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [tpl_day_mt] ([sender]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_rejects') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [tpl_day_rejects] ([sender_id]);
