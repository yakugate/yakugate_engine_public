-- Every repeat refusal of a part sent again is a sub_ row of its own (NEWC-F2,
-- Saleem 24 Nov 2026): the twin of migrations/hot/mysql/
-- 0092_sub_answer_sent_at.sql, which says why. On the template only: the
-- cloner copies the template's indexes, so day tables made from now on have
-- the new key and older days keep theirs (the writer reads which a table has,
-- RecordStore.subKeyAt). Filtered to MySQL's rule for a nullable column in a
-- unique key (a NULL is never a copy; the writers never write one, and their
-- NOT EXISTS reads two NULLs as the same). Run again, it changes nothing.
IF NOT EXISTS (SELECT 1 FROM sys.indexes i
    JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
    JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
  WHERE i.object_id = OBJECT_ID(N'tpl_day_sub') AND i.name = N'uq_answer' AND c.name = N'sent_at')
BEGIN
  IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_sub') AND name = N'uq_answer')
    DROP INDEX [uq_answer] ON [tpl_day_sub];
  CREATE UNIQUE INDEX [uq_answer] ON [tpl_day_sub] ([msg_id], [part], [attempt], [result], [sent_at]) WHERE [sent_at] IS NOT NULL;
END
