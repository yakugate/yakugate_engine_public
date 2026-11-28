-- Pull vendors (Saleem, 23 Nov 2026): the twin of
-- migrations/queue/mysql/0055_queue_transport_pull.sql, which says what it
-- means. The template's check gains 'pull' (VARCHAR(9) holds it); a pull
-- vendor's queue table cloned after this copies the check. Run again, it
-- changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM sys.check_constraints
                WHERE name = N'CK_queue_template_transport' AND definition LIKE N'%pull%')
BEGIN
  BEGIN TRAN;
  IF OBJECT_ID(N'CK_queue_template_transport', N'C') IS NOT NULL
    ALTER TABLE [queue_template] DROP CONSTRAINT [CK_queue_template_transport];
  ALTER TABLE [queue_template] ADD CONSTRAINT [CK_queue_template_transport] CHECK ([transport] IN ('smpp', 'http', 'soap', 'blackhole', 'pull'));
  COMMIT;
END;
