-- Pull vendors (Saleem, 23 Nov 2026): a message queued for a pull vendor
-- carries transport 'pull' (config/0200 says what a pull vendor is). The
-- twin of migrations/queue/mssql/0055_queue_transport_pull.sql.
--
-- The template gains the value at the END, the rest of the column as it was
-- (MySQL changes only the definition). A pull vendor's own queue_<cid> is
-- made from the template after this, so it has the value. Another vendor's
-- queue never holds 'pull': a message moved to it takes that vendor's
-- transport. Run again, it changes nothing.
ALTER TABLE queue_template MODIFY COLUMN transport ENUM('smpp','http','soap','blackhole','pull') NOT NULL;
