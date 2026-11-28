-- Pull vendors (Saleem, 23 Nov 2026): a vendor that fetches our messages from
-- its door on the pull-vendor role (YAKU_PULL_ADDR), N a request, in the shape
-- of a pull dialect. The twin of migrations/config/mssql/0200_pull_vendors.sql.
--
--   vendors.transport          + 'pull' (no host, no HTTP calls, no binds;
--                              its settings in protocol_config: pull_store,
--                              pull_max — internal/provision/pullvendor.go)
--   inbound_endpoints.kind     + 'pull': the door it fetches from (the same
--                              credentials, IP list, rate, own path and
--                              dialect as a DLR / MO door)
--   sms_service_dialects.kind  + 'pull': the request's names and the answer's
--                              shape (internal/pulldialect)
--
-- Each ENUM gains its value at the END, the rest of the column as it was:
-- MySQL changes only the table's definition (no copy, no lock held), and an
-- older build never writes the new value. Run again, it changes nothing.
-- No triggers, no rows written.
ALTER TABLE vendors MODIFY COLUMN transport ENUM('smpp','http','soap','blackhole','pull') NOT NULL;

ALTER TABLE inbound_endpoints MODIFY COLUMN kind ENUM('dlr','mo','pull') NOT NULL;

ALTER TABLE sms_service_dialects MODIFY COLUMN kind ENUM('mt','dlr','mo','pull') NOT NULL DEFAULT 'mt'
  COMMENT 'mt = a client submit API (accounts); dlr / mo = a vendor callback (inbound doors) — config/0128; pull = a pull vendor''s fetch — config/0200';
