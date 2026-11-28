-- A campaign message's usage is booked once (RETEST-F1, 24 Nov 2026). The
-- twin of migrations/config/mssql/0204_usage_once.sql.
--
-- A bulk campaign's row is queued, recorded, and THEN its usage events go on
-- the billing queue (internal/pipeline queueHeld). A bulk-run killed between
-- the two left a message that was sent, recorded and paid from the campaign's
-- hold, but never booked in usage_buckets (about one row a kill). The next
-- owner settles such a row as sent and now queues its usage again; the DB
-- worker books each such event (billing.Event.Once) only when no event of the
-- same message, side and kind was booked before, by this table, in the same
-- transaction as the usage rows. So the usage of a campaign message is booked
-- exactly once, whichever of the two copies is booked first, on any gateway.
--
--   msg_id      the message (its id)
--   side        sell | buy
--   kind        mt | mo | dlr | hlr
--   created_at  when it was booked; the retention role removes rows older
--               than 7 days (a row is settled within minutes of a stop)
--
-- One row a campaign message (not for live traffic). Additive; run again,
-- nothing changes.
CREATE TABLE IF NOT EXISTS usage_once (
  msg_id     CHAR(26)   NOT NULL,
  side       VARCHAR(8) NOT NULL,
  kind       VARCHAR(8) NOT NULL,
  created_at DATETIME   NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (msg_id, side, kind),
  KEY idx_usage_once_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
