-- Every login block, and how it ended (Saleem, 12 Nov 2026: "i need to see
-- lifted login blocks as well in history, each login block should come with
-- all necessary details"; "keep history of unblocks whether auto or from
-- portal"; "dont auto delete"). The twin of
-- migrations/config/mssql/0178_login_block_history.sql.
--
-- The gateway blocks a login, a token, an address or a vendor's door after
-- failed logins (internal/lockout) and lets go by itself when the block's time
-- is over. A person may lift it sooner: the portal's Login Blocks screen (the
-- Admin API asks each gateway's POST /admin/unblock, naming the person and the
-- reason), or the admin key alone. The gateway writes one row the moment a
-- block starts, and marks it lifted when it lifts it. A row not lifted ended
-- by itself at until_at (or holds still, until then). Rows are never deleted.
--
-- block_ref  the block's reference, as GET /admin/blocks lists it
--            (lockout.Ref of its key): the same block is found by it
-- kind       login (an HTTP login) | smpp (an SMPP system_id) | token |
--            address | door (a vendor's receipt or MO door) | other
-- reason     address: failures (too many failed logins from it) | guessing
--            (several different logins tried from it); else NULL
-- value      the login name, the address, or the door (vendor:kind); NULL for
--            a token (never kept), whose hint is who it says it is
-- address    where the failed attempt that started it came from
-- tried      the logins tried from that address in the minute before, as a
--            JSON list (a token as "token #<ref>"); never a password
-- door       http | smpp | dlr | mo: which edge refused the attempts
-- shared     1 = the block was kept where every process of the deployment
--            sees it (Redis): a lift reaches it on any of them
-- lift_via   portal (a person, through the Admin API) | admin_key (a call
--            straight at the gateway); lifted_by the person ("name <email>")
CREATE TABLE IF NOT EXISTS login_block_history (
  id             BIGINT UNSIGNED  NOT NULL AUTO_INCREMENT,
  block_ref      CHAR(24)         NOT NULL,
  kind           VARCHAR(16)      NOT NULL,
  reason         VARCHAR(16)      DEFAULT NULL,
  value          VARCHAR(190)     DEFAULT NULL,
  hint           VARCHAR(64)      DEFAULT NULL,
  account        VARCHAR(64)      DEFAULT NULL,
  address        VARCHAR(64)      DEFAULT NULL,
  tried          TEXT,
  door           VARCHAR(8)       DEFAULT NULL,
  vendor         VARCHAR(64)      DEFAULT NULL,
  level          TINYINT UNSIGNED NOT NULL DEFAULT 1,
  lasts_sec      INT UNSIGNED     DEFAULT NULL,
  shared         TINYINT(1)       NOT NULL DEFAULT 0,
  deployment_id  VARCHAR(64)      DEFAULT NULL,
  role           VARCHAR(32)      DEFAULT NULL,
  host           VARCHAR(128)     DEFAULT NULL,
  started_at     DATETIME(3)      NOT NULL,
  until_at       DATETIME(3)      NOT NULL,
  lifted_at      DATETIME(3)      DEFAULT NULL,
  lift_via       VARCHAR(16)      DEFAULT NULL,
  lifted_by      VARCHAR(190)     DEFAULT NULL,
  lift_reason    VARCHAR(255)     DEFAULT NULL,
  lifted_on      VARCHAR(64)      DEFAULT NULL,
  PRIMARY KEY (id),
  KEY ix_lbh_ref (block_ref, lifted_at),
  KEY ix_lbh_started (started_at),
  KEY ix_lbh_value (value)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
