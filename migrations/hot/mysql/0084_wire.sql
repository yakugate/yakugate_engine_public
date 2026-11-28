-- ============================================================================
-- 0084_wire.sql — the wire log: every SMPP PDU and every HTTP request and
-- answer of a message, kept when its account or its vendor says so
-- (Saleem, 12 Nov 2026: "i need to see pdu of an sms on smpp and
-- request/response on http for both incoming and outgoing and also dlrs, also
-- in rejected … saved separately … setting for it in accounts and vendors …
-- default is off").
--
-- wire_<company>_<YYYYMMDD>, filed like every record: the company and day of
-- the message it belongs to (billingstore.TableOf), kept and archived with the
-- company's records. One row per PDU or per HTTP exchange, written once.
--
-- side   client = between the client and us (the account's wire_log, config
--                  /0176); vendor = between us and the vendor (the vendor's
--                  wire_log, config/0177)
-- way    in = it came to us; out = we sent it
-- kind   mt | mo | dlr | reject (a refused submit, under its rejects_ id)
-- msg_id the message it is about: an MT (its parts, its receipts), an MO, or
--        a refused submit. request_id: an HTTP submit with many recipients is
--        one row, under its first message and its batch id.
-- SMPP   command, seq, command_status; pdu_hex the whole PDU as it went
--        (header included, cut at 16 KB: pdu_cut); fields the PDU read as
--        JSON (addresses, esm_class, data_coding, UDH or SAR, text, TLVs)
-- HTTP   method, url, headers and bodies as they went; http_status our
--        answer's or theirs. Secrets masked before the row is made; bodies
--        cut at 16 KB (request) and 8 KB (answer).
-- sealed 1 = pdu_hex, fields, url and the bodies are encrypted under the
--        company's key (an all_encrypted company; the Admin API opens them).
--        A pii_masked company's digits are hidden in fields, url and bodies,
--        and the address and text octets of the PDU blanked.
-- wire_id a ULID made with the row: a write that is repeated (the DB worker
--        after a crash) leaves out the rows that are there.
-- ============================================================================
CREATE TABLE IF NOT EXISTS tpl_day_wire (
  id             BIGINT UNSIGNED   NOT NULL AUTO_INCREMENT,
  wire_id        CHAR(26)          NOT NULL,
  msg_id         CHAR(26)          NOT NULL,
  request_id     VARCHAR(64)       DEFAULT NULL,
  part           SMALLINT UNSIGNED DEFAULT NULL,
  kind           ENUM('mt','mo','dlr','reject') NOT NULL,
  side           ENUM('client','vendor') NOT NULL,
  way            ENUM('in','out')  NOT NULL,
  protocol       ENUM('smpp','http') NOT NULL,
  account_id     BIGINT UNSIGNED   DEFAULT NULL,
  vendor_id      BIGINT UNSIGNED   DEFAULT NULL,
  session        VARCHAR(64)       DEFAULT NULL,
  command        VARCHAR(24)       DEFAULT NULL,
  seq            INT UNSIGNED      DEFAULT NULL,
  command_status INT UNSIGNED      DEFAULT NULL,
  pdu_hex        MEDIUMTEXT,
  pdu_cut        TINYINT(1)        NOT NULL DEFAULT 0,
  fields         MEDIUMTEXT,
  method         VARCHAR(8)        DEFAULT NULL,
  url            VARCHAR(2048)     DEFAULT NULL,
  req_headers    TEXT,
  req_body       MEDIUMTEXT,
  req_cut        TINYINT(1)        NOT NULL DEFAULT 0,
  http_status    SMALLINT UNSIGNED DEFAULT NULL,
  resp_headers   TEXT,
  resp_body      MEDIUMTEXT,
  resp_cut       TINYINT(1)        NOT NULL DEFAULT 0,
  sealed         TINYINT(1)        NOT NULL DEFAULT 0,
  took_ms        INT UNSIGNED      DEFAULT NULL,
  deployment_id  VARCHAR(64)       DEFAULT NULL,
  at             DATETIME(3)       NOT NULL,
  created_at     DATETIME          NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_wire (wire_id),
  KEY idx_msg (msg_id),
  KEY idx_request (request_id),
  KEY idx_at (at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
