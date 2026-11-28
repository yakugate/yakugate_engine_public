-- Selling cards per short code (Saleem, 19 Nov 2026). The twin of
-- migrations/config/mssql/0194_sender_rate_cards.sql.
--
-- A price for one short code is no longer a rate-card setting: the rate
-- rows' match_sender (config/0186) is retired — the column stays (an applied
-- migration is never edited), nothing writes it, and a row that carries one
-- prices nothing. Instead a short code may have cards of its own:
--
--   sender_rate_cards        each short code of an ACCOUNT: an MT selling
--                            card and an MO selling card (NULL = none). A
--                            row with both NULL is not kept (deleted).
--   route_sender_rate_cards  each short code of a ROUTING RULE: one selling
--                            card of the rule's direction (an MT rule an MT
--                            card, an MO rule an MO card; the short code of
--                            an incoming message is its destination).
--
--   vendor_sender_rate_cards each short code of a VENDOR (its own
--                            short_codes, config/0161): an MT buying card
--                            and an MO buying card (NULL = none). A row with
--                            both NULL is not kept. A short code taken from
--                            the vendor's short_codes drops its row.
--   (a rule's plan vendor's buying card per short code of that vendor is in
--   routes.send_plan: sender_buy_cards, no table.)
--
-- The card that prices a message, first that prices it:
--   MT: the rule's card for the message's short code, the account's MT card
--       for it, the plan vendor's card, the rule's card, the account's
--       default (each Promotional or not by the message's type), none.
--   MO: the MO rule's card for the short code, the account's MO card for it,
--       then the MO order as before.
-- A short code's card prices the message whatever its transaction type.
-- What the vendor charges (buying), first that prices it:
--   MT: the plan vendor's card for the short code SENT to the vendor (the
--       sender after the rule's rewrite), the vendor's MT card for it, then
--       the buy order as before (the plan vendor's, the rule's, the
--       vendor's default).
--   MO: the vendor's MO card for the short code (the destination), then the
--       buy order as before.
--
--   sender  exact, as the gateway matches senders (utf8mb4_bin); one of the
--           account's short codes (both doors check it). A sender taken
--           from the account drops its rows in both tables.
--
-- Run again, it changes nothing. Additive only.
CREATE TABLE IF NOT EXISTS sender_rate_cards (
  account_id       BIGINT UNSIGNED NOT NULL,
  sender           VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  mt_rate_card_id  INT UNSIGNED NULL DEFAULT NULL,
  mo_rate_card_id  INT UNSIGNED NULL DEFAULT NULL,
  updated_by       VARCHAR(191) NULL,
  created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (account_id, sender)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS route_sender_rate_cards (
  route_id      BIGINT UNSIGNED NOT NULL,
  sender        VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  rate_card_id  INT UNSIGNED NOT NULL,
  updated_by    VARCHAR(191) NULL,
  created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (route_id, sender)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS vendor_sender_rate_cards (
  vendor_id        BIGINT UNSIGNED NOT NULL,
  sender           VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  mt_rate_card_id  INT UNSIGNED NULL DEFAULT NULL,
  mo_rate_card_id  INT UNSIGNED NULL DEFAULT NULL,
  updated_by       VARCHAR(191) NULL,
  created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (vendor_id, sender)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
