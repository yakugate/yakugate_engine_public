-- ============================================================================
-- 0094_search_keys.sql — more searches in the message logs and the summaries,
-- every searched field on a key (Saleem, 25 Nov 2026: "we need to add more
-- search options in logs and summaries", then "all fields being searched be
-- indexed"). The twin of migrations/hot/mssql/0094_search_keys.sql.
--
-- The logs (day tables, made from these templates):
--
--   mt_       idx_net_at    (mcc, mnc, accepted_at)        country / network
--             idx_proto_at  (client_protocol, accepted_at) HTTP or SMPP
--             idx_parts_at  (segments, accepted_at)        one part or many
--             idx_enc_at    (encoding, accepted_at)        gsm7 / ucs2 / latin1
--   mo_       idx_err_at    (error_code, received_at)      error code
--             idx_net_at, idx_proto_at (vendor_protocol, received_at),
--             idx_parts_at, idx_enc_at                     as on mt_
--   rejects_  idx_net_at, idx_proto_at (client_protocol, rejected_at),
--             idx_parts_at (parts, rejected_at)
--   sub_      idx_code_msg  (code, msg_id)        an outgoing message by a
--   dlr_      idx_err_msg   (error_code, msg_id)  vendor answer's or a
--                                                 receipt's code
--
-- On the TEMPLATES only, as hot/0081 did: a day table made from now on has
-- the keys (CREATE TABLE LIKE). The days made before are NOT altered here: on
-- a day of millions each key is minutes of disk work on a store that is
-- taking traffic. Their searches work, only slower, until they leave the hot
-- store or are given the keys by hand, in a quiet hour, one table at a time:
-- yakugate console → Gateway → "Search keys for past days" (it runs
-- SET SESSION lock_wait_timeout = 10, then ALTER TABLE … ADD KEY …,
-- ALGORITHM=INPLACE, LOCK=NONE: writes go on while it runs).
--
-- Write cost: a new mt_ and mo_ row updates 4 and 5 more keys, a sub_ and a
-- dlr_ row one more each. Measure the rig before and after (load-test.md).
--
-- The summaries:
--
--   summary_dlr, summary_rejects gain mcc, mnc (the message's network, '' =
--   not known: a row counted before this, by an engine older than it, or a
--   refusal before the network was found), each in the table's unique key uq
--   right after vendor_id (summary_rejects: after account_id), as summary_mt
--   keeps them. The column that comes second is added in the statement that
--   rebuilds uq, so the table is never without its key.
--   All five summaries get idx_sender (sender_id, bucket_start) and idx_net
--   (mcc, mnc, bucket_start): a sender's or a network's rows without reading
--   every account's.
--
-- Rebuilding uq locks summary_dlr and summary_rejects while it runs, and
-- each new key reads its summary once: run the upgrade in a quiet window, as
-- hot/0088 and hot/0090. One column or one key per statement: run again,
-- MySQL says the column or key is there (1060, 1061) and the statement is
-- passed.
-- ============================================================================
ALTER TABLE tpl_day_mt ADD KEY idx_net_at (mcc, mnc, accepted_at);
ALTER TABLE tpl_day_mt ADD KEY idx_proto_at (client_protocol, accepted_at);
ALTER TABLE tpl_day_mt ADD KEY idx_parts_at (segments, accepted_at);
ALTER TABLE tpl_day_mt ADD KEY idx_enc_at (encoding, accepted_at);

ALTER TABLE tpl_day_mo ADD KEY idx_err_at (error_code, received_at);
ALTER TABLE tpl_day_mo ADD KEY idx_net_at (mcc, mnc, received_at);
ALTER TABLE tpl_day_mo ADD KEY idx_proto_at (vendor_protocol, received_at);
ALTER TABLE tpl_day_mo ADD KEY idx_parts_at (segments, received_at);
ALTER TABLE tpl_day_mo ADD KEY idx_enc_at (encoding, received_at);

ALTER TABLE tpl_day_rejects ADD KEY idx_net_at (mcc, mnc, rejected_at);
ALTER TABLE tpl_day_rejects ADD KEY idx_proto_at (client_protocol, rejected_at);
ALTER TABLE tpl_day_rejects ADD KEY idx_parts_at (parts, rejected_at);

ALTER TABLE tpl_day_sub ADD KEY idx_code_msg (code, msg_id);
ALTER TABLE tpl_day_dlr ADD KEY idx_err_msg (error_code, msg_id);

ALTER TABLE summary_dlr ADD COLUMN mcc VARCHAR(3) NOT NULL DEFAULT '' AFTER vendor_id;
ALTER TABLE summary_dlr ADD COLUMN mnc VARCHAR(3) NOT NULL DEFAULT '' AFTER mcc,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, vendor_id, mcc, mnc, sender_id, msg_type, bulk_id, stat, error_code);
ALTER TABLE summary_rejects ADD COLUMN mcc VARCHAR(3) NOT NULL DEFAULT '' AFTER account_id;
ALTER TABLE summary_rejects ADD COLUMN mnc VARCHAR(3) NOT NULL DEFAULT '' AFTER mcc,
  DROP INDEX uq,
  ADD UNIQUE KEY uq (bucket_start, account_id, mcc, mnc, sender_id, msg_type, bulk_id, channel, reason_code);

ALTER TABLE summary_mt ADD KEY idx_sender (sender_id, bucket_start);
ALTER TABLE summary_mt ADD KEY idx_net (mcc, mnc, bucket_start);
ALTER TABLE summary_mo ADD KEY idx_sender (sender_id, bucket_start);
ALTER TABLE summary_mo ADD KEY idx_net (mcc, mnc, bucket_start);
ALTER TABLE summary_dlr ADD KEY idx_sender (sender_id, bucket_start);
ALTER TABLE summary_dlr ADD KEY idx_net (mcc, mnc, bucket_start);
ALTER TABLE summary_rejects ADD KEY idx_sender (sender_id, bucket_start);
ALTER TABLE summary_rejects ADD KEY idx_net (mcc, mnc, bucket_start);
ALTER TABLE summary_lookup ADD KEY idx_sender (sender_id, bucket_start);
ALTER TABLE summary_lookup ADD KEY idx_net (mcc, mnc, bucket_start);
