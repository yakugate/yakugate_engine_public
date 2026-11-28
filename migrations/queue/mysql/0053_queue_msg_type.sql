-- The transaction type rides the queued message (customer scope, Saleem 18 Nov
-- 2026): stamped when the message is accepted (sender_msg_types,
-- config/0183), it must still be there when the vendor role takes the
-- message, so the summaries and the money booked at submission and delivery
-- carry it. A Redis queue keeps the whole message; a MySQL queue row keeps
-- its columns, so it gets one more. The twin of the mssql file of the same
-- name.
--
--   msg_type  'T' | 'P'; '' = not stamped (a row queued by an older engine),
--             read as transactional.
--
-- On the template: every vendor's queue table is brought up to it when the
-- gateway starts (syncCloneColumns). Additive only; re-runnable (MySQL says
-- the column is there and the statement is passed).
ALTER TABLE queue_template ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '';

-- The incoming queue too: an MO's record is written by its delivery when the
-- write at intake failed, from this row, so the row keeps its short code's
-- type. mo_queue was made LIKE mo_template and is not kept in step with it,
-- so both get the column.
ALTER TABLE mo_template ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '';
ALTER TABLE mo_queue ADD COLUMN msg_type CHAR(1) NOT NULL DEFAULT '';
