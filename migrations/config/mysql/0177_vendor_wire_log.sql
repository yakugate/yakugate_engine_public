-- A vendor keeps its wire log (Saleem, 12 Nov 2026: "in order to save vendor
-- side we must enable it on vendor … default is off"). The twin of
-- migrations/config/mssql/0177_vendor_wire_log.sql.
--
-- 1 = every SMPP PDU and HTTP exchange between us and this vendor is kept in
-- wire_<company>_<day> (hot/0084), filed with the message it is about: our
-- submits and its answers, its receipts and MO and our answers (a receipt
-- that matches no message is not kept). 0 (the default) = none. Operators
-- only, at both doors. The client side is the account's switch (config/0176).
ALTER TABLE vendors ADD COLUMN wire_log TINYINT(1) NOT NULL DEFAULT 0;
