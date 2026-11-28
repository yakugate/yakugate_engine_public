-- A long message's parts waiting to be sent again (14 Nov 2026): the twin of
-- the mysql file of the same name, which says what the table holds.
-- Additive only: one new table. Re-runnable.
IF OBJECT_ID(N'smpp_part_resend', N'U') IS NULL
CREATE TABLE [smpp_part_resend] (
  [msg_id]      CHAR(26) COLLATE Latin1_General_100_BIN2 NOT NULL,
  [vendor_id]   BIGINT NOT NULL,
  [owner]       NVARCHAR(256) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [claim_until] DATETIME2(3) NOT NULL,
  [state]       NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [updated_at]  DATETIME2(3) NOT NULL,
  CONSTRAINT [pk_smpp_part_resend] PRIMARY KEY ([msg_id])
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_vendor_claim' AND object_id = OBJECT_ID(N'smpp_part_resend'))
CREATE INDEX [idx_vendor_claim] ON [smpp_part_resend] ([vendor_id], [claim_until]);
