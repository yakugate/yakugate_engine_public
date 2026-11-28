-- Selling cards per short code (19 Nov 2026): the twin of
-- migrations/config/mysql/0194_sender_rate_cards.sql, which says what it
-- means. sender compares exactly (a binary collation). Run again, it changes
-- nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF OBJECT_ID(N'sender_rate_cards', N'U') IS NULL
BEGIN
  CREATE TABLE [sender_rate_cards] (
    [account_id] BIGINT NOT NULL,
    [sender] NVARCHAR(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [mt_rate_card_id] BIGINT NULL,
    [mo_rate_card_id] BIGINT NULL,
    [updated_by] NVARCHAR(191) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_sender_rate_cards_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_sender_rate_cards_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_sender_rate_cards] PRIMARY KEY ([account_id], [sender])
  );
END;

IF OBJECT_ID(N'route_sender_rate_cards', N'U') IS NULL
BEGIN
  CREATE TABLE [route_sender_rate_cards] (
    [route_id] BIGINT NOT NULL,
    [sender] NVARCHAR(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [rate_card_id] BIGINT NOT NULL,
    [updated_by] NVARCHAR(191) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_route_sender_rate_cards_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_route_sender_rate_cards_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_route_sender_rate_cards] PRIMARY KEY ([route_id], [sender])
  );
END;

IF OBJECT_ID(N'vendor_sender_rate_cards', N'U') IS NULL
BEGIN
  CREATE TABLE [vendor_sender_rate_cards] (
    [vendor_id] BIGINT NOT NULL,
    [sender] NVARCHAR(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [mt_rate_card_id] BIGINT NULL,
    [mo_rate_card_id] BIGINT NULL,
    [updated_by] NVARCHAR(191) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_vendor_sender_rate_cards_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_vendor_sender_rate_cards_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_vendor_sender_rate_cards] PRIMARY KEY ([vendor_id], [sender])
  );
END;
