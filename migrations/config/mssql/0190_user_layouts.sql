-- Per-user report layouts (customer scope PR-01 / DM-06; the PO via Saleem,
-- 18 Nov 2026): the twin of migrations/config/mysql/0190_user_layouts.sql and
-- the carrier of the Admin API's migration on SQL Server (the engine owns the
-- whole schema there). p13-backend/migrations/0041_user_layouts.sql says what
-- the table holds.
-- admin-twin: 0041_user_layouts.sql
--
-- The layout is NVARCHAR(MAX) here (SQL Server keeps JSON as text), checked to
-- be JSON. Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF OBJECT_ID(N'user_layouts', N'U') IS NULL AND OBJECT_ID(N'users', N'U') IS NOT NULL
BEGIN
  CREATE TABLE [user_layouts] (
    [user_id] INT NOT NULL,
    [view] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [layout] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [CK_user_layouts_layout] CHECK (ISJSON([layout]) = 1),
    [updated_by] NVARCHAR(382) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_user_layouts_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_user_layouts] PRIMARY KEY ([user_id], [view]),
    CONSTRAINT [fk_user_layouts_user] FOREIGN KEY ([user_id]) REFERENCES [users] ([id]) ON DELETE CASCADE
  );
END;
