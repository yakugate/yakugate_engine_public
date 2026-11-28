-- Per-user report layouts (customer scope PR-01 / DM-06; the PO via Saleem,
-- 18 Nov 2026). The table is the Admin API's:
-- p13-backend/migrations/0041_user_layouts.sql says what it holds (which
-- columns each person sees in the logs, summaries and exports, their names,
-- their order, value labels). Made here too so the engine's migrate can be the
-- first step of a release; whichever runs second finds the table and changes
-- nothing. The gateway reads none of it. The twin is
-- migrations/config/mssql/0190_user_layouts.sql.
--
-- It points at `users` (deleted with the user). On a gateway-only install
-- (no `users` table: the Admin API never ran) nothing is made — the CREATE
-- runs only where `users` is there; the Admin API's own 0041 makes it when it
-- first starts. Additive only; run again, it changes nothing.
SET @yk_users := (SELECT COUNT(*) FROM information_schema.TABLES
                   WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'users');
SET @yk_sql := IF(@yk_users = 0, 'DO 0',
  'CREATE TABLE IF NOT EXISTS user_layouts (
     user_id     INT          NOT NULL,
     `view`      VARCHAR(64)  NOT NULL,
     layout      JSON         NOT NULL,
     updated_by  VARCHAR(191) NULL,
     updated_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
     PRIMARY KEY (user_id, `view`),
     CONSTRAINT fk_user_layouts_user FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE
   ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
PREPARE yk_stmt FROM @yk_sql;
EXECUTE yk_stmt;
DEALLOCATE PREPARE yk_stmt;
