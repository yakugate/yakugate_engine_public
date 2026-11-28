package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
)

// The console's "Search keys for past days" on SQL Server (dal/daykeys.go,
// hot/0094, 25 Nov 2026; MySQL's daykeys.go): the day tables made before
// hot/0094 lack its search keys; they are listed from sys.indexes and given
// the keys one table at a time. ONLINE = ON (writes go on while a key is
// made) only where the edition can: Enterprise and Developer (EngineEdition
// 3), Azure SQL (5, 8). Elsewhere (Standard, Express) a key is made plainly,
// and the table is locked for writes while it runs: the console says so
// before it asks.

func dayKeysInList(n int) string {
	ps := make([]string, n)
	for i := range ps {
		ps[i] = fmt.Sprintf("@p%d", i+1)
	}
	return strings.Join(ps, ", ")
}

var (
	stDayKeysTables = SchemaStmts.Add("schema.day_keys_tables", `SELECT name FROM sys.tables
		WHERE name LIKE 'tpl\_day\_%' ESCAPE '\' OR name LIKE 'mt\_%' ESCAPE '\' OR name LIKE 'mo\_%' ESCAPE '\'
		   OR name LIKE 'rejects\_%' ESCAPE '\' OR name LIKE 'sub\_%' ESCAPE '\' OR name LIKE 'dlr\_%' ESCAPE '\'`, false)
	stDayKeysColumns = SchemaStmts.Add("schema.day_keys_columns", `SELECT o.name, i.name, c.name
		FROM sys.tables o
		JOIN sys.indexes i ON i.object_id = o.object_id
		JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0
		JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
		WHERE i.name IN (`+dayKeysInList(len(dal.DaySearchKeyNames()))+`)
		ORDER BY o.name, i.name, ic.key_ordinal`, false)
	stDayKeysEdition = SchemaStmts.Add("schema.day_keys_edition", `SELECT TOP (1) CAST(SERVERPROPERTY('EngineEdition') AS INT),
		CONVERT(NVARCHAR(128), SERVERPROPERTY('Edition'))`, false)
)

// dayKeys is the hot store on a handle the console opened and closes.
type dayKeys struct{ db *sql.DB }

var _ = serves(func(d *dal.Driver) { d.DayKeys = openDayKeys })

// openDayKeys opens the hot store at dsn on a small pool of the console's
// own (as openMonitorReader).
func openDayKeys(dsn string) (dal.DayKeys, error) {
	db, err := sql.Open("sqlserver", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	return dayKeys{db: db}, nil
}

func (k dayKeys) Close() error { return k.db.Close() }

func (k dayKeys) Missing(ctx context.Context) ([]dal.DayTableKeys, error) {
	var l dal.DayKeyListing
	rows, err := k.db.QueryContext(ctx, stDayKeysTables.SQL)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			rows.Close()
			return nil, err
		}
		l.Tables = append(l.Tables, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	names := dal.DaySearchKeyNames()
	args := make([]any, len(names))
	for i, n := range names {
		args[i] = n
	}
	rows, err = k.db.QueryContext(ctx, stDayKeysColumns.SQL, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	l.Keys = map[string]map[string][]string{}
	for rows.Next() {
		var t, ix, col string
		if err := rows.Scan(&t, &ix, &col); err != nil {
			return nil, err
		}
		if l.Keys[t] == nil {
			l.Keys[t] = map[string][]string{}
		}
		l.Keys[t][ix] = append(l.Keys[t][ix], col)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return dal.MissingDayKeys(dal.DaySearchKeys, l), nil
}

// onlineEdition: the engine editions that build an index ONLINE.
func onlineEdition(engine int) bool { return engine == 3 || engine == 5 || engine == 8 }

func (k dayKeys) Online(ctx context.Context) (bool, string, error) {
	var engine int
	var edition string
	if err := k.db.QueryRowContext(ctx, stDayKeysEdition.SQL).Scan(&engine, &edition); err != nil {
		return false, "", err
	}
	if onlineEdition(engine) {
		return true, "SQL Server " + edition + " builds an index ONLINE: rows go on being written while it runs", nil
	}
	return false, "SQL Server " + edition + " cannot build an index ONLINE: each table is locked for writes while its key is made", nil
}

// dayKeyIndex is the CREATE INDEX of one key on table.
func dayKeyIndex(table string, key dal.DayKey, online bool) string {
	cols := make([]string, len(key.Columns))
	for i, c := range key.Columns {
		cols[i] = schemaQuote(c)
	}
	q := "CREATE INDEX " + schemaQuote(key.Name) + " ON " + schemaQuote(table) + " (" + strings.Join(cols, ", ") + ")"
	if online {
		q += " WITH (ONLINE = ON)"
	}
	return q
}

func (k dayKeys) Add(ctx context.Context, t dal.DayTableKeys) error {
	if len(t.Keys) == 0 {
		return nil
	}
	online, _, err := k.Online(ctx)
	if err != nil {
		return err
	}
	conn, err := k.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// Wait at most 10 s for a lock (MySQL's lock_wait_timeout = 10); a SET
	// lasts for the connection when sent as a batch of its own.
	if _, err := conn.ExecContext(ctx, "SET LOCK_TIMEOUT 10000"); err != nil {
		return err
	}
	defer conn.ExecContext(context.Background(), "SET LOCK_TIMEOUT -1")
	for _, key := range t.Keys {
		if _, err := conn.ExecContext(ctx, dayKeyIndex(t.Table, key, online)); err != nil && !isAlreadyThere(err) {
			return fmt.Errorf("%s: %w", key.Name, err)
		}
	}
	return nil
}
