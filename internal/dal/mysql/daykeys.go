package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
)

// The console's "Search keys for past days" on MySQL (dal/daykeys.go,
// hot/0094, 25 Nov 2026): the day tables made before hot/0094 lack its
// search keys; they are listed from information_schema and given the keys
// one table at a time, in ONE pass over each table (one ALTER for all its
// keys), INPLACE with LOCK=NONE so rows go on being written while it runs.

var (
	stDayKeysTables = SchemaStmts.Add("schema.day_keys_tables", `SELECT table_name FROM information_schema.tables
		WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'
		  AND (table_name LIKE 'tpl\_day\_%' OR table_name LIKE 'mt\_%' OR table_name LIKE 'mo\_%'
		    OR table_name LIKE 'rejects\_%' OR table_name LIKE 'sub\_%' OR table_name LIKE 'dlr\_%')`, false)
	stDayKeysColumns = SchemaStmts.Add("schema.day_keys_columns", `SELECT table_name, index_name, column_name
		FROM information_schema.statistics
		WHERE table_schema = DATABASE() AND index_name IN (`+placeholders(len(dal.DaySearchKeyNames()))+`)
		ORDER BY table_name, index_name, seq_in_index`, false)
)

// dayKeys is the hot store on a handle the console opened and closes.
type dayKeys struct{ db *sql.DB }

var _ = serves(func(d *dal.Driver) { d.DayKeys = openDayKeys })

// openDayKeys opens the hot store at dsn on a small pool of the console's
// own (as openMonitorReader).
func openDayKeys(dsn string) (dal.DayKeys, error) {
	db, err := sql.Open("mysql", dsn)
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

// Online: InnoDB adds a secondary key in place with writes going on.
func (dayKeys) Online(context.Context) (bool, string, error) {
	return true, "MySQL adds a key in place (ALGORITHM=INPLACE, LOCK=NONE): rows go on being written while it runs", nil
}

// dayKeysAlter is the one ALTER that gives table its keys, in place.
func dayKeysAlter(table string, keys []dal.DayKey) string {
	adds := make([]string, len(keys))
	for i, k := range keys {
		adds[i] = fmt.Sprintf("ADD KEY `%s` (`%s`)", k.Name, strings.Join(k.Columns, "`,`"))
	}
	return fmt.Sprintf("ALTER TABLE `%s` %s, ALGORITHM=INPLACE, LOCK=NONE", table, strings.Join(adds, ", "))
}

func (k dayKeys) Add(ctx context.Context, t dal.DayTableKeys) error {
	if len(t.Keys) == 0 {
		return nil
	}
	conn, err := k.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// The ALTER waits for any long read of the table to end, and writes
	// queue behind it while it waits: give up after 10 s instead.
	if _, err := conn.ExecContext(ctx, "SET SESSION lock_wait_timeout = 10"); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, dayKeysAlter(t.Table, t.Keys))
	if err == nil || !isAlreadyThereErr(err) {
		return err
	}
	// Someone added one of them meanwhile: the others one by one.
	for _, key := range t.Keys {
		if _, err := conn.ExecContext(ctx, dayKeysAlter(t.Table, []dal.DayKey{key})); err != nil && !isAlreadyThereErr(err) {
			return err
		}
	}
	return nil
}
