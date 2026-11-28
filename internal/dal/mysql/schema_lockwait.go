package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"github.com/yakugate/yakugate/internal/dal"
)

// A migration that waits for a table another session holds (23 Nov 2026,
// release 1.3.0 night, MIG-F2).
//
// An ALTER needs the table's metadata lock. While any open transaction has
// read the table, the ALTER waits for it, and every later read or write of the
// table queues behind the waiting ALTER: traffic stalls. MySQL's own limit on
// that wait (lock_wait_timeout) is one year, and stopping `yakugate migrate`
// with Ctrl+C did not help: the driver only closes its socket, and the server
// keeps the statement waiting (seen on rig 22: the ALTER still waited 65 s
// after migrate had ended, until a KILL QUERY).
//
// Now:
//   - the migration session's lock_wait_timeout is tableLockWaitSec (10 s):
//     an ALTER that cannot get its lock gives up and the queued writes go on;
//   - such a statement is tried again after tableLockPause, with a log line
//     saying the table is held, up to tableLockTries times (about ten
//     minutes), then migrate stops with a message saying how to find the
//     holder; a run started again resumes at that statement (GW-07 marks);
//   - a statement still running when the context ends (Ctrl+C, a role
//     stopped) is ended with KILL QUERY on its own connection, which a login
//     may do to its own sessions without any admin right.

// tableLockWaitSec is the migration session's lock_wait_timeout: the most a
// statement waits for a table's metadata lock (and so the most the traffic
// queued behind it waits) before it gives up and is tried again.
const tableLockWaitSec = 10

// tableLockPause is the time between two tries, so the writes queued behind
// a statement that gave up go on.
const tableLockPause = 5 * time.Second

// tableLockTries is how many times a statement is tried before migrate stops.
const tableLockTries = 40

var stSchemaConnID = SchemaStmts.Add("schema.connection_id", "SELECT CONNECTION_ID()", false)

// withLockWaitTimeout puts the migration session's lock_wait_timeout in the
// driver's parameters: the driver sets it on every connection it opens.
func withLockWaitTimeout(params map[string]string) {
	if _, ok := params["lock_wait_timeout"]; !ok {
		params["lock_wait_timeout"] = strconv.Itoa(tableLockWaitSec)
	}
}

// isLockWaitTimeout reports MySQL 1205 (ER_LOCK_WAIT_TIMEOUT): a metadata lock
// not had within lock_wait_timeout, or a row lock within
// innodb_lock_wait_timeout. Either way the statement did nothing.
func isLockWaitTimeout(err error) bool {
	var me *driver.MySQLError
	return errors.As(err, &me) && me.Number == 1205
}

// lockHeldHint says how to find the session that holds a table.
const lockHeldHint = "another session holds the table (an open transaction that read or wrote it). " +
	"Find it with SELECT * FROM sys.schema_table_lock_waits (or SHOW PROCESSLIST with a login that sees every session), " +
	"end that transaction, and run `yakugate migrate` again: it goes on from this statement"

// execWaiting runs one schema statement, trying it again while another
// session holds the table (see above). what names the statement in the log.
func execWaiting(ctx context.Context, db *sql.DB, what, stmt string, log dal.Printer) error {
	for try := 1; ; try++ {
		err := execKillable(ctx, db, stmt)
		if err == nil || !isLockWaitTimeout(err) {
			return err
		}
		if try >= tableLockTries {
			return fmt.Errorf("%w — waited %d times %ds: %s", err, try, tableLockWaitSec, lockHeldHint)
		}
		log.Printf("%s: the table is held by another session (no lock in %ds); the queued writes go on, trying again in %s (try %d of %d)",
			what, tableLockWaitSec, tableLockPause, try, tableLockTries)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(tableLockPause):
		}
	}
}

// execKillable runs stmt on a connection of its own and, if ctx ends while it
// runs, ends it on the server with KILL QUERY (the driver alone only closes
// the socket, and MySQL goes on with a statement that waits for a lock).
func execKillable(ctx context.Context, db *sql.DB, stmt string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var id int64
	if err := conn.QueryRowContext(ctx, stSchemaConnID.SQL).Scan(&id); err != nil {
		return err
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-done:
		case <-ctx.Done():
			kctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = db.ExecContext(kctx, "KILL QUERY "+strconv.FormatInt(id, 10))
		}
	}()
	_, err = conn.ExecContext(ctx, stmt)
	close(done)
	wg.Wait() // the connection goes back to the pool only once no KILL can reach it
	return err
}
