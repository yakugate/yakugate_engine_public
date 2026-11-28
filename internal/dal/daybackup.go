package dal

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/yakugate/yakugate/internal/platform/config"
)

// The daily backup to the backup server and the restore requests from the
// portal (customer scope NF-05/06/07, 18 Nov 2026; config/0185): the backup
// role's rows in the config store. day_backups says which company-days were
// sent; restore_requests is the queue of restores the Admin API writes and
// the backup role works, one at a time across the gateway.

// Day backup states.
const (
	DayQueued = "queued"
	DayDone   = "done"
	DayFailed = "failed"
)

// Restore request states.
const (
	RestoreQueued    = "queued"
	RestoreRunning   = "running"
	RestoreDone      = "done"
	RestoreFailed    = "failed"
	RestoreCancelled = "cancelled"
	RestoreExpired   = "expired"
)

// DayBackup is one company's day as sent (or tried) to the backup server.
type DayBackup struct {
	Day       time.Time // UTC midnight
	CompanyID int64
	Status    string
	Files     int
	Bytes     int64
	Tries     int
	Error     string
	NextTryAt time.Time // zero = none
}

// RestoreRequest is one restore_requests row.
type RestoreRequest struct {
	ID          int64
	CompanyID   int64
	FromDay     time.Time // UTC midnight
	ToDay       time.Time
	Kinds       []string // empty = every kind
	Status      string
	FilesDone   int
	FilesTotal  int
	RowsDone    int64
	Error       string
	RequestedBy string
	CreatedAt   time.Time
	StartedAt   time.Time // zero = not yet
	ReadyAt     time.Time
	ExpiresAt   time.Time
}

// DayBackups is the backup role's rows in the config store.
type DayBackups interface {
	// DayRows reads the day rows of the days from..to (both counted).
	DayRows(ctx context.Context, from, to time.Time) ([]DayBackup, error)
	// MarkDay writes a day row (made, or replaced).
	MarkDay(ctx context.Context, d DayBackup) error

	// TakeRestore takes the oldest queued request: it is running from now
	// (started_at). nil, nil when none waits. Taken only if still queued,
	// so a request cancelled a moment before is not taken.
	TakeRestore(ctx context.Context, now time.Time) (*RestoreRequest, error)
	// RestoresIn lists the requests in the states given, oldest first (at
	// most 500).
	RestoresIn(ctx context.Context, states ...string) ([]RestoreRequest, error)
	// RestoreState reads a request's state ("" when there is no such row).
	RestoreState(ctx context.Context, id int64) (string, error)
	// RestoreProgress writes a running request's progress. It changes
	// nothing once the request is no longer running (cancelled).
	RestoreProgress(ctx context.Context, id int64, filesDone, filesTotal int, rowsDone int64) error
	// FinishRestore ends a running request: done (ready, expires), failed
	// (the reason in errText). A request cancelled meanwhile stays
	// cancelled; errText is written on it all the same.
	FinishRestore(ctx context.Context, id int64, status, errText string, readyAt, expiresAt time.Time) error
	// RequeueRestore puts a request left running by a stopped role back in
	// the queue, its progress cleared.
	RequeueRestore(ctx context.Context, id int64) error
	// ExpireRestore marks a done request whose tables were dropped expired.
	ExpireRestore(ctx context.Context, id int64) error
	// QueuedRestores counts the requests waiting.
	QueuedRestores(ctx context.Context) (int, error)

	// CompanyHotDays is a company's data_retention hot_days and hot_months
	// (0 when unset).
	CompanyHotDays(ctx context.Context, company int64) (days, months int, err error)
}

// OpenDayBackups opens the backup role's rows on the install's SQL database
// (the config store, YAKU_CONFIG_DSN), on the process's one pool.
func OpenDayBackups(cfg config.Config) (DayBackups, error) {
	on := SQL(cfg)
	d, ok := Lookup(on)
	if !ok {
		return nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", on, Registered())
	}
	if d.DayBackups == nil {
		return nil, fmt.Errorf("dal: day backups on %s: %w", on, ErrNotServed)
	}
	b, err := d.DayBackups(cfg)
	if err != nil {
		return nil, fmt.Errorf("dal: day backups on %s: %w", on, err)
	}
	return b, nil
}

// RestoredTable is the only form of name a restore makes and drops:
// rst_<kind>_<company>_<YYYYMMDD>. Restorer.DropTable refuses any other.
var RestoredTable = regexp.MustCompile(`^rst_[a-z_]+_[0-9]+_[0-9]{8}$`)

// ErrNotRestored is DropTable's refusal of a name that is not a restored
// day table.
var ErrNotRestored = fmt.Errorf("dal: only a restored day table (rst_<kind>_<company>_<YYYYMMDD>) may be dropped")
