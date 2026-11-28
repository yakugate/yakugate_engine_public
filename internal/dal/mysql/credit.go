package mysql

import (
	"context"
	"database/sql"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/dbpool"
)

// A postpaid company's credit limit in the config store (dal.CreditStore,
// config/0196): the settings, the count's column and credit_history. Every
// write of credit_used_micro keeps updated_at: the count is not a change of
// the company's settings (a portal form would refuse to save over it, and
// the reference cache would read every company again).

var _ = serves(func(d *dal.Driver) { d.CreditStore = openCreditStore })

func openCreditStore(cfg config.Config) (dal.CreditStore, error) {
	db, err := dbpool.Get(cfg.ConfigDSN)
	if err != nil {
		return nil, err
	}
	return NewCreditStore(db), nil
}

// CreditStore is dal.CreditStore on the MySQL config store.
type CreditStore struct{ db *sql.DB }

var _ dal.CreditStore = (*CreditStore)(nil)

// NewCreditStore keeps the credit limits on db.
func NewCreditStore(db *sql.DB) *CreditStore { return &CreditStore{db: db} }

const creditCols = `id, credit_limit_on, (` + prepaidSQL + `), credit_limit_micro, credit_used_micro, credit_on_limit, credit_warn_pct`

var (
	stCreditLimits = ConfigStmts.Add("credit.limits",
		"SELECT "+creditCols+" FROM companies WHERE credit_limit_on <> 0", false)
	stCreditOf = ConfigStmts.Add("credit.of",
		"SELECT "+creditCols+" FROM companies WHERE id = ?", false)
	stCreditAdd = ConfigStmts.Add("credit.add",
		`UPDATE companies SET credit_used_micro = GREATEST(0, credit_used_micro + ?), updated_at = updated_at WHERE id = ?`, false)
	stCreditUsed = ConfigStmts.Add("credit.used",
		"SELECT credit_used_micro FROM companies WHERE id = ?", false)
	stCreditSet = ConfigStmts.Add("credit.set",
		"UPDATE companies SET credit_used_micro = ?, updated_at = updated_at WHERE id = ?", false)
)

func scanCredit(sc interface{ Scan(...any) error }) (dal.CreditLimitRow, error) {
	var r dal.CreditLimitRow
	var on, prepaid int
	err := sc.Scan(&r.Company, &on, &prepaid, &r.LimitMicro, &r.UsedMicro, &r.OnLimit, &r.WarnPct)
	r.On, r.Prepaid = on != 0, prepaid != 0
	return r, err
}

// CreditLimits is every company whose credit limit is on.
func (s *CreditStore) CreditLimits(ctx context.Context) ([]dal.CreditLimitRow, error) {
	rows, err := s.db.QueryContext(ctx, stCreditLimits.SQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.CreditLimitRow
	for rows.Next() {
		r, err := scanCredit(rows)
		if err != nil {
			return nil, dal.RowsError{Err: err}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return out, dal.RowsError{Err: err}
	}
	return out, nil
}

// CreditOf is one company's credit limit.
func (s *CreditStore) CreditOf(ctx context.Context, company int64) (dal.CreditLimitRow, bool, error) {
	r, err := scanCredit(s.db.QueryRowContext(ctx, stCreditOf.SQL, company))
	if isUnknownColumnErr(err) {
		return dal.CreditLimitRow{}, false, nil
	}
	if err == sql.ErrNoRows {
		return r, true, dal.ErrNoRows
	}
	if err != nil {
		return r, false, err
	}
	return r, true, nil
}

// AddCreditUsed adds micro to credit_used_micro (never below 0) and reads it
// back under the same row lock.
func (s *CreditStore) AddCreditUsed(ctx context.Context, company, micro int64) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, stCreditAdd.SQL, micro, company); err != nil {
		return 0, err
	}
	var after int64
	if err := tx.QueryRowContext(ctx, stCreditUsed.SQL, company).Scan(&after); err != nil {
		if err == sql.ErrNoRows {
			return 0, dal.ErrNoRows
		}
		return 0, err
	}
	return after, tx.Commit()
}

// SetCreditUsed writes credit_used_micro.
func (s *CreditStore) SetCreditUsed(ctx context.Context, company, micro int64) error {
	_, err := s.db.ExecContext(ctx, stCreditSet.SQL, micro, company)
	return err
}

var stCreditLastReset = ConfigStmts.Add("credit.last_reset",
		"SELECT COALESCE(MAX(id), 0) FROM credit_history WHERE company_id = ? AND kind = 'reset'", false)

// LastReset is the company's newest reset row's id (0 = none).
func (s *CreditStore) LastReset(ctx context.Context, company int64) (int64, error) {
	var id int64
	err := s.db.QueryRowContext(ctx, stCreditLastReset.SQL, company).Scan(&id)
	return id, err
}

// InsertCreditHistory appends one credit_history row.
func (s *CreditStore) InsertCreditHistory(ctx context.Context, r dal.CreditHistoryRow) error {
	_, err := s.db.ExecContext(ctx, stCreditHistoryInsert.SQL, creditHistoryArgs(r)...)
	return err
}
