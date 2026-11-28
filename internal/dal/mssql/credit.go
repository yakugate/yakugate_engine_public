package mssql

import (
	"context"
	"database/sql"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// A postpaid company's credit limit in the config store (dal.CreditStore,
// config/0196): mysql/credit.go's twin. A write of credit_used_micro does not
// set updated_at (SQL Server writers set it themselves; the count is not a
// change of the company's settings).

var _ = serves(func(d *dal.Driver) {
	d.CreditStore = func(cfg config.Config) (dal.CreditStore, error) {
		db, err := Get(cfg.ConfigDSN)
		if err != nil {
			return nil, err
		}
		return NewCreditStore(db), nil
	}
})

// CreditStore is dal.CreditStore on the SQL Server config store.
type CreditStore struct{ db *sql.DB }

var _ dal.CreditStore = (*CreditStore)(nil)

// NewCreditStore keeps the credit limits on db.
func NewCreditStore(db *sql.DB) *CreditStore { return &CreditStore{db: db} }

var creditCols = `id, credit_limit_on, ` + prepaidOf("billing_config") + `, credit_limit_micro, credit_used_micro, credit_on_limit, credit_warn_pct`

var (
	stCreditLimits = addConfig("credit.limits",
		"SELECT "+creditCols+" FROM companies WHERE credit_limit_on <> 0")
	stCreditOf = addConfig("credit.of",
		"SELECT "+creditCols+" FROM companies WHERE id = ?")
	// One statement: the add (never below 0) and the count after.
	stCreditAdd = addConfig("credit.add",
		`UPDATE companies SET credit_used_micro = IIF(credit_used_micro + ? < 0, 0, credit_used_micro + ?)
		OUTPUT inserted.credit_used_micro WHERE id = ?`)
	stCreditSet = addConfig("credit.set",
		"UPDATE companies SET credit_used_micro = ? WHERE id = ?")
	// MySQL's read-back after its add (no OUTPUT there); here the add
	// answers it, so this twin is what a reader of the count alone uses.
	stCreditUsed = addConfig("credit.used",
		"SELECT credit_used_micro FROM companies WHERE id = ?")
)

func scanCredit(sc interface{ Scan(...any) error }) (dal.CreditLimitRow, error) {
	var r dal.CreditLimitRow
	var on, prepaid, pct int
	err := sc.Scan(&r.Company, &on, &prepaid, &r.LimitMicro, &r.UsedMicro, &r.OnLimit, &pct)
	r.On, r.Prepaid, r.WarnPct = on != 0, prepaid != 0, pct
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
	if invalidColumn(err) {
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

// AddCreditUsed adds micro to credit_used_micro (never below 0) and answers
// it after, in one statement.
func (s *CreditStore) AddCreditUsed(ctx context.Context, company, micro int64) (int64, error) {
	if micro == 0 {
		return s.creditUsed(ctx, company)
	}
	var after int64
	err := s.db.QueryRowContext(ctx, stCreditAdd.SQL, micro, micro, company).Scan(&after)
	if err == sql.ErrNoRows {
		return 0, dal.ErrNoRows
	}
	return after, err
}

// creditUsed reads credit_used_micro alone.
func (s *CreditStore) creditUsed(ctx context.Context, company int64) (int64, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, stCreditUsed.SQL, company).Scan(&v)
	if err == sql.ErrNoRows {
		return 0, dal.ErrNoRows
	}
	return v, err
}

// SetCreditUsed writes credit_used_micro.
func (s *CreditStore) SetCreditUsed(ctx context.Context, company, micro int64) error {
	_, err := s.db.ExecContext(ctx, stCreditSet.SQL, micro, company)
	return err
}

var stCreditLastReset = addConfig("credit.last_reset",
		"SELECT COALESCE(MAX(id), 0) FROM credit_history WHERE company_id = ? AND kind = 'reset'")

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
