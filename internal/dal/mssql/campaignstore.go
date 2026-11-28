package mssql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The campaign database (YAKU_CAMPAIGN_DSN, campaign/0001, 19 Nov 2026):
// dal.CampaignStore on SQL Server, the twin of mysql/campaignstore.go (the
// same statement names). Deletes go in keyed chunks (WHERE campaign_id = @p1
// AND seq <= @p2), never TOP or LIMIT.

func openCampaignStore(cfg config.Config) (dal.CampaignStore, error) {
	on, dsn := cfg.CampaignStore()
	if dsn == "" {
		return nil, dal.ErrCampaignsOff
	}
	if on != config.BackendMSSQL {
		return nil, fmt.Errorf("the campaign database is not SQL Server (%s)", on)
	}
	db, err := Get(dsn)
	if err != nil {
		return nil, err
	}
	return NewCampaignStore(db), nil
}

// CampaignStore is dal.CampaignStore on the campaign database's pool.
type CampaignStore struct{ db *sql.DB }

var _ dal.CampaignStore = (*CampaignStore)(nil)

// NewCampaignStore keeps the campaign rows on db.
func NewCampaignStore(db *sql.DB) *CampaignStore { return &CampaignStore{db: db} }

const mssqlBulkRowCols = `campaign_id, seq, msisdn, text_hash, COALESCE(vars, N''), COALESCE(text, N''),
	COALESCE(msg, N''), mcc, mnc,
	vendor_id, sell_card_id, buy_card_id, quote, parts, encoding, cost_micro, units, state, COALESCE(message_id, ''),
	reason, sent_at`

var (
	stMCampUploads = BulkStmts.Add("campaign.uploads", `SELECT TOP (@p5) campaign_id, file_id, line_no, cells
		FROM bulk_upload WHERE campaign_id = @p1 AND (file_id > @p2 OR (file_id = @p3 AND line_no > @p4))
		ORDER BY file_id, line_no`, false)
	stMCampPutUpload = BulkStmts.Add("campaign.put_upload", `INSERT INTO bulk_upload (campaign_id, file_id, line_no, cells)
		SELECT @p1, @p2, @p3, @p4 WHERE NOT EXISTS (SELECT 1 FROM bulk_upload
		WHERE campaign_id = @p1 AND file_id = @p2 AND line_no = @p3)`, false)
	stMCampDelUploads = BulkStmts.Add("campaign.delete_uploads", `DELETE FROM bulk_upload
		WHERE campaign_id = @p1 AND file_id = @p2 AND line_no <= @p3`, false)
	stMCampUploadFiles = BulkStmts.Add("campaign.upload_files", `SELECT file_id, MAX(line_no) FROM bulk_upload
		WHERE campaign_id = @p1 GROUP BY file_id`, false)
	stMCampSeen = BulkStmts.Add("campaign.seen", `SELECT COUNT(*) FROM bulk_rows
		WHERE campaign_id = @p1 AND msisdn = @p2 AND text_hash = @p3`, false)
	// campaign.put_row writes a row unless the campaign has its number and
	// text (the unique key) or its seq already.
	stMCampPutRow = BulkStmts.Add("campaign.put_row", `INSERT INTO bulk_rows (campaign_id, seq, msisdn, text_hash,
		vars, text, mcc, mnc, vendor_id, sell_card_id, buy_card_id, quote, parts, encoding, cost_micro, units, state,
		message_id, reason, sent_at, msg)
		SELECT @p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8, @p9, @p10, @p11, @p12, @p13, @p14, @p15, @p16, @p17, @p18, @p19, @p20, @p21
		WHERE NOT EXISTS (SELECT 1 FROM bulk_rows WITH (UPDLOCK, HOLDLOCK)
		  WHERE campaign_id = @p1 AND (seq = @p2 OR (msisdn = @p3 AND text_hash = @p4)))`, false)
	stMCampPutDrop = BulkStmts.Add("campaign.put_drop", `INSERT INTO bulk_drops (campaign_id, file_id, line_no,
		msisdn_raw, reason) SELECT @p1, @p2, @p3, @p4, @p5 WHERE NOT EXISTS (SELECT 1 FROM bulk_drops
		WHERE campaign_id = @p1 AND file_id = @p2 AND line_no = @p3)`, false)
	// The batch forms (20 Nov 2026): one statement for many rows, the
	// VALUES group made once a row with its own parameters (manyValues),
	// the IN list one parameter a number.
	stMCampSeenMany = BulkStmts.Add("campaign.seen_many", `SELECT msisdn, text_hash FROM bulk_rows
		WHERE campaign_id = @p1 AND msisdn IN (@p2)`, false)
	stMCampPutRows = BulkStmts.Add("campaign.put_rows", `INSERT INTO bulk_rows (campaign_id, seq, msisdn, text_hash,
		vars, text, mcc, mnc, vendor_id, sell_card_id, buy_card_id, quote, parts, encoding, cost_micro, units, state,
		message_id, reason, sent_at, msg)
		VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8, @p9, @p10, @p11, @p12, @p13, @p14, @p15, @p16, @p17, @p18, @p19, @p20, @p21)`, false)
	stMCampPutDrops = BulkStmts.Add("campaign.put_drops", `INSERT INTO bulk_drops (campaign_id, file_id, line_no,
		msisdn_raw, reason) VALUES (@p1, @p2, @p3, @p4, @p5)`, false)
	stMCampLastSeq = BulkStmts.Add("campaign.last_seq", `SELECT COALESCE(MAX(seq), 0) FROM bulk_rows
		WHERE campaign_id = @p1`, false)
	stMCampRowsState = BulkStmts.Add("campaign.rows_state", `SELECT TOP (@p4) `+mssqlBulkRowCols+` FROM bulk_rows
		WHERE campaign_id = @p1 AND state = @p2 AND seq > @p3 ORDER BY seq`, false)
	stMCampRowsAny = BulkStmts.Add("campaign.rows_any", `SELECT TOP (@p3) `+mssqlBulkRowCols+` FROM bulk_rows
		WHERE campaign_id = @p1 AND seq > @p2 ORDER BY seq`, false)
	stMCampMark = BulkStmts.Add("campaign.mark_row", `UPDATE bulk_rows SET state = @p1,
		message_id = COALESCE(@p2, message_id), reason = @p3, sent_at = COALESCE(@p4, sent_at)
		WHERE campaign_id = @p5 AND seq = @p6 AND state = @p7`, false)
	stMCampSentSince = BulkStmts.Add("campaign.sent_since", `SELECT COUNT(*) FROM bulk_rows
		WHERE campaign_id = @p1 AND state IN (N'sent', N'sending') AND sent_at >= @p2`, false)
	stMCampCounts = BulkStmts.Add("campaign.counts", `SELECT state, COUNT(*) FROM bulk_rows
		WHERE campaign_id = @p1 GROUP BY state`, false)
	stMCampVendors = BulkStmts.Add("campaign.ready_vendors", `SELECT DISTINCT TOP (10000) vendor_id FROM bulk_rows
		WHERE campaign_id = @p1 AND state = N'ready'`, false)
	stMCampByNet = BulkStmts.Add("campaign.ready_by_network", `SELECT mcc, mnc, COUNT(*), COALESCE(SUM(cost_micro), 0)
		FROM bulk_rows WHERE campaign_id = @p1 AND state = N'ready' GROUP BY mcc, mnc`, false)
	stMCampDelRows   = BulkStmts.Add("campaign.delete_rows", `DELETE FROM bulk_rows WHERE campaign_id = @p1 AND seq <= @p2`, false)
	stMCampDelRowsIn = BulkStmts.Add("campaign.delete_rows_in", `DELETE FROM bulk_rows
		WHERE campaign_id = @p1 AND state = @p2 AND seq <= @p3`, false)
	stMCampDelDrops = BulkStmts.Add("campaign.delete_drops", `DELETE FROM bulk_drops
		WHERE campaign_id = @p1 AND file_id = @p2 AND line_no <= @p3`, false)
	stMCampDropFiles = BulkStmts.Add("campaign.drop_files", `SELECT file_id, MAX(line_no) FROM bulk_drops
		WHERE campaign_id = @p1 GROUP BY file_id`, false)
	stMCampJobNew = BulkStmts.Add("campaign.job_new", `INSERT INTO bulk_jobs (campaign_id, kind, owner, claim_until,
		checkpoint_seq, updated_at) SELECT @p1, @p2, N'', NULL, 0, SYSUTCDATETIME()
		WHERE NOT EXISTS (SELECT 1 FROM bulk_jobs WITH (UPDLOCK, HOLDLOCK) WHERE campaign_id = @p1 AND kind = @p2)`, false)
	stMCampJobTake = BulkStmts.Add("campaign.job_take", `UPDATE bulk_jobs SET owner = @p1, claim_until = @p2,
		updated_at = SYSUTCDATETIME()
		WHERE campaign_id = @p3 AND kind = @p4 AND (owner = @p1 OR claim_until IS NULL OR claim_until < @p5)`, false)
	stMCampJob = BulkStmts.Add("campaign.job", `SELECT campaign_id, kind, owner, claim_until, checkpoint_seq
		FROM bulk_jobs WHERE campaign_id = @p1 AND kind = @p2`, false)
	stMCampJobRenew = BulkStmts.Add("campaign.job_renew", `UPDATE bulk_jobs SET claim_until = @p1, checkpoint_seq = @p2,
		updated_at = SYSUTCDATETIME() WHERE campaign_id = @p3 AND kind = @p4 AND owner = @p5`, false)
	stMCampJobRelease = BulkStmts.Add("campaign.job_release", `UPDATE bulk_jobs SET claim_until = @p1,
		updated_at = SYSUTCDATETIME() WHERE campaign_id = @p2 AND kind = @p3 AND owner = @p4`, false)
	stMCampJobsDelete  = BulkStmts.Add("campaign.jobs_delete", `DELETE FROM bulk_jobs WHERE campaign_id = @p1`, false)
	stMCampUploadCount = BulkStmts.Add("campaign.upload_count", `SELECT COUNT_BIG(*) FROM bulk_upload WHERE campaign_id = @p1`, false)
	stMCampDropCounts  = BulkStmts.Add("campaign.drop_counts", `SELECT reason, COUNT_BIG(*) FROM bulk_drops
		WHERE campaign_id = @p1 GROUP BY reason`, false)
	stMCampRowTotals = BulkStmts.Add("campaign.row_totals", `SELECT COUNT_BIG(*), COALESCE(SUM(CAST(parts AS BIGINT)), 0),
		COALESCE(SUM(cost_micro), 0) FROM bulk_rows WHERE campaign_id = @p1 AND state = @p2`, false)
)

var stMCampJobOwner = BulkStmts.Add("campaign.job_owner", `SELECT owner FROM bulk_jobs WITH (UPDLOCK, ROWLOCK)
	WHERE campaign_id = @p1 AND kind = @p2`, false)

// errRowByRow: a batch's quick write met a row it may not write (a number
// and text the campaign has already, a seq, a drop's line): the batch is
// written again row by row, which says which rows those are.
var errRowByRow = errors.New("campaign batch: written row by row")

// PutBatch writes the batch with a statement for many rows at a time (20 Nov
// 2026: the prepare found its duplicates before, so a row the unique key
// refuses is rare); when one is refused, the whole batch again row by row,
// in a new transaction, as before.
func (s *CampaignStore) PutBatch(ctx context.Context, b dal.BulkBatch) ([]int64, bool, error) {
	dups, ok, err := s.putBatch(ctx, b, true)
	if errors.Is(err, errRowByRow) {
		return s.putBatch(ctx, b, false)
	}
	return dups, ok, err
}

// manyValues is a one-row INSERT … VALUES (@p1, …, @pK) statement made for n
// rows of k parameters each, numbered on.
func manyValues(q string, k, n int) string {
	i := strings.LastIndex(q, "VALUES (")
	groups := make([]string, n)
	for r := range groups {
		groups[r] = "(" + paramList(r*k+1, k) + ")"
	}
	return q[:i] + "VALUES " + strings.Join(groups, ", ")
}

// Rows and drops a statement of a batch writes: SQL Server takes at most
// 2,100 parameters.
const (
	batchRowCols  = 21
	batchDropCols = 5
	batchRows     = 2000 / batchRowCols
	batchDrops    = 2000 / batchDropCols
)

func (s *CampaignStore) putBatch(ctx context.Context, b dal.BulkBatch, quick bool) ([]int64, bool, error) {
	var dups []int64
	ok := false
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		dups, ok = dups[:0], false
		var owner string
		if err := tx.QueryRowContext(ctx, stMCampJobOwner.SQL, b.CampaignID, b.Kind).Scan(&owner); err != nil {
			if err == sql.ErrNoRows {
				return nil
			}
			return err
		}
		if owner != b.Owner {
			return nil
		}
		if quick {
			for rest := b.Rows; len(rest) > 0; {
				part := rest[:min(len(rest), batchRows)]
				rest = rest[len(part):]
				args := make([]any, 0, len(part)*batchRowCols)
				for _, r := range part {
					state := r.State
					if state == "" {
						state = "ready"
					}
					args = append(args, r.CampaignID, r.Seq, r.MSISDN, Varchar(r.TextHash), nullNText(r.Vars), nullNText(r.Text),
						r.MCC, r.MNC, r.VendorID, r.SellCardID, r.BuyCardID, r.Quote, r.Parts, r.Encoding, r.CostMicro, r.Units,
						state, nullVarchar(r.MessageID), r.Reason, nullTimeArg(r.SentAt), nullNText(r.Msg))
				}
				if _, err := tx.ExecContext(ctx, manyValues(stMCampPutRows.SQL, batchRowCols, len(part)), args...); err != nil {
					if IsDuplicate(err) {
						return errRowByRow
					}
					return err
				}
			}
			for rest := b.Drops; len(rest) > 0; {
				part := rest[:min(len(rest), batchDrops)]
				rest = rest[len(part):]
				args := make([]any, 0, len(part)*batchDropCols)
				for _, d := range part {
					args = append(args, d.CampaignID, d.FileID, d.LineNo, cutText(d.MSISDNRaw, 40), cutText(d.Reason, 40))
				}
				if _, err := tx.ExecContext(ctx, manyValues(stMCampPutDrops.SQL, batchDropCols, len(part)), args...); err != nil {
					if IsDuplicate(err) {
						return errRowByRow
					}
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, stMCampJobRenew.SQL, Time(b.Until), b.Checkpoint, b.CampaignID, b.Kind, b.Owner); err != nil {
				return err
			}
			ok = true
			return nil
		}
		dropOne := func(d dal.BulkDrop, reason string) error {
			_, err := tx.ExecContext(ctx, stMCampPutDrop.SQL, d.CampaignID, d.FileID, d.LineNo, cutText(d.MSISDNRaw, 40), cutText(reason, 40))
			return err
		}
		for i, r := range b.Rows {
			state := r.State
			if state == "" {
				state = "ready"
			}
			res, err := tx.ExecContext(ctx, stMCampPutRow.SQL, r.CampaignID, r.Seq, r.MSISDN, Varchar(r.TextHash),
				nullNText(r.Vars), nullNText(r.Text), r.MCC, r.MNC, r.VendorID, r.SellCardID, r.BuyCardID, r.Quote,
				r.Parts, r.Encoding, r.CostMicro, r.Units, state, nullVarchar(r.MessageID), r.Reason, nullTimeArg(r.SentAt),
				nullNText(r.Msg))
			dup := IsDuplicate(err)
			if err != nil && !dup {
				return err
			}
			if !dup {
				if n, _ := res.RowsAffected(); n == 0 {
					dup = true
				}
			}
			if dup {
				dups = append(dups, r.Seq)
				if i < len(b.From) {
					if err := dropOne(b.From[i], "duplicate"); err != nil {
						return err
					}
				}
			}
		}
		for _, d := range b.Drops {
			if err := dropOne(d, d.Reason); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, stMCampJobRenew.SQL, Time(b.Until), b.Checkpoint, b.CampaignID, b.Kind, b.Owner); err != nil {
			return err
		}
		ok = true
		return nil
	})
	if err != nil || !ok {
		return nil, false, err
	}
	return dups, true, nil
}

var stMCampJobCampaigns = BulkStmts.Add("campaign.job_campaigns", `SELECT DISTINCT TOP (@p2) campaign_id FROM bulk_jobs
	WHERE campaign_id > @p1 ORDER BY campaign_id`, false)

func (s *CampaignStore) JobCampaigns(ctx context.Context, after int64, limit int) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, stMCampJobCampaigns.SQL, after, int64(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *CampaignStore) UploadCount(ctx context.Context, campaignID int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stMCampUploadCount.SQL, campaignID).Scan(&n)
	return n, err
}

func (s *CampaignStore) DropCounts(ctx context.Context, campaignID int64) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, stMCampDropCounts.SQL, campaignID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var r string
		var n int64
		if err := rows.Scan(&r, &n); err != nil {
			return nil, err
		}
		out[r] = n
	}
	return out, rows.Err()
}

var stMCampMoneyAfter = BulkStmts.Add("campaign.money_after_units", `SELECT COALESCE(SUM(cost_micro), 0) FROM (
	SELECT cost_micro, SUM(CAST(CASE WHEN parts < 1 THEN 1 ELSE parts END AS BIGINT)) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS cum
	FROM bulk_rows WHERE campaign_id = @p1 AND state = N'ready') AS t WHERE cum > @p2`, false)

func (s *CampaignStore) MoneyAfterUnits(ctx context.Context, campaignID, units int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stMCampMoneyAfter.SQL, campaignID, max(units, 0)).Scan(&n)
	return n, err
}

var stMCampUnpricedAfter = BulkStmts.Add("campaign.unpriced_after_units", `SELECT COUNT_BIG(*) FROM (
	SELECT sell_card_id, cost_micro, SUM(CAST(CASE WHEN parts < 1 THEN 1 ELSE parts END AS BIGINT)) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS cum
	FROM bulk_rows WHERE campaign_id = @p1 AND state = N'ready') AS t WHERE cum > @p2 AND sell_card_id = 0 AND cost_micro = 0`, false)

func (s *CampaignStore) UnpricedAfterUnits(ctx context.Context, campaignID, units int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stMCampUnpricedAfter.SQL, campaignID, max(units, 0)).Scan(&n)
	return n, err
}

func (s *CampaignStore) RowTotals(ctx context.Context, campaignID int64, state string) (rows, parts, cost int64, err error) {
	err = s.db.QueryRowContext(ctx, stMCampRowTotals.SQL, campaignID, state).Scan(&rows, &parts, &cost)
	return
}

func (s *CampaignStore) inTx(ctx context.Context, f func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *CampaignStore) Uploads(ctx context.Context, campaignID, fileID, lineNo int64, limit int) ([]dal.BulkUpload, error) {
	rows, err := s.db.QueryContext(ctx, stMCampUploads.SQL, campaignID, fileID, fileID, lineNo, int64(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkUpload
	for rows.Next() {
		var u dal.BulkUpload
		if err := rows.Scan(&u.CampaignID, &u.FileID, &u.LineNo, &u.Cells); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

func (s *CampaignStore) PutUploads(ctx context.Context, rs []dal.BulkUpload) error {
	if len(rs) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, u := range rs {
			if _, err := tx.ExecContext(ctx, stMCampPutUpload.SQL, u.CampaignID, u.FileID, u.LineNo, u.Cells); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *CampaignStore) DeleteUploads(ctx context.Context, campaignID, fileID, lineNo int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stMCampDelUploads.SQL, campaignID, fileID, lineNo)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) lastLines(ctx context.Context, q string, campaignID int64) (map[int64]int64, error) {
	rows, err := s.db.QueryContext(ctx, q, campaignID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]int64{}
	for rows.Next() {
		var f, l int64
		if err := rows.Scan(&f, &l); err != nil {
			return nil, err
		}
		out[f] = l
	}
	return out, rows.Err()
}

func (s *CampaignStore) UploadFiles(ctx context.Context, campaignID int64) (map[int64]int64, error) {
	return s.lastLines(ctx, stMCampUploadFiles.SQL, campaignID)
}

func (s *CampaignStore) Seen(ctx context.Context, campaignID int64, msisdn, textHash string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, stMCampSeen.SQL, campaignID, msisdn, Varchar(textHash)).Scan(&n)
	return n > 0, err
}

// SeenMany reads which of keys the campaign's rows have: one query a
// thousand numbers (the unique key's index), the hashes matched here.
func (s *CampaignStore) SeenMany(ctx context.Context, campaignID int64, keys []dal.BulkKey) (map[dal.BulkKey]bool, error) {
	out := map[dal.BulkKey]bool{}
	want := make(map[dal.BulkKey]bool, len(keys))
	var nums []string
	had := map[string]bool{}
	for _, k := range keys {
		want[k] = true
		if !had[k.MSISDN] {
			had[k.MSISDN] = true
			nums = append(nums, k.MSISDN)
		}
	}
	for len(nums) > 0 {
		part := nums[:min(len(nums), 1000)]
		nums = nums[len(part):]
		args := make([]any, 0, len(part)+1)
		args = append(args, campaignID)
		for _, n := range part {
			args = append(args, n)
		}
		rows, err := s.db.QueryContext(ctx, strings.Replace(stMCampSeenMany.SQL, "IN (@p2)", "IN ("+paramList(2, len(part))+")", 1), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k dal.BulkKey
			if err := rows.Scan(&k.MSISDN, &k.TextHash); err != nil {
				rows.Close()
				return nil, err
			}
			k.TextHash = strings.TrimRight(k.TextHash, " ")
			if want[k] {
				out[k] = true
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func nullNText(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func nullVarchar(v string) any {
	if v == "" {
		return nil
	}
	return Varchar(v)
}

func nullTimeArg(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return Time(t)
}

func (s *CampaignStore) PutRows(ctx context.Context, rs []dal.BulkRow) ([]int64, error) {
	var dups []int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		dups = dups[:0]
		for _, r := range rs {
			state := r.State
			if state == "" {
				state = "ready"
			}
			res, err := tx.ExecContext(ctx, stMCampPutRow.SQL, r.CampaignID, r.Seq, r.MSISDN, Varchar(r.TextHash),
				nullNText(r.Vars), nullNText(r.Text), r.MCC, r.MNC, r.VendorID, r.SellCardID, r.BuyCardID, r.Quote,
				r.Parts, r.Encoding, r.CostMicro, r.Units, state, nullVarchar(r.MessageID), r.Reason, nullTimeArg(r.SentAt),
				nullNText(r.Msg))
			if err != nil {
				if IsDuplicate(err) {
					dups = append(dups, r.Seq)
					continue
				}
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				dups = append(dups, r.Seq)
			}
		}
		return nil
	})
	return dups, err
}

func (s *CampaignStore) PutDrops(ctx context.Context, ds []dal.BulkDrop) error {
	if len(ds) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, d := range ds {
			if _, err := tx.ExecContext(ctx, stMCampPutDrop.SQL, d.CampaignID, d.FileID, d.LineNo,
				cutText(d.MSISDNRaw, 40), cutText(d.Reason, 40)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *CampaignStore) LastSeq(ctx context.Context, campaignID int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stMCampLastSeq.SQL, campaignID).Scan(&n)
	return n, err
}

func (s *CampaignStore) Rows(ctx context.Context, campaignID int64, state string, after int64, limit int) ([]dal.BulkRow, error) {
	var rows *sql.Rows
	var err error
	if state == "" {
		rows, err = s.db.QueryContext(ctx, stMCampRowsAny.SQL, campaignID, after, int64(limit))
	} else {
		rows, err = s.db.QueryContext(ctx, stMCampRowsState.SQL, campaignID, state, after, int64(limit))
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkRow
	for rows.Next() {
		var r dal.BulkRow
		var sent sql.NullTime
		if err := rows.Scan(&r.CampaignID, &r.Seq, &r.MSISDN, &r.TextHash, &r.Vars, &r.Text, &r.Msg, &r.MCC, &r.MNC,
			&r.VendorID, &r.SellCardID, &r.BuyCardID, &r.Quote, &r.Parts, &r.Encoding, &r.CostMicro, &r.Units,
			&r.State, &r.MessageID, &r.Reason, &sent); err != nil {
			return nil, err
		}
		r.MessageID = strings.TrimSpace(r.MessageID)
		r.SentAt = utcOf(sent)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *CampaignStore) MarkRows(ctx context.Context, campaignID int64, from string, ms []dal.BulkRowMark) ([]int64, error) {
	var done []int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		done = done[:0]
		for _, m := range ms {
			res, err := tx.ExecContext(ctx, stMCampMark.SQL, m.State, nullVarchar(m.MessageID), cutText(m.Reason, 40),
				nullTimeArg(m.SentAt), campaignID, m.Seq, from)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 1 {
				done = append(done, m.Seq)
			}
		}
		return nil
	})
	return done, err
}

func (s *CampaignStore) SentSince(ctx context.Context, campaignID int64, since time.Time) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stMCampSentSince.SQL, campaignID, Time(since)).Scan(&n)
	return n, err
}

func (s *CampaignStore) Counts(ctx context.Context, campaignID int64) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, stMCampCounts.SQL, campaignID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var st string
		var n int64
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		out[st] = n
	}
	return out, rows.Err()
}

func (s *CampaignStore) ReadyVendors(ctx context.Context, campaignID int64) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, stMCampVendors.SQL, campaignID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *CampaignStore) ReadyByNetwork(ctx context.Context, campaignID int64) ([]dal.BulkNetCount, error) {
	rows, err := s.db.QueryContext(ctx, stMCampByNet.SQL, campaignID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkNetCount
	for rows.Next() {
		var n dal.BulkNetCount
		if err := rows.Scan(&n.MCC, &n.MNC, &n.Rows, &n.Cost); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *CampaignStore) DeleteRows(ctx context.Context, campaignID, seq int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stMCampDelRows.SQL, campaignID, seq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) DeleteRowsIn(ctx context.Context, campaignID int64, state string, seq int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stMCampDelRowsIn.SQL, campaignID, state, seq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) DeleteDrops(ctx context.Context, campaignID, fileID, lineNo int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stMCampDelDrops.SQL, campaignID, fileID, lineNo)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) DropFiles(ctx context.Context, campaignID int64) (map[int64]int64, error) {
	return s.lastLines(ctx, stMCampDropFiles.SQL, campaignID)
}

func (s *CampaignStore) Claim(ctx context.Context, campaignID int64, kind, owner string, now, until time.Time) (dal.BulkJob, bool, error) {
	if _, err := s.db.ExecContext(ctx, stMCampJobNew.SQL, campaignID, kind); err != nil && !IsDuplicate(err) {
		return dal.BulkJob{}, false, err
	}
	res, err := s.db.ExecContext(ctx, stMCampJobTake.SQL, owner, Time(until), campaignID, kind, Time(now))
	if err != nil {
		return dal.BulkJob{}, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return dal.BulkJob{}, false, err
	}
	j, err := s.Job(ctx, campaignID, kind)
	if err != nil {
		return j, false, err
	}
	return j, n == 1 && j.Owner == owner, nil
}

func (s *CampaignStore) Renew(ctx context.Context, campaignID int64, kind, owner string, until time.Time, checkpoint int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, stMCampJobRenew.SQL, Time(until), checkpoint, campaignID, kind, owner)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *CampaignStore) Job(ctx context.Context, campaignID int64, kind string) (dal.BulkJob, error) {
	var j dal.BulkJob
	var until sql.NullTime
	err := s.db.QueryRowContext(ctx, stMCampJob.SQL, campaignID, kind).Scan(&j.CampaignID, &j.Kind, &j.Owner, &until, &j.Checkpoint)
	j.ClaimUntil = utcOf(until)
	return j, err
}

func (s *CampaignStore) Release(ctx context.Context, campaignID int64, kind, owner string) error {
	_, err := s.db.ExecContext(ctx, stMCampJobRelease.SQL, Time(time.Unix(0, 0)), campaignID, kind, owner)
	return err
}

func (s *CampaignStore) DeleteJobs(ctx context.Context, campaignID int64) error {
	_, err := s.db.ExecContext(ctx, stMCampJobsDelete.SQL, campaignID)
	return err
}
