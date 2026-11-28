package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/dbpool"
)

// The campaign database (YAKU_CAMPAIGN_DSN, campaign/0001, 19 Nov 2026):
// dal.CampaignStore on MySQL; the twin of mssql/campaignstore.go. Deletes go
// in keyed chunks (WHERE campaign_id=? AND seq<=?), never LIMIT.

func openCampaignStore(cfg config.Config) (dal.CampaignStore, error) {
	on, dsn := cfg.CampaignStore()
	if dsn == "" {
		return nil, dal.ErrCampaignsOff
	}
	if on != config.BackendMySQL {
		return nil, fmt.Errorf("the campaign database is not MySQL (%s)", on)
	}
	db, err := dbpool.Get(dsn)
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

const bulkRowCols = `campaign_id, seq, msisdn, text_hash, COALESCE(CAST(vars AS CHAR),''), COALESCE(text,''),
	COALESCE(CAST(msg AS CHAR),''), mcc, mnc,
	vendor_id, sell_card_id, buy_card_id, quote, parts, encoding, cost_micro, units, state, COALESCE(message_id,''),
	reason, COALESCE(DATE_FORMAT(sent_at,` + bulkTime + `),'')`

var (
	stCampUploads = BulkStmts.Add("campaign.uploads", `SELECT campaign_id, file_id, line_no, CAST(cells AS CHAR)
		FROM bulk_upload WHERE campaign_id=? AND (file_id > ? OR (file_id = ? AND line_no > ?))
		ORDER BY file_id, line_no LIMIT ?`, false)
	stCampPutUpload = BulkStmts.Add("campaign.put_upload", `INSERT IGNORE INTO bulk_upload (campaign_id, file_id,
		line_no, cells) VALUES (?, ?, ?, ?)`, false)
	stCampDelUploads = BulkStmts.Add("campaign.delete_uploads", `DELETE FROM bulk_upload
		WHERE campaign_id=? AND file_id=? AND line_no<=?`, false)
	stCampUploadFiles = BulkStmts.Add("campaign.upload_files", `SELECT file_id, MAX(line_no) FROM bulk_upload
		WHERE campaign_id=? GROUP BY file_id`, false)
	stCampSeen = BulkStmts.Add("campaign.seen", `SELECT COUNT(*) FROM bulk_rows
		WHERE campaign_id=? AND msisdn=? AND text_hash=?`, false)
	stCampPutRow = BulkStmts.Add("campaign.put_row", `INSERT IGNORE INTO bulk_rows (campaign_id, seq, msisdn,
		text_hash, vars, text, msg, mcc, mnc, vendor_id, sell_card_id, buy_card_id, quote, parts, encoding, cost_micro,
		units, state, message_id, reason, sent_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, false)
	stCampPutDrop = BulkStmts.Add("campaign.put_drop", `INSERT IGNORE INTO bulk_drops (campaign_id, file_id, line_no,
		msisdn_raw, reason) VALUES (?, ?, ?, ?, ?)`, false)
	// The batch forms (20 Nov 2026): one statement for many rows, the
	// VALUES group made once a row (manyValues), the IN list one ? a number.
	stCampSeenMany = BulkStmts.Add("campaign.seen_many", `SELECT msisdn, text_hash FROM bulk_rows
		WHERE campaign_id=? AND msisdn IN (?)`, false)
	stCampPutRows = BulkStmts.Add("campaign.put_rows", `INSERT IGNORE INTO bulk_rows (campaign_id, seq, msisdn,
		text_hash, vars, text, msg, mcc, mnc, vendor_id, sell_card_id, buy_card_id, quote, parts, encoding, cost_micro,
		units, state, message_id, reason, sent_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, false)
	stCampPutDrops = BulkStmts.Add("campaign.put_drops", `INSERT IGNORE INTO bulk_drops (campaign_id, file_id, line_no,
		msisdn_raw, reason) VALUES (?, ?, ?, ?, ?)`, false)
	stCampLastSeq = BulkStmts.Add("campaign.last_seq", `SELECT COALESCE(MAX(seq),0) FROM bulk_rows
		WHERE campaign_id=?`, false)
	stCampRowsState = BulkStmts.Add("campaign.rows_state", `SELECT `+bulkRowCols+` FROM bulk_rows
		WHERE campaign_id=? AND state=? AND seq > ? ORDER BY seq LIMIT ?`, false)
	stCampRowsAny = BulkStmts.Add("campaign.rows_any", `SELECT `+bulkRowCols+` FROM bulk_rows
		WHERE campaign_id=? AND seq > ? ORDER BY seq LIMIT ?`, false)
	stCampMark = BulkStmts.Add("campaign.mark_row", `UPDATE bulk_rows SET state=?, message_id=COALESCE(?, message_id),
		reason=?, sent_at=COALESCE(?, sent_at) WHERE campaign_id=? AND seq=? AND state=?`, false)
	stCampSentSince = BulkStmts.Add("campaign.sent_since", `SELECT COUNT(*) FROM bulk_rows
		WHERE campaign_id=? AND state IN ('sent','sending') AND sent_at >= ?`, false)
	stCampCounts = BulkStmts.Add("campaign.counts", `SELECT state, COUNT(*) FROM bulk_rows
		WHERE campaign_id=? GROUP BY state`, false)
	stCampVendors = BulkStmts.Add("campaign.ready_vendors", `SELECT DISTINCT vendor_id FROM bulk_rows
		WHERE campaign_id=? AND state='ready' LIMIT 10000`, false)
	stCampByNet = BulkStmts.Add("campaign.ready_by_network", `SELECT mcc, mnc, COUNT(*), COALESCE(SUM(cost_micro),0)
		FROM bulk_rows WHERE campaign_id=? AND state='ready' GROUP BY mcc, mnc`, false)
	stCampDelRows   = BulkStmts.Add("campaign.delete_rows", `DELETE FROM bulk_rows WHERE campaign_id=? AND seq<=?`, false)
	stCampDelRowsIn = BulkStmts.Add("campaign.delete_rows_in", `DELETE FROM bulk_rows
		WHERE campaign_id=? AND state=? AND seq<=?`, false)
	stCampDelDrops = BulkStmts.Add("campaign.delete_drops", `DELETE FROM bulk_drops
		WHERE campaign_id=? AND file_id=? AND line_no<=?`, false)
	stCampDropFiles = BulkStmts.Add("campaign.drop_files", `SELECT file_id, MAX(line_no) FROM bulk_drops
		WHERE campaign_id=? GROUP BY file_id`, false)
	stCampJobNew = BulkStmts.Add("campaign.job_new", `INSERT IGNORE INTO bulk_jobs (campaign_id, kind, owner,
		claim_until, checkpoint_seq, updated_at) VALUES (?, ?, ?, ?, 0, ?)`, false)
	stCampJobTake = BulkStmts.Add("campaign.job_take", `UPDATE bulk_jobs SET owner=?, claim_until=?, updated_at=?
		WHERE campaign_id=? AND kind=? AND (owner=? OR claim_until IS NULL OR claim_until < ?)`, false)
	stCampJob = BulkStmts.Add("campaign.job", `SELECT campaign_id, kind, owner,
		COALESCE(DATE_FORMAT(claim_until,`+bulkTime+`),''), checkpoint_seq FROM bulk_jobs
		WHERE campaign_id=? AND kind=?`, false)
	stCampJobRenew = BulkStmts.Add("campaign.job_renew", `UPDATE bulk_jobs SET claim_until=?, checkpoint_seq=?,
		updated_at=? WHERE campaign_id=? AND kind=? AND owner=?`, false)
	stCampJobRelease = BulkStmts.Add("campaign.job_release", `UPDATE bulk_jobs SET claim_until=?, updated_at=?
		WHERE campaign_id=? AND kind=? AND owner=?`, false)
	stCampJobsDelete  = BulkStmts.Add("campaign.jobs_delete", `DELETE FROM bulk_jobs WHERE campaign_id=?`, false)
	stCampUploadCount = BulkStmts.Add("campaign.upload_count", `SELECT COUNT(*) FROM bulk_upload WHERE campaign_id=?`, false)
	stCampDropCounts  = BulkStmts.Add("campaign.drop_counts", `SELECT reason, COUNT(*) FROM bulk_drops
		WHERE campaign_id=? GROUP BY reason`, false)
	stCampRowTotals = BulkStmts.Add("campaign.row_totals", `SELECT COUNT(*), COALESCE(SUM(parts),0), COALESCE(SUM(cost_micro),0)
		FROM bulk_rows WHERE campaign_id=? AND state=?`, false)
)

var stCampJobOwner = BulkStmts.Add("campaign.job_owner", `SELECT owner FROM bulk_jobs
	WHERE campaign_id=? AND kind=? FOR UPDATE`, false)

// errRowByRow: a batch's quick write met a row it may not write (a number
// and text the campaign has already, or a seq): the batch is written again
// row by row, which says which rows those are.
var errRowByRow = errors.New("campaign batch: written row by row")

// batchChunk is the most rows one statement of a batch writes.
const batchChunk = 500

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

// manyValues is a one-row INSERT … VALUES (…) statement made for n rows.
func manyValues(q string, n int) string {
	i := strings.LastIndex(q, "VALUES (")
	group := q[i+len("VALUES "):]
	return q[:i] + "VALUES " + strings.TrimSuffix(strings.Repeat(group+", ", n), ", ")
}

func rowArgs(r dal.BulkRow) []any {
	state := r.State
	if state == "" {
		state = "ready"
	}
	return []any{r.CampaignID, r.Seq, r.MSISDN, r.TextHash, nullStr(r.Vars), nullStr(r.Text),
		nullStr(r.Msg), r.MCC, r.MNC, r.VendorID, r.SellCardID, r.BuyCardID, r.Quote, r.Parts, r.Encoding, r.CostMicro,
		r.Units, state, nullStr(r.MessageID), r.Reason, timeArg(r.SentAt)}
}

func (s *CampaignStore) putBatch(ctx context.Context, b dal.BulkBatch, quick bool) ([]int64, bool, error) {
	var dups []int64
	ok := false
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		dups, ok = dups[:0], false
		var owner string
		if err := tx.QueryRowContext(ctx, stCampJobOwner.SQL, b.CampaignID, b.Kind).Scan(&owner); err != nil {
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
				part := rest[:min(len(rest), batchChunk)]
				rest = rest[len(part):]
				args := make([]any, 0, len(part)*21)
				for _, r := range part {
					args = append(args, rowArgs(r)...)
				}
				res, err := tx.ExecContext(ctx, manyValues(stCampPutRows.SQL, len(part)), args...)
				if err != nil {
					return err
				}
				if n, _ := res.RowsAffected(); n != int64(len(part)) {
					return errRowByRow
				}
			}
			for rest := b.Drops; len(rest) > 0; {
				part := rest[:min(len(rest), batchChunk)]
				rest = rest[len(part):]
				args := make([]any, 0, len(part)*5)
				for _, d := range part {
					args = append(args, d.CampaignID, d.FileID, d.LineNo, cutRunes(d.MSISDNRaw, 40), cutRunes(d.Reason, 40))
				}
				if _, err := tx.ExecContext(ctx, manyValues(stCampPutDrops.SQL, len(part)), args...); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, stCampJobRenew.SQL, timeArg(b.Until), b.Checkpoint, timeArg(time.Now()),
				b.CampaignID, b.Kind, b.Owner); err != nil {
				return err
			}
			ok = true
			return nil
		}
		row, err := tx.PrepareContext(ctx, stCampPutRow.SQL)
		if err != nil {
			return err
		}
		defer row.Close()
		drop, err := tx.PrepareContext(ctx, stCampPutDrop.SQL)
		if err != nil {
			return err
		}
		defer drop.Close()
		for i, r := range b.Rows {
			state := r.State
			if state == "" {
				state = "ready"
			}
			res, err := row.ExecContext(ctx, r.CampaignID, r.Seq, r.MSISDN, r.TextHash, nullStr(r.Vars), nullStr(r.Text),
				nullStr(r.Msg), r.MCC, r.MNC, r.VendorID, r.SellCardID, r.BuyCardID, r.Quote, r.Parts, r.Encoding, r.CostMicro,
				r.Units, state, nullStr(r.MessageID), r.Reason, timeArg(r.SentAt))
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				dups = append(dups, r.Seq)
				if i < len(b.From) {
					d := b.From[i]
					if _, err := drop.ExecContext(ctx, d.CampaignID, d.FileID, d.LineNo, cutRunes(d.MSISDNRaw, 40), "duplicate"); err != nil {
						return err
					}
				}
			}
		}
		for _, d := range b.Drops {
			if _, err := drop.ExecContext(ctx, d.CampaignID, d.FileID, d.LineNo, cutRunes(d.MSISDNRaw, 40), cutRunes(d.Reason, 40)); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, stCampJobRenew.SQL, timeArg(b.Until), b.Checkpoint, timeArg(time.Now()),
			b.CampaignID, b.Kind, b.Owner); err != nil {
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

var stCampJobCampaigns = BulkStmts.Add("campaign.job_campaigns", `SELECT DISTINCT campaign_id FROM bulk_jobs
	WHERE campaign_id > ? ORDER BY campaign_id LIMIT ?`, false)

func (s *CampaignStore) JobCampaigns(ctx context.Context, after int64, limit int) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, stCampJobCampaigns.SQL, after, limit)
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
	err := s.db.QueryRowContext(ctx, stCampUploadCount.SQL, campaignID).Scan(&n)
	return n, err
}

func (s *CampaignStore) DropCounts(ctx context.Context, campaignID int64) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, stCampDropCounts.SQL, campaignID)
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

var stCampMoneyAfter = BulkStmts.Add("campaign.money_after_units", `SELECT COALESCE(SUM(cost_micro),0) FROM (
	SELECT cost_micro, SUM(GREATEST(parts,1)) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS cum
	FROM bulk_rows WHERE campaign_id=? AND state='ready') t WHERE cum > ?`, false)

func (s *CampaignStore) MoneyAfterUnits(ctx context.Context, campaignID, units int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stCampMoneyAfter.SQL, campaignID, max(units, 0)).Scan(&n)
	return n, err
}

var stCampUnpricedAfter = BulkStmts.Add("campaign.unpriced_after_units", `SELECT COUNT(*) FROM (
	SELECT sell_card_id, cost_micro, SUM(GREATEST(parts,1)) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS cum
	FROM bulk_rows WHERE campaign_id=? AND state='ready') t WHERE cum > ? AND sell_card_id = 0 AND cost_micro = 0`, false)

func (s *CampaignStore) UnpricedAfterUnits(ctx context.Context, campaignID, units int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stCampUnpricedAfter.SQL, campaignID, max(units, 0)).Scan(&n)
	return n, err
}

func (s *CampaignStore) RowTotals(ctx context.Context, campaignID int64, state string) (rows, parts, cost int64, err error) {
	err = s.db.QueryRowContext(ctx, stCampRowTotals.SQL, campaignID, state).Scan(&rows, &parts, &cost)
	return
}

func (s *CampaignStore) Uploads(ctx context.Context, campaignID, fileID, lineNo int64, limit int) ([]dal.BulkUpload, error) {
	rows, err := s.db.QueryContext(ctx, stCampUploads.SQL, campaignID, fileID, fileID, lineNo, limit)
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
		st, err := tx.PrepareContext(ctx, stCampPutUpload.SQL)
		if err != nil {
			return err
		}
		defer st.Close()
		for _, u := range rs {
			if _, err := st.ExecContext(ctx, u.CampaignID, u.FileID, u.LineNo, u.Cells); err != nil {
				return err
			}
		}
		return nil
	})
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

func (s *CampaignStore) DeleteUploads(ctx context.Context, campaignID, fileID, lineNo int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stCampDelUploads.SQL, campaignID, fileID, lineNo)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) UploadFiles(ctx context.Context, campaignID int64) (map[int64]int64, error) {
	return s.lastLines(ctx, stCampUploadFiles.SQL, campaignID)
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

func (s *CampaignStore) Seen(ctx context.Context, campaignID int64, msisdn, textHash string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, stCampSeen.SQL, campaignID, msisdn, textHash).Scan(&n)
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
		rows, err := s.db.QueryContext(ctx, strings.Replace(stCampSeenMany.SQL, "IN (?)", "IN ("+marks(len(part))+")", 1), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k dal.BulkKey
			if err := rows.Scan(&k.MSISDN, &k.TextHash); err != nil {
				rows.Close()
				return nil, err
			}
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

func (s *CampaignStore) PutRows(ctx context.Context, rs []dal.BulkRow) ([]int64, error) {
	var dups []int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		dups = dups[:0]
		st, err := tx.PrepareContext(ctx, stCampPutRow.SQL)
		if err != nil {
			return err
		}
		defer st.Close()
		for _, r := range rs {
			state := r.State
			if state == "" {
				state = "ready"
			}
			res, err := st.ExecContext(ctx, r.CampaignID, r.Seq, r.MSISDN, r.TextHash, nullStr(r.Vars), nullStr(r.Text),
				nullStr(r.Msg), r.MCC, r.MNC, r.VendorID, r.SellCardID, r.BuyCardID, r.Quote, r.Parts, r.Encoding, r.CostMicro, r.Units,
				state, nullStr(r.MessageID), r.Reason, timeArg(r.SentAt))
			if err != nil {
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
		st, err := tx.PrepareContext(ctx, stCampPutDrop.SQL)
		if err != nil {
			return err
		}
		defer st.Close()
		for _, d := range ds {
			if _, err := st.ExecContext(ctx, d.CampaignID, d.FileID, d.LineNo, cutRunes(d.MSISDNRaw, 40), cutRunes(d.Reason, 40)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *CampaignStore) LastSeq(ctx context.Context, campaignID int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, stCampLastSeq.SQL, campaignID).Scan(&n)
	return n, err
}

func (s *CampaignStore) Rows(ctx context.Context, campaignID int64, state string, after int64, limit int) ([]dal.BulkRow, error) {
	var rows *sql.Rows
	var err error
	if state == "" {
		rows, err = s.db.QueryContext(ctx, stCampRowsAny.SQL, campaignID, after, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, stCampRowsState.SQL, campaignID, state, after, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dal.BulkRow
	for rows.Next() {
		var r dal.BulkRow
		var sent string
		if err := rows.Scan(&r.CampaignID, &r.Seq, &r.MSISDN, &r.TextHash, &r.Vars, &r.Text, &r.Msg, &r.MCC, &r.MNC,
			&r.VendorID, &r.SellCardID, &r.BuyCardID, &r.Quote, &r.Parts, &r.Encoding, &r.CostMicro, &r.Units,
			&r.State, &r.MessageID, &r.Reason, &sent); err != nil {
			return nil, err
		}
		r.SentAt = parseUTC(sqlTime, sent)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *CampaignStore) MarkRows(ctx context.Context, campaignID int64, from string, ms []dal.BulkRowMark) ([]int64, error) {
	var done []int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		done = done[:0]
		st, err := tx.PrepareContext(ctx, stCampMark.SQL)
		if err != nil {
			return err
		}
		defer st.Close()
		for _, m := range ms {
			res, err := st.ExecContext(ctx, m.State, nullStr(m.MessageID), cutRunes(m.Reason, 40), timeArg(m.SentAt),
				campaignID, m.Seq, from)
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
	err := s.db.QueryRowContext(ctx, stCampSentSince.SQL, campaignID, timeArg(since)).Scan(&n)
	return n, err
}

func (s *CampaignStore) Counts(ctx context.Context, campaignID int64) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, stCampCounts.SQL, campaignID)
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
	rows, err := s.db.QueryContext(ctx, stCampVendors.SQL, campaignID)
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
	rows, err := s.db.QueryContext(ctx, stCampByNet.SQL, campaignID)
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
	res, err := s.db.ExecContext(ctx, stCampDelRows.SQL, campaignID, seq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) DeleteRowsIn(ctx context.Context, campaignID int64, state string, seq int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stCampDelRowsIn.SQL, campaignID, state, seq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) DeleteDrops(ctx context.Context, campaignID, fileID, lineNo int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, stCampDelDrops.SQL, campaignID, fileID, lineNo)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *CampaignStore) DropFiles(ctx context.Context, campaignID int64) (map[int64]int64, error) {
	return s.lastLines(ctx, stCampDropFiles.SQL, campaignID)
}

func (s *CampaignStore) Claim(ctx context.Context, campaignID int64, kind, owner string, now, until time.Time) (dal.BulkJob, bool, error) {
	if _, err := s.db.ExecContext(ctx, stCampJobNew.SQL, campaignID, kind, "", nil, timeArg(now)); err != nil {
		return dal.BulkJob{}, false, err
	}
	res, err := s.db.ExecContext(ctx, stCampJobTake.SQL, owner, timeArg(until), timeArg(now), campaignID, kind, owner, timeArg(now))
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
	// RowsAffected is 0 too when owner renewed within the same second (no
	// value changed): the row says who holds it.
	return j, n == 1 || j.Owner == owner && j.ClaimUntil.After(now), nil
}

func (s *CampaignStore) Renew(ctx context.Context, campaignID int64, kind, owner string, until time.Time, checkpoint int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, stCampJobRenew.SQL, timeArg(until), checkpoint, timeArg(time.Now()), campaignID, kind, owner)
	if err != nil {
		return false, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return true, nil
	}
	j, err := s.Job(ctx, campaignID, kind) // nothing changed, or another owner
	if err != nil {
		return false, err
	}
	return j.Owner == owner, nil
}

func (s *CampaignStore) Job(ctx context.Context, campaignID int64, kind string) (dal.BulkJob, error) {
	var j dal.BulkJob
	var until string
	err := s.db.QueryRowContext(ctx, stCampJob.SQL, campaignID, kind).Scan(&j.CampaignID, &j.Kind, &j.Owner, &until, &j.Checkpoint)
	j.ClaimUntil = parseUTC(sqlTime, until)
	return j, err
}

func (s *CampaignStore) Release(ctx context.Context, campaignID int64, kind, owner string) error {
	_, err := s.db.ExecContext(ctx, stCampJobRelease.SQL, timeArg(time.Unix(0, 0)), timeArg(time.Now()), campaignID, kind, owner)
	return err
}

func (s *CampaignStore) DeleteJobs(ctx context.Context, campaignID int64) error {
	_, err := s.db.ExecContext(ctx, stCampJobsDelete.SQL, campaignID)
	return err
}
