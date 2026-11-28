package mssql

// The doors' refused calls (hot/0093, 24 Nov 2026): door_rejects_0_<day>,
// MySQL's records_doorrejects.go, written as the wire log is.

import (
	"context"
	"database/sql"
	"time"

	"github.com/yakugate/yakugate/internal/billingstore"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
)

var _ dal.DoorRejectRows = (*RecordStore)(nil)

var recDoorRejectCols = jcols("reject_id", jID, "door", jTxt, "vendor_id", jBig, "vendor_cid", jTxt, "method", jTxt,
	"path", jTxt, "query", jMax, "ip", jTxt, "http_status", jInt, "reason_code", jTxt, "reason", jTxt, "calls", jBig,
	"req_headers", jMax, "req_body", jMax, "req_cut", jInt, "deployment_id", jTxt, "at", jTime, "first_at", jTime, "last_at", jTime)

var (
	stRecDoorRejectInsert = RecordStmts.Add("record.door_rejects.insert", "INSERT INTO {t} ("+jNames(recDoorRejectCols, "")+") SELECT "+
		jNames(recDoorRejectCols, "j.")+" FROM "+jRows(recDoorRejectCols)+jInOrder, false)
	stRecDoorRejectThere = RecordStmts.Add("record.door_rejects.there", `SELECT j.v FROM OPENJSON(@p1)
		WITH (v CHAR(26) COLLATE Latin1_General_100_BIN2 '$') AS j
		WHERE EXISTS (SELECT 1 FROM {t} AS t WHERE t.reject_id = j.v)`, false)
)

// WriteDoorRejects files the rows in their day's table (UTC), made when
// missing.
func (s *RecordStore) WriteDoorRejects(ctx context.Context, rows []dal.DoorReject, once bool) error {
	byTable := map[string][]dal.DoorReject{}
	var order []string
	for _, r := range rows {
		if r.RejectID == "" {
			r.RejectID = dal.NewTryID()
		}
		if r.At.IsZero() {
			r.At = time.Now()
		}
		r.At = r.At.UTC()
		t := billingstore.RecordTableName(billingstore.KindDoorRejects, 0, r.At)
		if _, ok := byTable[t]; !ok {
			order = append(order, t)
		}
		byTable[t] = append(byTable[t], r)
	}
	for _, table := range order {
		if err := s.ensureRecords(ctx, table); err != nil {
			return err
		}
		rs := byTable[table]
		careful := once
		if err := s.racedAgain(ctx, func(tx *sql.Tx) error {
			err := s.insertDoorRejects(ctx, tx, table, rs, careful)
			careful = true
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *RecordStore) insertDoorRejects(ctx context.Context, tx *sql.Tx, table string, rs []dal.DoorReject, once bool) error {
	if once && len(rs) > 0 {
		ids := make([]string, len(rs))
		for i, r := range rs {
			ids[i] = r.RejectID
		}
		have, err := triesThere(ctx, tx, stRecDoorRejectThere, table, ids)
		if err != nil {
			return err
		}
		var keep []dal.DoorReject
		for _, r := range rs {
			if !have[r.RejectID] {
				keep = append(keep, r)
				have[r.RejectID] = true
			}
		}
		rs = keep
	}
	if len(rs) == 0 {
		return nil
	}
	rows := make([][]any, 0, len(rs))
	for _, r := range rs {
		calls := int64(r.Calls)
		if calls < 1 {
			calls = 1
		}
		depl := r.Deployment
		if depl == "" {
			depl = deployment.ID()
		}
		rows = append(rows, []any{r.RejectID, rTrunc(r.Door, 8), rNZ(r.VendorID), rStr(rTrunc(r.VendorCID, 64)), rStr(rTrunc(r.Method, 8)),
			rStr(rTrunc(r.Path, 255)), rStr(r.Query), rStr(rTrunc(r.IP, 64)), r.HTTPStatus, rTrunc(r.ReasonCode, 32), rStr(rTrunc(r.Reason, 255)),
			calls, rStr(r.ReqHeaders), rStr(r.ReqBody), rBool(r.ReqCut), rStr(rTrunc(depl, 64)),
			rTimeText(r.At), rTimeText(r.FirstAt), rTimeText(r.LastAt)})
	}
	_, err := rExec(ctx, tx, stRecDoorRejectInsert, rOn(stRecDoorRejectInsert.SQL, "t", table), rJSON(rows))
	return s.forgetIfMissing(err, table)
}
