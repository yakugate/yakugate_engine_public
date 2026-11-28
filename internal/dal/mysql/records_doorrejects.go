package mysql

// The doors' refused calls (hot/0093, 24 Nov 2026): door_rejects_0_<day>,
// written as the wire log is (records_wire.go).

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/billingstore"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
)

var _ dal.DoorRejectRows = (*Store)(nil)

const doorRejectCols = "reject_id,door,vendor_id,vendor_cid,method,path,query,ip,http_status,reason_code,reason,calls," +
	"req_headers,req_body,req_cut,deployment_id,at,first_at,last_at"

// WriteDoorRejects files the rows in their day's table (UTC), made when
// missing.
func (s *Store) WriteDoorRejects(ctx context.Context, rows []dal.DoorReject, once bool) error {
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
			careful = true // a second round reads what is there
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) insertDoorRejects(ctx context.Context, tx *sql.Tx, table string, rs []dal.DoorReject, once bool) error {
	if once {
		ids := make([]string, len(rs))
		for i, r := range rs {
			ids[i] = r.RejectID
		}
		have, err := presentBy(ctx, tx, table, "reject_id", ids)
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
	const times = 3 // at, first_at, last_at
	n := strings.Count(doorRejectCols, ",") + 1
	row := "(" + placeholders(n-times) + strings.Repeat(",FROM_UNIXTIME(CAST(? AS DECIMAL(17,3)))", times) + ")"
	args := make([]any, 0, len(rs)*n)
	for _, r := range rs {
		calls := r.Calls
		if calls < 1 {
			calls = 1
		}
		depl := r.Deployment
		if depl == "" {
			depl = deployment.ID()
		}
		args = append(args, r.RejectID, trunc(r.Door, 8), nz(r.VendorID), nsStr(trunc(r.VendorCID, 64)), nsStr(trunc(r.Method, 8)),
			nsStr(trunc(r.Path, 255)), nsStr(r.Query), nsStr(trunc(r.IP, 64)), r.HTTPStatus, trunc(r.ReasonCode, 32), nsStr(trunc(r.Reason, 255)),
			calls, nsStr(r.ReqHeaders), nsStr(r.ReqBody), boolInt(r.ReqCut), nsStr(trunc(depl, 64)),
			ackAtArg(r.At), ackAtArg(r.FirstAt), ackAtArg(r.LastAt))
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO "+table+" ("+doorRejectCols+") VALUES "+
		strings.TrimSuffix(strings.Repeat(row+",", len(rs)), ","), args...)
	return s.forgetIfMissing(err, table)
}
