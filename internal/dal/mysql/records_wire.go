package mysql

// The wire log (hot/0084, Saleem 12 Nov 2026): every SMPP PDU and HTTP
// exchange of a message whose account or vendor keeps one, one row each in
// wire_<company>_<day>, written once, many in one go.

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/billingstore"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
)

var _ dal.WireRows = (*Store)(nil)

const wireCols = "wire_id,msg_id,request_id,part,kind,side,way,protocol,account_id,vendor_id,session,command,seq,command_status," +
	"pdu_hex,pdu_cut,fields,method,url,req_headers,req_body,req_cut,http_status,resp_headers,resp_body,resp_cut,sealed,took_ms," +
	"deployment_id,at"

// wireOf is the table a wire row is filed in: its message's company and day.
func wireOf(r dal.WireRow) string {
	return billingstore.TableOf(billingstore.KindWire, r.CompanyID, r.MsgID, r.At)
}

// WriteWire files wire rows: one multi-row INSERT per day table. once: a
// row already there (its wire_id) is left out; a row another writer made
// meanwhile is read the second time round either way.
func (s *Store) WriteWire(ctx context.Context, rows []dal.WireRow, once bool) error {
	byTable := map[string][]dal.WireRow{}
	var order []string
	for _, r := range rows {
		if r.MsgID == "" {
			continue
		}
		if r.WireID == "" {
			r.WireID = dal.NewTryID()
		}
		if r.At.IsZero() {
			r.At = time.Now()
		}
		r.At = r.At.UTC()
		t := wireOf(r)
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
		err := s.racedAgain(ctx, func(tx *sql.Tx) error {
			err := s.insertWire(ctx, tx, table, rs, careful)
			careful = true // a second round reads what is there
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) insertWire(ctx context.Context, tx *sql.Tx, table string, rs []dal.WireRow, once bool) error {
	if once {
		ids := make([]string, len(rs))
		for i, r := range rs {
			ids[i] = r.WireID
		}
		have, err := presentBy(ctx, tx, table, "wire_id", ids)
		if err != nil {
			return err
		}
		var keep []dal.WireRow
		for _, r := range rs {
			if !have[r.WireID] {
				keep = append(keep, r)
				have[r.WireID] = true
			}
		}
		rs = keep
	}
	if len(rs) == 0 {
		return nil
	}
	n := strings.Count(wireCols, ",") + 1
	row := "(" + placeholders(n-1) + ",FROM_UNIXTIME(CAST(? AS DECIMAL(17,3))))"
	args := make([]any, 0, len(rs)*n)
	for _, r := range rs {
		var cs any
		if r.CommandStatus != nil {
			cs = int64(*r.CommandStatus)
		}
		var seq any
		if r.Seq != 0 {
			seq = int64(r.Seq)
		}
		var took any
		if r.TookMS > 0 {
			took = r.TookMS
		}
		args = append(args, r.WireID, r.MsgID, nsStr(trunc(r.RequestID, 64)), nz(int64(r.Part)), r.Kind, r.Side, r.Way, r.Protocol,
			nz(r.AccountID), nz(r.VendorID), nsStr(trunc(r.Session, 64)), nsStr(trunc(r.Command, 24)), seq, cs,
			nsStr(r.PDUHex), boolInt(r.PDUCut), nsStr(r.Fields), nsStr(trunc(r.Method, 8)), nsStr(trunc(r.URL, 2048)),
			nsStr(r.ReqHeaders), nsStr(r.ReqBody), boolInt(r.ReqCut), nz(int64(r.HTTPStatus)), nsStr(r.RespHeaders),
			nsStr(r.RespBody), boolInt(r.RespCut), boolInt(r.Sealed), took, nsStr(deployment.ID()), ackAtArg(r.At))
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO "+table+" ("+wireCols+") VALUES "+
		strings.TrimSuffix(strings.Repeat(row+",", len(rs)), ","), args...)
	return s.forgetIfMissing(err, table)
}
