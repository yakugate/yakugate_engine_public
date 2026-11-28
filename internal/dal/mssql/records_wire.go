package mssql

// The wire log on SQL Server (hot/0084, Saleem 12 Nov 2026): what
// internal/dal/mysql/records_wire.go writes, read from one JSON parameter per
// day table.

import (
	"context"
	"database/sql"
	"time"

	"github.com/yakugate/yakugate/internal/billingstore"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
)

var _ dal.WireRows = (*RecordStore)(nil)

var recWireCols = jcols("wire_id", jID, "msg_id", jID, "request_id", jTxt, "part", jInt, "kind", jTxt, "side", jTxt, "way", jTxt,
	"protocol", jTxt, "account_id", jBig, "vendor_id", jBig, "session", jTxt, "command", jTxt, "seq", jBig, "command_status", jBig,
	"pdu_hex", jMax, "pdu_cut", jInt, "fields", jMax, "method", jTxt, "url", jTxt, "req_headers", jMax, "req_body", jMax,
	"req_cut", jInt, "http_status", jInt, "resp_headers", jMax, "resp_body", jMax, "resp_cut", jInt, "sealed", jInt,
	"took_ms", jBig, "deployment_id", jTxt, "at", jTime)

var (
	stRecWireInsert = RecordStmts.Add("record.wire.insert", "INSERT INTO {t} ("+jNames(recWireCols, "")+") SELECT "+
		jNames(recWireCols, "j.")+" FROM "+jRows(recWireCols)+jInOrder, false)
	stRecWireThere = RecordStmts.Add("record.wire.there", `SELECT j.v FROM OPENJSON(@p1)
		WITH (v CHAR(26) COLLATE Latin1_General_100_BIN2 '$') AS j
		WHERE EXISTS (SELECT 1 FROM {t} AS t WHERE t.wire_id = j.v)`, false)
)

func recWireOf(r dal.WireRow) string {
	return billingstore.TableOf(billingstore.KindWire, r.CompanyID, r.MsgID, r.At)
}

// WriteWire files wire rows (MySQL's WriteWire): one INSERT per day table.
// once: a row already there is left out; a row another writer made meanwhile
// is read the second time round either way.
func (s *RecordStore) WriteWire(ctx context.Context, rows []dal.WireRow, once bool) error {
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
		t := recWireOf(r)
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
			err := s.insertWire(ctx, tx, table, rs, careful)
			careful = true
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *RecordStore) insertWire(ctx context.Context, tx *sql.Tx, table string, rs []dal.WireRow, once bool) error {
	if once && len(rs) > 0 {
		ids := make([]string, len(rs))
		for i, r := range rs {
			ids[i] = r.WireID
		}
		have, err := triesThere(ctx, tx, stRecWireThere, table, ids)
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
	rows := make([][]any, 0, len(rs))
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
		rows = append(rows, []any{r.WireID, r.MsgID, rStr(rTrunc(r.RequestID, 64)), rNZi(r.Part), r.Kind, r.Side, r.Way, r.Protocol,
			rNZ(r.AccountID), rNZ(r.VendorID), rStr(rTrunc(r.Session, 64)), rStr(rTrunc(r.Command, 24)), seq, cs,
			rStr(r.PDUHex), rBool(r.PDUCut), rStr(r.Fields), rStr(rTrunc(r.Method, 8)), rStr(rTrunc(r.URL, 2048)),
			rStr(r.ReqHeaders), rStr(r.ReqBody), rBool(r.ReqCut), rNZi(r.HTTPStatus), rStr(r.RespHeaders), rStr(r.RespBody),
			rBool(r.RespCut), rBool(r.Sealed), took, rStr(deployment.ID()), rTimeText(r.At)})
	}
	_, err := rExec(ctx, tx, stRecWireInsert, rOn(stRecWireInsert.SQL, "t", table), rJSON(rows))
	return s.forgetIfMissing(err, table)
}
