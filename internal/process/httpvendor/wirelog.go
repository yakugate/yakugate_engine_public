package httpvendor

// The wire log on the vendor side (Saleem, 12 Nov 2026): every send call to
// a vendor whose wire_log is on, request and answer as they went (secrets
// masked by the call recorder), one row for each message the call carried
// — every recipient of a bulk call, every part of a long message sent as
// one call.

import (
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/vendors/httpadapter"
	"github.com/yakugate/yakugate/internal/wire"
)

// wireCall keeps the newest call rec holds (the one whose answer counted)
// under each of msgs. Every call the recorder kept — a failover host, a
// login — is kept too, oldest first.
func (p *Process) wireCall(v vendorAdapter, rec *httpadapter.CallRecorder, msgs []model.Message) {
	if !wire.Vendor(v.id) || rec == nil {
		return
	}
	calls := rec.Calls()
	if len(calls) == 0 {
		return
	}
	for _, m := range msgs {
		base := dal.WireRow{MsgID: m.ID, CompanyID: m.CompanyID, AccountID: m.AccountID, VendorID: v.id,
			Kind: dal.WireMT, Side: dal.WireVendor, Way: dal.WireOut, Part: m.ConcatSeq, Privacy: dal.PrivacyOf(m)}
		for _, c := range calls {
			wire.Note(wire.FromCall(base, c.Method, c.URL, c.ReqHeaders, c.ReqBody, c.ReqCut, c.Status,
				c.RespHeaders, c.RespBody, c.RespCut, c.SentAt, c.Took))
		}
	}
}
