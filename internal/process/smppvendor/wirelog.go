package smppvendor

// The wire log on the vendor side (Saleem, 12 Nov 2026): every PDU between
// us and a vendor whose wire_log is on — our submit_sm per part and its
// submit_sm_resp, the vendor's deliver_sm (a receipt, an MO, a part of a
// long MO) and our deliver_sm_resp. What came in is held until its message
// is known (wire.Hold, released by the receipt and MO services).

import (
	"strconv"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/wire"
	"github.com/yakugate/yakugate/lib/smpp/pdu"
)

// wireSession names a session in a wire row: the vendor's cid and its slot.
func wireSession(v vendorConn, key sessionKey) string { return v.cid + "#" + strconv.Itoa(key.Idx) }

// wireMT keeps one PDU of an outgoing message (way: dal.WireOut for our
// submit_sm, dal.WireIn for the vendor's answer).
func (p *Process) wireMT(v vendorConn, key sessionKey, m model.Message, way string, part int, frame []byte) {
	if !wire.Vendor(v.id) {
		return
	}
	wire.Note(wire.SMPP(dal.WireRow{MsgID: m.ID, CompanyID: m.CompanyID, AccountID: m.AccountID, VendorID: v.id,
		Kind: dal.WireMT, Side: dal.WireVendor, Way: way, Part: part, Session: wireSession(v, key),
		Privacy: dal.PrivacyOf(m)}, frame, !onePerOctet(v.gsm7Packing)))
}

// wireAnswer is what a deliver_sm's answer keeps for the wire log.
type wireAnswer struct {
	token  string
	base   dal.WireRow
	packed bool
}

// wireDeliver holds a vendor's deliver_sm under token (its message is not
// known yet) and makes the answer keep our deliver_sm_resp beside it. A
// vendor whose wire log is off: nothing, and token stays "".
func (p *Process) wireDeliver(v vendorConn, key sessionKey, pd *pdu.PDU, receipt bool, token string, a *deliverAnswer) string {
	if !wire.Vendor(v.id) {
		return ""
	}
	if token == "" {
		token = wire.NewToken()
	}
	kind := dal.WireMO
	if receipt {
		kind = dal.WireDLR
	}
	base := dal.WireRow{VendorID: v.id, Kind: kind, Side: dal.WireVendor, Session: wireSession(v, key)}
	packed := !onePerOctet(v.gsm7Packing)
	in := base
	in.Way = dal.WireIn
	wire.Hold(token, wire.SMPP(in, pdu.Frame(pd), packed))
	out := base
	out.Way = dal.WireOut
	a.wire = &wireAnswer{token: token, base: out, packed: packed}
	return token
}
