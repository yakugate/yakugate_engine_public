package smppserver

// The wire log on the client side (Saleem, 12 Nov 2026): every PDU between
// us and a client whose account's wire_log is on — its submit_sm and our
// submit_sm_resp (or generic_nack), the deliver_sm we give it (a receipt, an
// MO) and its deliver_sm_resp. A submit_sm is held until it is known what it
// became: the message id our answer carries, or the id of its refusal row
// (wireRefused).

import (
	"encoding/binary"
	"strconv"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/refdata"
	"github.com/yakugate/yakugate/internal/wire"
	"github.com/yakugate/yakugate/lib/smpp/pdu"
)

// privacyOfAccount is the account's company privacy as the wire log reads it.
func privacyOfAccount(a *refdata.Account) model.Privacy {
	if a == nil {
		return model.PrivacyPlain
	}
	switch a.BodyPrivacy {
	case "all_encrypted":
		return model.PrivacyEncrypted
	case "pii_masked":
		return model.PrivacyMasked
	}
	return model.PrivacyPlain
}

// wireAccount is the session's account when it keeps its wire log.
func (p *Process) wireAccount(s *session) *refdata.Account {
	if s == nil || s.acct == nil || !wire.Account(s.acct.ID) {
		return nil
	}
	return p.liveAccount(s)
}

// wireSessionName names the bind in a wire row.
func wireSessionName(s *session) string {
	if s.acct == nil {
		return ""
	}
	return s.acct.Username + "#" + strconv.Itoa(s.slot)
}

// wireToken is a submit's token: the session's own id and the sequence.
func wireToken(s *session, seq uint32) string {
	return s.wireID + ":" + strconv.FormatUint(uint64(seq), 10)
}

func (p *Process) wireBase(s *session, a *refdata.Account, way string) dal.WireRow {
	return dal.WireRow{AccountID: a.ID, CompanyID: a.CompanyID, Side: dal.WireClient, Way: way,
		Session: wireSessionName(s), Privacy: privacyOfAccount(a)}
}

// wireSubmitIn holds a client's submit_sm until what it became is known. A
// part of a long message is marked: its rows wait for the joined message
// (wirePartsJoined), not for the part's own id.
func (p *Process) wireSubmitIn(s *session, pd *pdu.PDU) {
	a := p.wireAccount(s)
	if a == nil {
		return
	}
	tok := wireToken(s, pd.Header.SequenceNumber)
	if p.assembler != nil {
		if b, err := pdu.DecodeSubmitSM(pd.Body); err == nil {
			if _, total, _, _, isPart := b.Concat(); isPart && total > 1 {
				p.wireIsPart.Store(tok, true)
			}
		}
	}
	wire.Hold(tok, wire.SMPP(p.wireBase(s, a, dal.WireIn), pdu.Frame(pd), s.packedGSM7()))
}

// partToken is what a long message's part is held under once its id is
// known: the joined message (or its refusal) releases it.
func partToken(partID string) string { return "part:" + partID }

// wirePartsJoined files every part's submit_sm and answer of a long message
// under what it became: id (the message, or its refusal row), kind.
func (p *Process) wirePartsJoined(whole *model.Message, acct *refdata.Account, id, kind string) {
	if whole == nil || id == "" || acct == nil || !wire.Account(acct.ID) {
		return
	}
	toks := make([]string, 0, len(whole.PartIDs))
	for _, pid := range whole.PartIDs {
		toks = append(toks, partToken(pid))
	}
	wire.Release(toks, wire.Matched{MsgID: id, CompanyID: acct.CompanyID, AccountID: acct.ID, Kind: kind,
		Privacy: privacyOfAccount(acct)})
}

// wireSent sees every PDU the session sends (session.send): a
// submit_sm_resp that names its message files its submit_sm and itself
// under it; one that names none (a refusal) waits for wireRefused.
func (p *Process) wireSent(s *session, b []byte) {
	h, ok := pdu.Head(b)
	if !ok || (h.CommandID != pdu.SubmitSMResp && h.CommandID != pdu.GenericNack) {
		return
	}
	a := p.wireAccount(s)
	if a == nil {
		return
	}
	tok := wireToken(s, h.SequenceNumber)
	_, part := p.wireIsPart.LoadAndDelete(tok)
	if h.CommandID == pdu.SubmitSMResp && h.CommandStatus == pdu.ESME_ROK && len(b) > pdu.HeaderLen {
		if id := pdu.DecodeSubmitSMResp(b[pdu.HeaderLen:]); id != "" && part {
			// A part, acked with its own id: held until its message is
			// joined (wirePartsJoined).
			wire.Hold(tok, wire.SMPP(p.wireBase(s, a, dal.WireOut), b, s.packedGSM7()))
			wire.Rename(tok, partToken(id))
			return
		} else if id != "" {
			wire.Release([]string{tok}, wire.Matched{MsgID: id, CompanyID: a.CompanyID, AccountID: a.ID,
				Kind: dal.WireMT, Privacy: privacyOfAccount(a)})
		}
	}
	wire.Hold(tok, wire.SMPP(p.wireBase(s, a, dal.WireOut), b, s.packedGSM7()))
}

// wireRefused files a refused submit_sm (seq) and our answer under its
// refusal row's id.
func (p *Process) wireRefused(s *session, seq uint32, id string) {
	a := p.wireAccount(s)
	if a == nil || id == "" {
		return
	}
	wire.Release([]string{wireToken(s, seq)}, wire.Matched{MsgID: id, CompanyID: a.CompanyID, AccountID: a.ID,
		Kind: dal.WireReject, Privacy: privacyOfAccount(a)})
}

// wireDeliverOut keeps a deliver_sm we give the client for message msgID
// (kind dal.WireDLR or dal.WireMO), and waits for its deliver_sm_resp.
func (p *Process) wireDeliverOut(s *session, kind, msgID string, companyID int64, frame []byte) {
	a := p.wireAccount(s)
	if a == nil || msgID == "" || len(frame) < pdu.HeaderLen {
		return
	}
	if companyID == 0 {
		companyID = a.CompanyID
	}
	out := p.wireBase(s, a, dal.WireOut)
	out.MsgID, out.CompanyID, out.Kind = msgID, companyID, kind
	wire.Note(wire.SMPP(out, frame, s.packedGSM7()))
	in := out
	in.Way = dal.WireIn
	s.respMu.Lock()
	if s.wireWait == nil {
		s.wireWait = map[uint32]dal.WireRow{}
	}
	s.wireWait[binary.BigEndian.Uint32(frame[12:16])] = in
	s.respMu.Unlock()
}

// wireDeliverResp files the client's deliver_sm_resp beside its deliver_sm.
func (p *Process) wireDeliverResp(s *session, pd *pdu.PDU) {
	s.respMu.Lock()
	r, ok := s.wireWait[pd.Header.SequenceNumber]
	if ok {
		delete(s.wireWait, pd.Header.SequenceNumber)
	}
	s.respMu.Unlock()
	if ok {
		wire.Note(wire.SMPP(r, pdu.Frame(pd), s.packedGSM7()))
	}
}
