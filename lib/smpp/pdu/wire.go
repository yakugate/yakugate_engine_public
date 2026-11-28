package pdu

// What the wire log (Saleem, 12 Nov 2026) keeps of a PDU: its octets, read
// back into fields a person can follow, and — for a company that hides
// numbers — the same octets with the addresses and the text blanked.

import (
	"encoding/binary"
	"encoding/hex"
)

// Frame is p's octets as they went over the wire: the header (its length
// worked out from the body, as on the wire) and the body.
func Frame(p *PDU) []byte {
	if p == nil {
		return nil
	}
	return encode(p.Header.CommandID, p.Header.CommandStatus, p.Header.SequenceNumber, p.Body)
}

var commandNames = map[uint32]string{
	BindReceiver: "bind_receiver", BindTransmitter: "bind_transmitter", BindTransceiver: "bind_transceiver",
	BindReceiverResp: "bind_receiver_resp", BindTxResp: "bind_transmitter_resp", BindTrxResp: "bind_transceiver_resp",
	SubmitSM: "submit_sm", SubmitSMResp: "submit_sm_resp", DeliverSM: "deliver_sm", DeliverSMResp: "deliver_sm_resp",
	Unbind: "unbind", UnbindResp: "unbind_resp", EnquireLink: "enquire_link", EnquireLinkResp: "enquire_link_resp",
	SubmitMulti: "submit_multi", GenericNack: "generic_nack",
}

// CommandName is the spec name of a command_id, hex for one we do not name.
func CommandName(id uint32) string {
	if n, ok := commandNames[id]; ok {
		return n
	}
	return hexWord(id)
}

func hexWord(v uint32) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return "0x" + hex.EncodeToString(b[:])
}

// Head reads a frame's header; ok is false for fewer than 16 octets.
func Head(frame []byte) (h Header, ok bool) {
	if len(frame) < HeaderLen {
		return h, false
	}
	return Header{
		CommandLength:  binary.BigEndian.Uint32(frame[0:4]),
		CommandID:      binary.BigEndian.Uint32(frame[4:8]),
		CommandStatus:  binary.BigEndian.Uint32(frame[8:12]),
		SequenceNumber: binary.BigEndian.Uint32(frame[12:16]),
	}, true
}

// smSpans are where a submit_sm or deliver_sm body keeps what names a person:
// the two addresses, short_message, and the message_payload TLV's value
// (offsets into the body; end exclusive).
type smSpans struct {
	src, dst, sm, payload [2]int
}

// spansOf walks a submit_sm / deliver_sm body as DecodeSubmitSM does.
func spansOf(body []byte) (sp smSpans, ok bool) {
	i := 0
	skipC := func() (start, end int, ok bool) {
		start = i
		for i < len(body) {
			if body[i] == 0 {
				end = i
				i++
				return start, end, true
			}
			i++
		}
		return 0, 0, false
	}
	skipB := func(n int) bool {
		if i+n > len(body) {
			return false
		}
		i += n
		return true
	}
	if _, _, ok := skipC(); !ok { // service_type
		return sp, false
	}
	if !skipB(2) { // source ton, npi
		return sp, false
	}
	s, e, ok := skipC()
	if !ok {
		return sp, false
	}
	sp.src = [2]int{s, e}
	if !skipB(2) {
		return sp, false
	}
	if s, e, ok = skipC(); !ok {
		return sp, false
	}
	sp.dst = [2]int{s, e}
	if !skipB(3) { // esm_class, protocol_id, priority_flag
		return sp, false
	}
	if _, _, ok := skipC(); !ok { // schedule_delivery_time
		return sp, false
	}
	if _, _, ok := skipC(); !ok { // validity_period
		return sp, false
	}
	if !skipB(4) { // registered_delivery, replace_if_present, data_coding, sm_default_msg_id
		return sp, false
	}
	if i >= len(body) {
		return sp, false
	}
	n := int(body[i])
	i++
	if i+n > len(body) {
		return sp, false
	}
	sp.sm = [2]int{i, i + n}
	i += n
	for i+4 <= len(body) {
		tag := binary.BigEndian.Uint16(body[i : i+2])
		l := int(binary.BigEndian.Uint16(body[i+2 : i+4]))
		i += 4
		if i+l > len(body) {
			break
		}
		if tag == 0x0424 {
			sp.payload = [2]int{i, i + l}
		}
		i += l
	}
	return sp, true
}

// Redact is frame with the source and destination addresses and the text
// (short_message, message_payload) of a submit_sm or deliver_sm overwritten
// with '*' — same length, so the PDU still reads — for a company whose
// numbers are hidden (pii_masked). Any other PDU comes back as it is.
func Redact(frame []byte) []byte {
	out := append([]byte(nil), frame...)
	h, ok := Head(out)
	if !ok || (h.CommandID != SubmitSM && h.CommandID != DeliverSM) {
		return out
	}
	body := out[HeaderLen:]
	sp, ok := spansOf(body)
	if !ok {
		// Not a body we can walk: hide all of it rather than show a number.
		for i := range body {
			body[i] = '*'
		}
		return out
	}
	for _, r := range [][2]int{sp.src, sp.dst, sp.sm, sp.payload} {
		for i := r[0]; i < r[1]; i++ {
			body[i] = '*'
		}
	}
	return out
}

// Inspect reads a frame into the fields the wire log shows beside its hex:
// the header, and for submit_sm / deliver_sm every field, the concatenation
// (UDH or SAR), the TLVs and the text (packed: a GSM-7 text comes packed,
// 7-bit, as the link's gsm7_packing says); for submit_sm_resp the message id.
func Inspect(frame []byte, packed bool) map[string]any {
	h, ok := Head(frame)
	if !ok {
		return map[string]any{"error": "shorter than a PDU header"}
	}
	f := map[string]any{
		"command":        CommandName(h.CommandID),
		"command_length": h.CommandLength,
		"command_status": StatusName(h.CommandStatus),
		"sequence":       h.SequenceNumber,
	}
	body := frame[HeaderLen:]
	switch h.CommandID {
	case SubmitSMResp:
		if len(body) > 0 {
			f["message_id"] = DecodeSubmitSMResp(body)
		}
	case SubmitSM, DeliverSM:
		s, err := DecodeSubmitSM(body)
		if err != nil {
			f["error"] = "body could not be read: " + err.Error()
			return f
		}
		f["service_type"] = s.ServiceType
		f["source_addr_ton"], f["source_addr_npi"], f["source_addr"] = s.SourceAddrTON, s.SourceAddrNPI, s.SourceAddr
		f["dest_addr_ton"], f["dest_addr_npi"], f["destination_addr"] = s.DestAddrTON, s.DestAddrNPI, s.DestinationAddr
		f["esm_class"], f["protocol_id"], f["priority_flag"] = s.ESMClass, s.ProtocolID, s.PriorityFlag
		f["schedule_delivery_time"], f["validity_period"] = s.ScheduleDelivery, s.ValidityPeriod
		f["registered_delivery"], f["replace_if_present_flag"] = s.RegisteredDelivery, s.ReplaceIfPresent
		f["data_coding"], f["sm_default_msg_id"], f["sm_length"] = s.DataCoding, s.SMDefaultMsgID, len(s.ShortMessage)
		if len(s.MessagePayload) > 0 {
			f["message_payload_length"] = len(s.MessagePayload)
		}
		if ref, total, seq, rest, isPart := s.Concat(); isPart {
			f["concat"] = map[string]any{"ref": ref, "total": total, "seq": seq}
			msg := s.MessageBytes()
			f["text"] = ReadText(msg, len(msg)-len(rest), s.DataCoding, packed, true)
		} else {
			f["text"] = ReadText(s.MessageBytes(), 0, s.DataCoding, packed, false)
		}
		if s.UserMessageRef != "" {
			f["user_message_reference"] = s.UserMessageRef
		}
		if s.ReceiptedMessageID != "" {
			f["receipted_message_id"] = s.ReceiptedMessageID
			f["message_state"] = s.MessageState
		}
		if tlvs := tlvList(body); len(tlvs) > 0 {
			f["tlvs"] = tlvs
		}
	}
	return f
}

// tlvList is a submit_sm / deliver_sm body's optional parameters: tag and
// value as hex (message_payload's value left out: it is the text).
func tlvList(body []byte) []map[string]any {
	sp, ok := spansOf(body)
	if !ok {
		return nil
	}
	i := sp.sm[1]
	var out []map[string]any
	for i+4 <= len(body) {
		tag := binary.BigEndian.Uint16(body[i : i+2])
		l := int(binary.BigEndian.Uint16(body[i+2 : i+4]))
		i += 4
		if i+l > len(body) {
			break
		}
		t := map[string]any{"tag": "0x" + hex.EncodeToString(body[i-4:i-2]), "length": l}
		if tag != 0x0424 {
			t["value"] = hex.EncodeToString(body[i : i+l])
		}
		out = append(out, t)
		i += l
	}
	return out
}
