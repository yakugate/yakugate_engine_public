package pipeline

// campaignReceipts decides whether a bulk campaign's message has its receipts
// pushed (Saleem, 19 Nov 2026; the account's Campaigns tab, push_receipts,
// config/0195): when the account says no, the message is queued as if its
// client had asked for no receipt — the same carry as an account with
// dlr_levels = none (Account.NoReceipts) — so every push site and the receipt
// fee, which all ask model.WantsTerminalReceipt, already say no. Its receipts
// are still matched, recorded and counted on the campaign's summary rows;
// they only do not reach the account's DLR channel (bind or webhook). Live
// traffic (BulkID 0) is never touched here. The setting is read when the
// message is queued: a change applies to the messages sent after it.
func campaignReceipts(e *Envelope) {
	if e == nil || e.Msg == nil || e.Msg.BulkID == 0 || e.Account == nil {
		return
	}
	if e.Account.Campaigns().PushReceipts {
		return
	}
	e.Msg.NoReceipt = true
	e.Msg.FailureReceiptOnly = false
	e.Msg.WantIntermediateReceipt = false
}
