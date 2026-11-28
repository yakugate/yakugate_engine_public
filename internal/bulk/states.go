package bulk

// The states of a campaign (build-spec.md section 2):
//
//	draft ──finalise──▶ preparing ⇄ prep_paused ──▶ prepared ──submit──▶ pending_approval ──approve──▶ approved
//	approved ──time / trigger──▶ running ⇄ paused ──▶ completed | terminated
//	approved ──approval expiry──▶ pending_approval (hold released)
//	draft / prepared / pending_approval / approved ──cancel──▶ cancelled
//	preparing / prep_paused ──prep expiry or a fault──▶ failed
//	any edit ──▶ draft (the hold released)
//	approved / running ──its bundle expired (bundle_expiry pause or
//	                    refuse)──▶ prepared (the hold released; the creator
//	                    picks how to pay again and it is approved again)
const (
	Draft           = "draft"
	Preparing       = "preparing"
	PrepPaused      = "prep_paused"
	Prepared        = "prepared"
	PendingApproval = "pending_approval"
	Rejected        = "rejected"
	Approved        = "approved"
	Running         = "running"
	Paused          = "paused"
	Completed       = "completed"
	Terminated      = "terminated"
	Cancelled       = "cancelled"
	Failed          = "failed"
)

// States is every state, in the order of the drawing.
var States = []string{Draft, Preparing, PrepPaused, Prepared, PendingApproval, Rejected, Approved,
	Running, Paused, Completed, Terminated, Cancelled, Failed}

// moves is every allowed move: from -> the states it may go to.
var moves = map[string][]string{
	Draft:           {Preparing, Cancelled},
	Preparing:       {PrepPaused, Prepared, Failed, Draft, Cancelled},
	PrepPaused:      {Preparing, Failed, Draft, Cancelled},
	Prepared:        {PendingApproval, Approved, Draft, Cancelled},
	PendingApproval: {Approved, Rejected, Draft, Cancelled},
	Rejected:        {Draft},
	Approved:        {Running, PendingApproval, Draft, Cancelled, Prepared},
	Running:         {Paused, Completed, Terminated, Prepared},
	Paused:          {Running, Completed, Terminated},
}

// CanMove says whether a campaign in state from may go to state to. A move to
// the same state is not a move (false). NONE approval level: prepared goes
// straight to approved.
func CanMove(from, to string) bool {
	for _, s := range moves[from] {
		if s == to {
			return true
		}
	}
	return false
}

// From is every state that may move to to (for a guarded update: WHERE state
// IN From(to)).
func From(to string) []string {
	var out []string
	for _, from := range States {
		if CanMove(from, to) {
			out = append(out, from)
		}
	}
	return out
}

// Final says a state is an end: the hold not used is given back and the
// campaign's prepared rows, uploaded rows, drops and jobs are deleted. The
// campaign row, its events and the summaries stay for good.
func Final(state string) bool {
	switch state {
	case Completed, Terminated, Cancelled, Failed:
		return true
	}
	return false
}

// Holding says money (or units, or credit) may be held for a campaign in this
// state: from approval until it ends.
func Holding(state string) bool {
	switch state {
	case Approved, Running, Paused:
		return true
	}
	return false
}

// Why an approved or running campaign is not sending now (waiting_reason).
const (
	WaitNone     = ""
	WaitQuiet    = "quiet"
	WaitSwitch   = "switch"
	WaitSchedule = "schedule"
	// WaitSpread: a running campaign with a spread has sent this window's
	// share (per_hour rows every spread_minutes); the rest goes in the next
	// window (23 Nov 2026; it said "schedule" before).
	WaitSpread        = "spread"
	WaitMaxRunning    = "max_running"
	WaitBalance       = "balance"
	WaitVendorBusy    = "vendor_busy"
	WaitNetworkPaused = "network_paused"
	// WaitDeployment: no gateway that may send it is running bulk-run (the
	// account is not served here, or a vendor of its rows is not placed
	// here). Not in the spec's list; added 19 Nov 2026 (see the log).
	WaitDeployment = "deployment"
	// WaitBundleExpired: the bundle the campaign held units on expired
	// (bundle_expiry pause): it is back in prepared, its hold given back,
	// for the creator to pick how to pay and have it approved again.
	// WaitBundleExpires: bundle_expiry refuse, and the campaign, started
	// now, would still be sending after its bundle expires: the same, back
	// in prepared. Not in the spec's list; added 19 Nov 2026 (E-finish).
	WaitBundleExpired = "bundle_expired"
	WaitBundleExpires = "bundle_expires"
	// WaitAccountOff: the account or its company is suspended, or the
	// account has expired (review, 19 Nov 2026): nothing of it is prepared
	// or sent until it is on again.
	WaitAccountOff = "account_off"
)

// The kinds of bulk_events rows (build-spec.md section 1).
const (
	EvCreated         = "created"
	EvEdited          = "edited"
	EvFiles           = "files"
	EvPrepareStarted  = "prepare_started"
	EvPrepPaused      = "prep_paused"
	EvPrepResumed     = "prep_resumed"
	EvPrepared        = "prepared"
	EvHLRCharged      = "hlr_charged"
	EvSubmitted       = "submitted"
	EvApproved        = "approved"
	EvRejected        = "rejected"
	EvApprovalExpired = "approval_expired"
	EvHeld            = "held"
	EvHoldRefused     = "hold_refused"
	EvStarted         = "started"
	EvPaused          = "paused"
	EvResumed         = "resumed"
	EvNetPaused       = "net_paused"
	EvNetResumed      = "net_resumed"
	EvQuiet           = "quiet"
	EvSwitch          = "switch"
	EvDroppedValidity = "dropped_validity"
	EvCompleted       = "completed"
	EvTerminated      = "terminated"
	EvCancelled       = "cancelled"
	EvExpired         = "expired"
	EvRefunded        = "refunded"
	EvTestSent        = "test_sent"
	EvFailed          = "failed"
	// EvBundleExpired: the campaign went back to prepared because of its
	// bundle's expiry (detail: mode pause | refuse, bundle_id, expires_at).
	// Added 19 Nov 2026 (E-finish).
	EvBundleExpired = "bundle_expired"
	// EvLost: rows marked sending whose message never reached its queue (a
	// bulk-run that stopped between the two): dropped, reason lost, their
	// money given back. Added 19 Nov 2026 (E-finish).
	EvLost = "lost"
	// EvRequeued: rows a stopped bulk-run left sending before their turn
	// came (never handed to a queue): put back to ready, sent later, their
	// money still held (detail: rows). Added 23 Nov 2026 (NEWB-F5).
	EvRequeued = "requeued"
	// EvReprepare: a prepare started again from the prepared rows (the
	// text changed after the files were deleted). Added 19 Nov 2026.
	EvReprepare = "reprepare_started"
)

// The states of a prepared row (bulk_rows.state).
//
//	ready ──▶ sending ──▶ sent
//	            │ └─(queue away for now)──▶ ready
//	            └─(refused, or lost)──▶ dropped
//	ready ──(past its validity)──▶ refunded
//
// sending (19 Nov 2026, E-finish): the row has its message id and is being
// queued. A bulk-run marks a batch sending, queues each row, then marks
// those queued sent; a row left sending by a bulk-run that stopped is
// looked at by the next owner: its message's record is there = sent (and
// counted spent then), not there after YAKU_BULK_LOST_SEC = dropped, reason
// lost, its money given back. Each move is guarded by the state it leaves,
// so a row is counted once.
const (
	RowReady    = "ready"
	RowSending  = "sending"
	RowSent     = "sent"
	RowDropped  = "dropped"
	RowRefunded = "refunded"
)

// PaidUnits is the reason a sending row carries when it is paid with the
// campaign's held bundle units (else ""): the owner that settles it after a
// stop counts the units, not money, as the first owner did.
const PaidUnits = "units"

// The reasons a row is dropped (bulk_drops.reason, bulk_rows.reason).
const (
	DropDuplicate   = "duplicate"
	DropBadNumber   = "bad_number"
	DropBlocked     = "blocked"
	DropNoRoute     = "no_route"
	DropBadTemplate = "bad_template"
	DropTooLong     = "too_long"
	DropValidity    = "validity"
	// DropLost: a row left sending whose message never reached its queue.
	DropLost = "lost"
	// DropRefusedPrefix + the pipeline's code: a refusal of the dry run.
	DropRefusedPrefix = "refused:"
)

// SendDropFile is the bulk_drops file id of the rows dropped while sending
// (blocked since approval, past their validity, refused, lost in a stop):
// line_no = the row's seq (NEWB-F6, 23 Nov 2026). Below the re-prepare
// files (bulkprep.ReprepareFile, 9,000,000); an Admin API file id never
// reaches it. Deleted with the other drops when the campaign ends (Cleanup).
const SendDropFile = 8_000_000

// Pay sources (bulk_campaigns.pay_source).
const (
	PayBalance = "balance"
	PayBundle  = "bundle"
)

// Job kinds (bulk_jobs.kind).
const (
	JobPrep = "prep"
	JobRun  = "run"
	// JobHLR is not a job: the row of bulk_jobs kind hlr holds the
	// prepare's charge mark (ChargeMark), owned by nobody.
	JobHLR = "hlr"
)

// RefuseBundleExpires is the refusal of a hold whose campaign would still
// be sending after its bundle expires (bundle_expiry refuse; 402).
const RefuseBundleExpires = "BUNDLE_EXPIRES"
