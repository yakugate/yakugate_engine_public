package dal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/yakugate/yakugate/internal/platform/config"
)

// Bulk campaigns (Saleem, 19 Nov 2026; build-spec.md of the portal repo's
// products_docs/engineering/bulk-campaigns). Two areas:
//
//   - BulkCampaigns, in the CONFIG store (config/0197): the campaign rows,
//     their events, the operators' kill switches, the networks paused per
//     campaign and the test sends; and the contact groups a campaign names
//     (the Admin API's portal_contacts / portal_groups /
//     portal_group_contacts).
//   - CampaignStore, in the CAMPAIGN store (YAKU_CAMPAIGN_DSN, campaign/0001):
//     the uploaded rows, the prepared rows, the dropped rows and the jobs.
//
// Money is in micro-units of the company's currency: the live balance's
// units, a ten-thousandth (billing.MicroFactor).

// ErrCampaignsOff: the gateway has no campaign database (YAKU_CAMPAIGN_DSN).
var ErrCampaignsOff = errors.New("dal: campaigns are off on this gateway (no YAKU_CAMPAIGN_DSN)")

// BulkCampaign is one bulk_campaigns row.
type BulkCampaign struct {
	ID, CompanyID, AccountID     int64
	Name, State, WaitingReason   string
	Sender, Body                 string
	TemplateID                   int64 // 0 = none
	Layout, GroupIDs             string
	PaySource                    string
	ScheduleAt                   time.Time // zero = start when triggered
	PerHour                      int64     // rows a spread window (0 = no spread)
	SpreadMinutes                int64     // the spread window, minutes (config/0201; 60 = an hour)
	TotalRows, KeptRows          int64
	DupRows, BadRows             int64
	EstParts, EstCostMicro       int64
	EstUnits                     int64
	HLRLookups, HLRChargedMicro  int64
	HeldMicro, HeldUnits         int64
	HeldCreditMicro, BundleID    int64
	SpentMicro, SpentUnits       int64
	RefundedMicro, RefundedUnits int64
	SentRows, DroppedRows        int64
	PrepDone, PrepETASec, RunSeq int64
	ApprovalLevel                string
	ApprovalStatus               string
	ApprovedAt                   time.Time
	ApprovalExpiresAt            time.Time
	CreatedBy                    int64
	CreatedAt, UpdatedAt         time.Time
	StartedAt, FinishedAt        time.Time
	OwnerDeployment, Error       string
}

// BulkMove is a guarded change of state: made only while the row is in one
// of From. Stamps: Started sets started_at when not yet set, Finished sets
// finished_at; Error replaces error when not nil; Wait replaces
// waiting_reason when not nil.
type BulkMove struct {
	From     []string
	To       string
	At       time.Time
	Started  bool
	Finished bool
	Error    *string
	Wait     *string
	// ClearApproval empties approval_status, approved_at and
	// approval_expires_at (a campaign sent back to prepared, 19 Nov 2026).
	ClearApproval bool
	// ClearStarted empties started_at: a campaign sent back to prepared
	// starts its slots and validity again when it runs again.
	ClearStarted bool
}

// BulkTotals is what prepare found, written when it ends.
type BulkTotals struct {
	TotalRows, KeptRows, DupRows, BadRows int64
	EstParts, EstCostMicro, EstUnits      int64
}

// BulkMoney is what moved, ADDED to the row's columns (negative takes off).
type BulkMoney struct {
	HeldMicro, HeldUnits, HeldCredit int64
	SpentMicro, SpentUnits           int64
	RefundedMicro, RefundedUnits     int64
	HLRLookups, HLRChargedMicro      int64
	SentRows, DroppedRows            int64
}

// Zero says nothing moves.
func (m BulkMoney) Zero() bool { return m == BulkMoney{} }

// BulkEvent is one bulk_events row (append-only).
type BulkEvent struct {
	ID          int64
	CampaignID  int64
	Kind        string
	AmountMicro int64
	Units       int64
	Detail      string // JSON; "" = NULL
	ByUser      int64  // 0 = the gateway
	CreatedAt   time.Time
}

// BulkSwitch is one operators' kill switch: scope all (RefID 0), company or
// vendor.
type BulkSwitch struct {
	Scope  string
	RefID  int64
	On     bool
	Reason string
}

// BulkNetPause is one network paused for one campaign.
type BulkNetPause struct {
	CampaignID int64
	MCC, MNC   string
}

// BulkTest is one test send (bulk_tests).
type BulkTest struct {
	ID         int64
	CampaignID int64
	MSISDN     string
	State      string // queued | sending | sent | failed
	MessageID  string
	Error      string
	ByUser     int64
	TakenAt    time.Time // a sending test: when it was taken (done_at)
}

// BulkContact is one contact of the groups a campaign names.
type BulkContact struct {
	ID                  int64
	MSISDN              string
	FirstName, LastName string
	Email, Attributes   string // Attributes: JSON object or ""
	Blocked             bool
}

// BulkCampaigns is the campaign rows of the config store.
type BulkCampaigns interface {
	// Campaign reads one campaign (ErrNoRows when there is none).
	Campaign(ctx context.Context, id int64) (BulkCampaign, error)
	// InStates lists up to limit campaigns in any of states, oldest first,
	// after id after (a page: pass the last id seen).
	InStates(ctx context.Context, states []string, after int64, limit int) ([]BulkCampaign, error)
	// OfAccount lists an account's campaigns in any of states (at most
	// 1,000, oldest first).
	OfAccount(ctx context.Context, accountID int64, states []string) ([]BulkCampaign, error)
	// FinalHolding lists up to limit campaigns in a final state (completed,
	// terminated, cancelled, failed) that still hold money or units, after
	// id after.
	FinalHolding(ctx context.Context, after int64, limit int) ([]BulkCampaign, error)
	// Move changes a campaign's state when it is in one of m.From: false
	// when it is not (another took it, or it moved on).
	Move(ctx context.Context, id int64, m BulkMove) (bool, error)
	// SetPrep writes prepare's progress: rows done and seconds left.
	SetPrep(ctx context.Context, id, done, etaSec int64) error
	// SetTotals writes what prepare found.
	SetTotals(ctx context.Context, id int64, t BulkTotals) error
	// SetRun writes a run's checkpoint copy and why it waits.
	SetRun(ctx context.Context, id, seq int64, waiting string) error
	// SetWaiting writes why an approved or running campaign is not sending.
	SetWaiting(ctx context.Context, id int64, waiting string) error
	// SetOwner writes the deployment running prepare or the run now ("" =
	// none).
	SetOwner(ctx context.Context, id int64, owner string) error
	// AddMoney adds m to the row's money and count columns.
	AddMoney(ctx context.Context, id int64, m BulkMoney) error
	// Refund adds money and units to refunded_* only while the campaign
	// still holds at least that much (held - spent - refunded, money and
	// units) — one guarded UPDATE: false = it does not (another give-back
	// came first), nothing changed. Money goes back only on true.
	Refund(ctx context.Context, id, money, units int64) (bool, error)
	// LastEvent is the campaign's newest event of one of kinds (found=false:
	// none).
	LastEvent(ctx context.Context, id int64, kinds []string) (BulkEvent, bool, error)
	// SetHold adds a hold to an approved campaign's held columns, only while
	// nothing is outstanding (held - spent - refunded, money and units):
	// false = a hold is there already. bundleID 0 = keep the one named.
	SetHold(ctx context.Context, id, heldMicro, heldUnits, heldCredit, bundleID int64) (bool, error)
	// Event appends an event.
	Event(ctx context.Context, e BulkEvent) error
	// Events reads a campaign's events, oldest first (at most limit).
	Events(ctx context.Context, campaignID int64, limit int) ([]BulkEvent, error)
	// Switches is every kill switch (on and off).
	Switches(ctx context.Context) ([]BulkSwitch, error)
	// NetPauses is the networks paused for a campaign.
	NetPauses(ctx context.Context, campaignID int64) ([]BulkNetPause, error)
	// Running counts the account's campaigns in state running.
	Running(ctx context.Context, accountID int64) (int, error)
	// QueuedTests is up to limit test sends waiting (state queued), oldest
	// first.
	QueuedTests(ctx context.Context, limit int) ([]BulkTest, error)
	// ClaimTest takes a queued test send to send it: state sending, its
	// message id and done_at (when it was taken) written, only while it is
	// queued (false: another took it).
	ClaimTest(ctx context.Context, id int64, messageID string) (bool, error)
	// SendingTests is up to limit test sends left sending, taken before
	// before (a bulk-run stopped while sending them).
	SendingTests(ctx context.Context, before time.Time, limit int) ([]BulkTest, error)
	// FinishTest marks a test send sent or failed, only while it is queued
	// or sending.
	FinishTest(ctx context.Context, id int64, state, messageID, errText string) (bool, error)
	// GroupContacts is up to limit contacts of the company in any of the
	// groups (each once), by contact id after after.
	GroupContacts(ctx context.Context, companyID int64, groups []int64, after int64, limit int) ([]BulkContact, error)
	// BalanceRow writes a balance_history row of a campaign's money (a hold
	// taken: type adjust; given back: type refund), reference bulk:<id>.
	BalanceRow(ctx context.Context, r BulkBalanceRow) error
}

// BulkBalanceRow is one balance_history row of a campaign's money.
type BulkBalanceRow struct {
	AccountID, CompanyID int64
	Type                 string // adjust | refund
	Units, Prev, After   int64  // ledger units; Units negative = taken
	Reference, Reason    string
}

// BulkUpload is one uploaded row (bulk_upload): FileID 0 = a contact of the
// campaign's groups. Cells is the JSON array of the row's cells, or its
// ciphertext when the company's text is sealed.
type BulkUpload struct {
	CampaignID int64
	FileID     int64
	LineNo     int64
	Cells      string
}

// BulkRow is one prepared row (bulk_rows).
type BulkRow struct {
	CampaignID int64
	Seq        int64
	MSISDN     string
	TextHash   string
	Vars       string // JSON, or "" (sealed when the company seals text)
	Text       string // the final text (sealed when the company seals text)
	// Msg is the message as prepare left it, as JSON with its text left out
	// (campaign/0002): what bulk-run sends.
	Msg        string
	MCC, MNC   string
	VendorID   int64
	SellCardID int64
	BuyCardID  int64
	Quote      string
	Parts      int
	Encoding   string
	CostMicro  int64
	Units      int
	// State: ready | sending (its message id written, being queued; since
	// 19 Nov 2026, no migration: the column is VARCHAR(10)) | sent |
	// dropped | refunded. Reason: why it was dropped (lost = left sending
	// and never queued); on a sending row "units" = paid with held units.
	State     string
	MessageID string
	Reason    string
	SentAt    time.Time
}

// BulkKey is a prepared row's duplicate key: its number and its text's
// hash (the unique key of bulk_rows).
type BulkKey struct {
	MSISDN   string
	TextHash string
}

// BulkDrop is one row dropped while preparing (bulk_drops).
type BulkDrop struct {
	CampaignID int64
	FileID     int64
	LineNo     int64
	MSISDNRaw  string
	Reason     string
}

// BulkJob is a campaign's job (bulk_jobs): who prepares or sends it, until
// when, and how far it has come.
type BulkJob struct {
	CampaignID int64
	Kind       string // prep | run
	Owner      string
	ClaimUntil time.Time
	Checkpoint int64
}

// BulkBatch is one batch of prepare (CampaignStore.PutBatch).
type BulkBatch struct {
	CampaignID int64
	Rows       []BulkRow
	From       []BulkDrop // where each row came from (same length as Rows)
	Drops      []BulkDrop
	Kind       string // the job: prep
	Owner      string
	Checkpoint int64
	Until      time.Time
}

// BulkRowMark is a prepared row's new state.
type BulkRowMark struct {
	Seq       int64
	State     string
	MessageID string
	Reason    string
	SentAt    time.Time
}

// BulkNetCount is the ready rows of one network of a campaign.
type BulkNetCount struct {
	MCC, MNC string
	Rows     int64
	Cost     int64
}

// CampaignStore is the campaign database.
type CampaignStore interface {
	// Uploads reads up to limit uploaded rows of a campaign after the row
	// (fileID, lineNo), in (file_id, line_no) order.
	Uploads(ctx context.Context, campaignID, fileID, lineNo int64, limit int) ([]BulkUpload, error)
	// PutUploads writes uploaded rows (the contacts of the groups); a row
	// already there is left as it is.
	PutUploads(ctx context.Context, rows []BulkUpload) error
	// DeleteUploads deletes a campaign's uploaded rows of one file up to
	// line lineNo; answers how many.
	DeleteUploads(ctx context.Context, campaignID, fileID, lineNo int64) (int64, error)
	// UploadFiles is the files with uploaded rows of a campaign and the last
	// line of each (file 0 = the groups).
	UploadFiles(ctx context.Context, campaignID int64) (map[int64]int64, error)

	// Seen says a row of the campaign has this number and text hash already
	// (the duplicate rule).
	Seen(ctx context.Context, campaignID int64, msisdn, textHash string) (bool, error)
	// SeenMany is Seen for many rows in one go (a prepare's batch, 20 Nov
	// 2026): the keys of the campaign's rows among keys.
	SeenMany(ctx context.Context, campaignID int64, keys []BulkKey) (map[BulkKey]bool, error)
	// PutRows writes prepared rows in one transaction; a row whose number
	// and text hash the campaign has already (the UNIQUE key) is not written
	// and its seq comes back in dups.
	PutRows(ctx context.Context, rows []BulkRow) (dups []int64, err error)
	// PutDrops writes dropped rows; one already there is left as it is.
	PutDrops(ctx context.Context, drops []BulkDrop) error
	// LastSeq is the highest seq of a campaign's rows (0 = none).
	LastSeq(ctx context.Context, campaignID int64) (int64, error)
	// Rows reads up to limit rows of the campaign in state after seq after,
	// in seq order ("" state = any).
	Rows(ctx context.Context, campaignID int64, state string, after int64, limit int) ([]BulkRow, error)
	// MarkRows changes rows' states, each only while it is in state from:
	// answers the seqs changed.
	MarkRows(ctx context.Context, campaignID int64, from string, marks []BulkRowMark) ([]int64, error)
	// SentSince counts the campaign's rows sent (or being sent: state
	// sending) at or after since.
	SentSince(ctx context.Context, campaignID int64, since time.Time) (int64, error)
	// Counts is the campaign's rows by state.
	Counts(ctx context.Context, campaignID int64) (map[string]int64, error)
	// ReadyVendors is the vendors of the campaign's ready rows.
	ReadyVendors(ctx context.Context, campaignID int64) ([]int64, error)
	// ReadyByNetwork is the campaign's ready rows by network.
	ReadyByNetwork(ctx context.Context, campaignID int64) ([]BulkNetCount, error)
	// DeleteRows deletes a campaign's prepared rows up to seq; answers how
	// many.
	DeleteRows(ctx context.Context, campaignID, seq int64) (int64, error)
	// DeleteRowsIn deletes a campaign's prepared rows in state up to seq
	// (a prepare done again from the rows, 19 Nov 2026); answers how many.
	DeleteRowsIn(ctx context.Context, campaignID int64, state string, seq int64) (int64, error)
	// DeleteDrops deletes a campaign's dropped rows of one file up to line
	// lineNo; answers how many.
	DeleteDrops(ctx context.Context, campaignID, fileID, lineNo int64) (int64, error)
	// DropFiles is the files with dropped rows of a campaign and the last
	// line of each.
	DropFiles(ctx context.Context, campaignID int64) (map[int64]int64, error)

	// Claim takes a campaign's job for owner until until when nobody holds
	// it (no row, or its claim time has passed, or owner holds it already):
	// false when another owner does. The job's checkpoint comes back.
	Claim(ctx context.Context, campaignID int64, kind, owner string, now, until time.Time) (BulkJob, bool, error)
	// Renew moves the claim time on and writes the checkpoint, while owner
	// holds the job: false when it does not any more.
	Renew(ctx context.Context, campaignID int64, kind, owner string, until time.Time, checkpoint int64) (bool, error)
	// Job reads a campaign's job (ErrNoRows when there is none).
	Job(ctx context.Context, campaignID int64, kind string) (BulkJob, error)
	// Release ends owner's claim (the claim time set to the past), keeping
	// the checkpoint.
	Release(ctx context.Context, campaignID int64, kind, owner string) error
	// DeleteJobs deletes a campaign's jobs.
	DeleteJobs(ctx context.Context, campaignID int64) error

	// PutBatch writes one batch of prepare in ONE transaction: the rows
	// (a row whose number and text the campaign has already is written as
	// a drop instead: From[i], reason duplicate), the drops, and the prep
	// job's checkpoint and claim time — only while owner holds the job
	// (ok=false: nothing written). dups is the seqs written as drops.
	PutBatch(ctx context.Context, b BulkBatch) (dups []int64, ok bool, err error)
	// JobCampaigns lists up to limit campaigns with a job row, after id
	// after (the campaigns whose rows may still be there).
	JobCampaigns(ctx context.Context, after int64, limit int) ([]int64, error)
	// UploadCount counts a campaign's uploaded rows.
	UploadCount(ctx context.Context, campaignID int64) (int64, error)
	// DropCounts is a campaign's dropped rows by reason.
	DropCounts(ctx context.Context, campaignID int64) (map[string]int64, error)
	// MoneyAfterUnits is what the campaign's ready rows cost, in seq order,
	// once units bundle units have covered as many of them as they can (a
	// running sum of parts: the rows past it pay money). One query.
	MoneyAfterUnits(ctx context.Context, campaignID, units int64) (int64, error)
	// UnpricedAfterUnits counts the ready rows past what units bundle units
	// cover (seq order, as MoneyAfterUnits) that have no selling price
	// (sell_card_id 0 and cost 0): no money can be taken for them, so a
	// bundle short of units is short whatever the balance (Saleem 20 Nov
	// 2026). One query.
	UnpricedAfterUnits(ctx context.Context, campaignID, units int64) (int64, error)
	// RowTotals is the campaign's rows in state: how many, their parts and
	// their cost.
	RowTotals(ctx context.Context, campaignID int64, state string) (rows, parts, cost int64, err error)
}

// OpenBulkCampaigns opens the campaign rows on the config store's DAL.
func OpenBulkCampaigns(cfg config.Config) (BulkCampaigns, error) {
	on := SQL(cfg)
	d, ok := Lookup(on)
	if !ok {
		return nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", on, Registered())
	}
	if d.BulkCampaigns == nil {
		return nil, fmt.Errorf("dal: bulk campaigns on %s: %w", on, ErrNotServed)
	}
	b, err := d.BulkCampaigns(cfg)
	if err != nil {
		return nil, fmt.Errorf("dal: bulk campaigns on %s: %w", on, err)
	}
	return b, nil
}

// OpenCampaignStore opens the campaign database (YAKU_CAMPAIGN_DSN) on its
// DAL: ErrCampaignsOff when it is not set.
func OpenCampaignStore(cfg config.Config) (CampaignStore, error) {
	on, dsn := cfg.CampaignStore()
	if dsn == "" {
		return nil, ErrCampaignsOff
	}
	d, ok := Lookup(on)
	if !ok {
		return nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", on, Registered())
	}
	if d.CampaignStore == nil {
		return nil, fmt.Errorf("dal: campaign store on %s: %w", on, ErrNotServed)
	}
	s, err := d.CampaignStore(cfg)
	if err != nil {
		return nil, fmt.Errorf("dal: campaign store on %s: %w", on, err)
	}
	return s, nil
}
