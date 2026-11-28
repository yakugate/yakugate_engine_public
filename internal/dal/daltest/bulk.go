package daltest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// RunBulkCampaigns is the contract of the bulk campaigns' rows in the config
// store (dal/bulk.go): b is the store, campaignID a campaign row the caller
// made in state draft for company co and account acct (and removes after).
func RunBulkCampaigns(t *testing.T, b dal.BulkCampaigns, campaignID, co, acct int64) {
	ctx := context.Background()
	t.Run("a campaign reads back", func(t *testing.T) {
		c, err := b.Campaign(ctx, campaignID)
		if err != nil || c.ID != campaignID || c.CompanyID != co || c.AccountID != acct || c.State != "draft" {
			t.Fatalf("campaign %+v (%v)", c, err)
		}
		if _, err := b.Campaign(ctx, -1); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("no such campaign: %v", err)
		}
	})
	t.Run("a move is made only from the states named", func(t *testing.T) {
		ok, err := b.Move(ctx, campaignID, dal.BulkMove{From: []string{"approved"}, To: "running"})
		if err != nil || ok {
			t.Fatalf("moved from a state it is not in: %v %v", ok, err)
		}
		msg, wait := "boom", "quiet"
		ok, err = b.Move(ctx, campaignID, dal.BulkMove{From: []string{"prepared", "draft"}, To: "preparing",
			Started: true, Error: &msg, Wait: &wait})
		if err != nil || !ok {
			t.Fatalf("move: %v %v", ok, err)
		}
		c, _ := b.Campaign(ctx, campaignID)
		if c.State != "preparing" || c.Error != "boom" || c.WaitingReason != "quiet" || c.StartedAt.IsZero() {
			t.Fatalf("after the move %+v", c)
		}
		first := c.StartedAt
		ok, _ = b.Move(ctx, campaignID, dal.BulkMove{From: []string{"preparing"}, To: "prepared", Started: true, Finished: true,
			At: first.Add(time.Hour)})
		c, _ = b.Campaign(ctx, campaignID)
		if !ok || !c.StartedAt.Equal(first) || c.FinishedAt.IsZero() {
			t.Fatalf("started_at kept, finished_at set: %+v", c)
		}
		// Back to prepared with its approval cleared (a bundle that expired).
		ok, err = b.Move(ctx, campaignID, dal.BulkMove{From: []string{"prepared"}, To: "prepared", ClearApproval: true})
		c, _ = b.Campaign(ctx, campaignID)
		if err != nil || !ok || c.ApprovalStatus != "" || !c.ApprovedAt.IsZero() || !c.ApprovalExpiresAt.IsZero() {
			t.Fatalf("approval cleared: %v %v %+v", ok, err, c)
		}
		ok, err = b.Move(ctx, campaignID, dal.BulkMove{From: []string{"prepared"}, To: "prepared", ClearStarted: true})
		c, _ = b.Campaign(ctx, campaignID)
		if err != nil || !ok || !c.StartedAt.IsZero() {
			t.Fatalf("started_at cleared: %v %v %+v", ok, err, c)
		}
	})
	t.Run("in states pages by id", func(t *testing.T) {
		cs, err := b.InStates(ctx, []string{"prepared", "nonsense"}, campaignID-1, 10)
		if err != nil || len(cs) == 0 || cs[0].ID != campaignID {
			t.Fatalf("in states %v (%v)", cs, err)
		}
		cs, _ = b.InStates(ctx, []string{"prepared"}, campaignID, 10)
		for _, c := range cs {
			if c.ID <= campaignID {
				t.Fatalf("page after %d gave %d", campaignID, c.ID)
			}
		}
	})
	t.Run("progress, totals, run, waiting and owner", func(t *testing.T) {
		if err := b.SetPrep(ctx, campaignID, 50, 12); err != nil {
			t.Fatal(err)
		}
		if err := b.SetTotals(ctx, campaignID, dal.BulkTotals{TotalRows: 10, KeptRows: 7, DupRows: 2, BadRows: 1,
			EstParts: 9, EstCostMicro: 12345, EstUnits: 9}); err != nil {
			t.Fatal(err)
		}
		if err := b.SetRun(ctx, campaignID, 77, "schedule"); err != nil {
			t.Fatal(err)
		}
		if err := b.SetOwner(ctx, campaignID, "gw-a"); err != nil {
			t.Fatal(err)
		}
		c, _ := b.Campaign(ctx, campaignID)
		if c.PrepDone != 50 || c.PrepETASec != 12 || c.KeptRows != 7 || c.EstCostMicro != 12345 || c.RunSeq != 77 ||
			c.WaitingReason != "schedule" || c.OwnerDeployment != "gw-a" {
			t.Fatalf("written %+v", c)
		}
		if err := b.SetWaiting(ctx, campaignID, ""); err != nil {
			t.Fatal(err)
		}
		if c, _ = b.Campaign(ctx, campaignID); c.WaitingReason != "" {
			t.Fatalf("waiting %q", c.WaitingReason)
		}
	})
	t.Run("money adds up, a hold is taken while nothing is outstanding", func(t *testing.T) {
		ok, err := b.SetHold(ctx, campaignID, 1000, 5, 0, 0)
		if err != nil || !ok {
			t.Fatalf("hold: %v %v", ok, err)
		}
		if ok, _ := b.SetHold(ctx, campaignID, 9999, 0, 0, 0); ok {
			t.Fatal("a second hold was written")
		}
		if err := b.AddMoney(ctx, campaignID, dal.BulkMoney{SpentMicro: 300, SpentUnits: 2, RefundedMicro: 600,
			RefundedUnits: 3, HLRLookups: 4, HLRChargedMicro: 40, SentRows: 2, DroppedRows: 1}); err != nil {
			t.Fatal(err)
		}
		if ok, _ := b.SetHold(ctx, campaignID, 10, 0, 0, 0); ok {
			t.Fatal("100 still outstanding: no new hold")
		}
		if err := b.AddMoney(ctx, campaignID, dal.BulkMoney{RefundedMicro: 100}); err != nil {
			t.Fatal(err)
		}
		c, _ := b.Campaign(ctx, campaignID)
		if c.HeldMicro != 1000 || c.HeldUnits != 5 || c.SpentMicro != 300 || c.SpentUnits != 2 || c.RefundedMicro != 700 ||
			c.RefundedUnits != 3 || c.HLRLookups != 4 || c.HLRChargedMicro != 40 || c.SentRows != 2 || c.DroppedRows != 1 {
			t.Fatalf("money %+v", c)
		}
		if ok, _ := b.SetHold(ctx, campaignID, 10, 0, 20, 99); !ok {
			t.Fatal("all given back: a new hold may be taken")
		}
		c, _ = b.Campaign(ctx, campaignID)
		if c.HeldMicro != 1010 || c.HeldCreditMicro != 20 || c.BundleID != 99 {
			t.Fatalf("held after a second hold %+v", c)
		}
		// 30 outstanding: two give-backs of it at once, one is counted.
		if ok, err := b.Refund(ctx, campaignID, 31, 0); err != nil || ok {
			t.Fatalf("a refund over what is held: %v %v", ok, err)
		}
		res := make(chan bool, 2)
		for i := 0; i < 2; i++ {
			go func() {
				ok, err := b.Refund(ctx, campaignID, 30, 0)
				res <- err == nil && ok
			}()
		}
		if x, y := <-res, <-res; x == y {
			t.Fatalf("two refunds of all at once: %v %v (one must win)", x, y)
		}
		c, _ = b.Campaign(ctx, campaignID)
		if c.RefundedMicro != 730 {
			t.Fatalf("refunded %d, want 730", c.RefundedMicro)
		}
	})
	t.Run("events append in order", func(t *testing.T) {
		for i, k := range []string{"created", "held", "refunded"} {
			if err := b.Event(ctx, dal.BulkEvent{CampaignID: campaignID, Kind: k, AmountMicro: int64(i * 10), Units: int64(i),
				Detail: `{"n":1}`, ByUser: int64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		es, err := b.Events(ctx, campaignID, 100)
		if err != nil || len(es) != 3 || es[0].Kind != "created" || es[2].Kind != "refunded" || es[2].AmountMicro != 20 ||
			es[1].ByUser != 1 || es[0].ByUser != 0 || es[0].Detail == "" || es[0].CreatedAt.IsZero() {
			t.Fatalf("events %+v (%v)", es, err)
		}
		if e, found, err := b.LastEvent(ctx, campaignID, []string{"held", "refunded"}); err != nil || !found || e.Kind != "refunded" ||
			e.CreatedAt.IsZero() || e.Detail == "" {
			t.Fatalf("last of held/refunded %+v %v %v", e, found, err)
		}
		if e, found, _ := b.LastEvent(ctx, campaignID, []string{"held"}); !found || e.Kind != "held" || e.AmountMicro != 10 {
			t.Fatalf("last held %+v", e)
		}
		if _, found, err := b.LastEvent(ctx, campaignID, []string{"nothing"}); err != nil || found {
			t.Fatalf("no such kind %v %v", found, err)
		}
	})
	t.Run("switches, pauses, running, tests and a balance row read", func(t *testing.T) {
		if _, err := b.Switches(ctx); err != nil {
			t.Fatal(err)
		}
		if ps, err := b.NetPauses(ctx, campaignID); err != nil || len(ps) != 0 {
			t.Fatalf("pauses %v %v", ps, err)
		}
		if cs, err := b.OfAccount(ctx, acct, []string{"prepared", "draft"}); err != nil || len(cs) != 1 || cs[0].ID != campaignID {
			t.Fatalf("of account %v %v", cs, err)
		}
		if cs, err := b.FinalHolding(ctx, campaignID-1, 10); err != nil || len(cs) != 0 {
			t.Fatalf("final holding %v %v", cs, err)
		}
		if n, err := b.Running(ctx, acct); err != nil || n != 0 {
			t.Fatalf("running %d %v", n, err)
		}
		if _, err := b.QueuedTests(ctx, 10); err != nil {
			t.Fatal(err)
		}
		if ok, err := b.FinishTest(ctx, -1, "sent", "", ""); err != nil || ok {
			t.Fatalf("no such test %v %v", ok, err)
		}
		if ok, err := b.ClaimTest(ctx, -1, "01JTESTMSG0000000000000099"); err != nil || ok {
			t.Fatalf("claim of no such test %v %v", ok, err)
		}
		if _, err := b.SendingTests(ctx, time.Now(), 10); err != nil {
			t.Fatal(err)
		}
		if cs, err := b.GroupContacts(ctx, co, []int64{-1, -2}, 0, 10); err != nil || len(cs) != 0 {
			t.Fatalf("contacts %v %v", cs, err)
		}
	})
}

// RunCampaignStore is the contract of the campaign database (dal/bulk.go):
// a and b are two gateways' stores on one database; campaignID a campaign
// id no other test uses (its rows are deleted at the end).
func RunCampaignStore(t *testing.T, a, b dal.CampaignStore, campaignID int64) {
	ctx := context.Background()
	defer func() {
		a.DeleteRows(ctx, campaignID, 1<<62)
		a.DeleteJobs(ctx, campaignID)
		for f, l := range must(a.UploadFiles(ctx, campaignID)) {
			a.DeleteUploads(ctx, campaignID, f, l)
		}
		for f, l := range must(a.DropFiles(ctx, campaignID)) {
			a.DeleteDrops(ctx, campaignID, f, l)
		}
	}()
	t.Run("uploads read in file and line order, written once", func(t *testing.T) {
		rows := []dal.BulkUpload{
			{CampaignID: campaignID, FileID: 2, LineNo: 1, Cells: `["923000000003","c"]`},
			{CampaignID: campaignID, FileID: 0, LineNo: 2, Cells: `["923000000002","b"]`},
			{CampaignID: campaignID, FileID: 0, LineNo: 1, Cells: `["923000000001","a"]`},
		}
		if err := a.PutUploads(ctx, rows); err != nil {
			t.Fatal(err)
		}
		if err := b.PutUploads(ctx, rows[:1]); err != nil {
			t.Fatalf("written again: %v", err)
		}
		if n, err := b.UploadCount(ctx, campaignID); err != nil || n != 3 {
			t.Fatalf("upload count %d %v", n, err)
		}
		got, err := b.Uploads(ctx, campaignID, 0, 0, 10)
		if err != nil || len(got) != 3 || got[0].LineNo != 1 || got[0].FileID != 0 || got[2].FileID != 2 || !bulkSameJSON(got[1].Cells, `["923000000002","b"]`) {
			t.Fatalf("uploads %+v (%v)", got, err)
		}
		got, _ = b.Uploads(ctx, campaignID, 0, 2, 10)
		if len(got) != 1 || got[0].FileID != 2 {
			t.Fatalf("after (0,2): %+v", got)
		}
		files, err := a.UploadFiles(ctx, campaignID)
		if err != nil || files[0] != 2 || files[2] != 1 {
			t.Fatalf("files %v %v", files, err)
		}
		if n, err := a.DeleteUploads(ctx, campaignID, 0, 1); err != nil || n != 1 {
			t.Fatalf("delete up to line 1: %d %v", n, err)
		}
		if got, _ = b.Uploads(ctx, campaignID, 0, 0, 10); len(got) != 2 {
			t.Fatalf("left %+v", got)
		}
	})
	t.Run("the same number and text is a duplicate, another text is not", func(t *testing.T) {
		r := func(seq int64, n, h string) dal.BulkRow {
			return dal.BulkRow{CampaignID: campaignID, Seq: seq, MSISDN: n, TextHash: h, Text: "t", Vars: `{"a":"1"}`, Msg: `{"Vendor":"v"}`,
				MCC: "410", MNC: "01", VendorID: 7, Quote: `{"v":1}`, Parts: 1, Encoding: "gsm7", CostMicro: 100, Units: 1}
		}
		h1, h2 := pad64("a"), pad64("b")
		dups, err := a.PutRows(ctx, []dal.BulkRow{r(1, "923000000001", h1), r(2, "923000000001", h2), r(3, "923000000001", h1)})
		if err != nil || len(dups) != 1 || dups[0] != 3 {
			t.Fatalf("dups %v (%v)", dups, err)
		}
		if seen, err := b.Seen(ctx, campaignID, "923000000001", h2); err != nil || !seen {
			t.Fatalf("seen %v %v", seen, err)
		}
		if seen, _ := b.Seen(ctx, campaignID, "923000000009", h2); seen {
			t.Fatal("not seen")
		}
		if n, err := b.LastSeq(ctx, campaignID); err != nil || n != 2 {
			t.Fatalf("last seq %d %v", n, err)
		}
		if _, err := a.PutRows(ctx, []dal.BulkRow{r(4, "923000000002", h1), r(5, "923000000003", h1)}); err != nil {
			t.Fatal(err)
		}
		rows, err := b.Rows(ctx, campaignID, "ready", 1, 2)
		if err != nil || len(rows) != 2 || rows[0].Seq != 2 || rows[1].Seq != 4 || rows[0].Vars == "" || rows[0].Quote == "" || !bulkSameJSON(rows[0].Msg, `{"Vendor":"v"}`) ||
			rows[0].CostMicro != 100 || rows[0].MCC != "410" {
			t.Fatalf("rows %+v (%v)", rows, err)
		}
	})
	t.Run("rows are marked only from the state named", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		done, err := a.MarkRows(ctx, campaignID, "ready", []dal.BulkRowMark{
			{Seq: 1, State: "sent", MessageID: "01JTESTMSG0000000000000001", SentAt: now},
			{Seq: 2, State: "refunded", Reason: "validity"},
		})
		if err != nil || len(done) != 2 {
			t.Fatalf("marked %v %v", done, err)
		}
		done, _ = b.MarkRows(ctx, campaignID, "ready", []dal.BulkRowMark{{Seq: 1, State: "sent", MessageID: "01JTESTMSG0000000000000002"}})
		if len(done) != 0 {
			t.Fatal("a sent row was marked again")
		}
		rows, _ := b.Rows(ctx, campaignID, "", 0, 10)
		if len(rows) != 4 || rows[0].State != "sent" || rows[0].MessageID != "01JTESTMSG0000000000000001" || !rows[0].SentAt.Equal(now) ||
			rows[1].Reason != "validity" {
			t.Fatalf("rows %+v", rows)
		}
		if n, err := b.SentSince(ctx, campaignID, now.Add(-time.Minute)); err != nil || n != 1 {
			t.Fatalf("sent since %d %v", n, err)
		}
		if n, _ := b.SentSince(ctx, campaignID, now.Add(time.Minute)); n != 0 {
			t.Fatalf("sent since later %d", n)
		}
		counts, err := b.Counts(ctx, campaignID)
		if err != nil || counts["sent"] != 1 || counts["refunded"] != 1 || counts["ready"] != 2 {
			t.Fatalf("counts %v %v", counts, err)
		}
		vs, err := b.ReadyVendors(ctx, campaignID)
		if err != nil || len(vs) != 1 || vs[0] != 7 {
			t.Fatalf("vendors %v %v", vs, err)
		}
		if n, parts, cost, err := b.RowTotals(ctx, campaignID, "ready"); err != nil || n != 2 || parts != 2 || cost != 200 {
			t.Fatalf("totals %d %d %d %v", n, parts, cost, err)
		}
		for units, want := range map[int64]int64{0: 200, 1: 100, 2: 0, 9: 0} {
			if got, err := b.MoneyAfterUnits(ctx, campaignID, units); err != nil || got != want {
				t.Fatalf("money after %d units: %d %v, want %d", units, got, err, want)
			}
		}
		// These rows carry no sell card but a cost: priced, so none is unpriced.
		if got, err := b.UnpricedAfterUnits(ctx, campaignID, 0); err != nil || got != 0 {
			t.Fatalf("unpriced (rows with a cost) %d %v", got, err)
		}
		nets, err := b.ReadyByNetwork(ctx, campaignID)
		if err != nil || len(nets) != 1 || nets[0].Rows != 2 || nets[0].Cost != 200 {
			t.Fatalf("nets %+v %v", nets, err)
		}
	})
	t.Run("unpriced rows past the bundle units", func(t *testing.T) {
		// A campaign of its own (rows of no price: no sell card, cost 0),
		// deleted at the end (Saleem 20 Nov 2026: a bundle short of units with
		// rows of no price is short, whatever the balance).
		other := campaignID + 777
		defer a.DeleteRows(ctx, other, 1<<62)
		row := func(seq int64, n string, card, cost int64, parts int) dal.BulkRow {
			return dal.BulkRow{CampaignID: other, Seq: seq, MSISDN: n, TextHash: pad64("u"), Text: "t", Msg: `{"Vendor":"v"}`,
				MCC: "410", MNC: "01", VendorID: 7, Quote: `{"v":1}`, Parts: parts, Encoding: "gsm7", SellCardID: card, CostMicro: cost, Units: parts}
		}
		if _, err := a.PutRows(ctx, []dal.BulkRow{row(1, "923000000101", 5, 100, 1), row(2, "923000000102", 0, 0, 2),
			row(3, "923000000103", 0, 0, 1)}); err != nil {
			t.Fatal(err)
		}
		// Parts run 1, 3, 4: units past a row's last part leave it uncovered.
		for units, want := range map[int64]int64{0: 2, 1: 2, 2: 2, 3: 1, 4: 0, 9: 0} {
			if got, err := b.UnpricedAfterUnits(ctx, other, units); err != nil || got != want {
				t.Fatalf("unpriced after %d units: %d %v, want %d", units, got, err, want)
			}
		}
	})
	t.Run("drops written once, deleted by key", func(t *testing.T) {
		ds := []dal.BulkDrop{{CampaignID: campaignID, FileID: 1, LineNo: 4, MSISDNRaw: "x", Reason: "bad_number"},
			{CampaignID: campaignID, FileID: 1, LineNo: 9, MSISDNRaw: "92300", Reason: "duplicate"}}
		if err := a.PutDrops(ctx, ds); err != nil {
			t.Fatal(err)
		}
		if err := b.PutDrops(ctx, ds); err != nil {
			t.Fatalf("again: %v", err)
		}
		if c, err := b.DropCounts(ctx, campaignID); err != nil || c["bad_number"] != 1 || c["duplicate"] != 1 {
			t.Fatalf("drop counts %v %v", c, err)
		}
		files, _ := b.DropFiles(ctx, campaignID)
		if files[1] != 9 {
			t.Fatalf("drop files %v", files)
		}
		if n, err := b.DeleteDrops(ctx, campaignID, 1, 9); err != nil || n != 2 {
			t.Fatalf("deleted %d %v", n, err)
		}
	})
	t.Run("one owner holds a job until its claim time passes", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		j, ok, err := a.Claim(ctx, campaignID, "run", "gw-a", now, now.Add(time.Minute))
		if err != nil || !ok || j.Owner != "gw-a" || j.Checkpoint != 0 {
			t.Fatalf("claim a: %+v %v %v", j, ok, err)
		}
		if _, ok, err := b.Claim(ctx, campaignID, "run", "gw-b", now, now.Add(time.Minute)); err != nil || ok {
			t.Fatalf("b took a held job: %v %v", ok, err)
		}
		if ok, err := a.Renew(ctx, campaignID, "run", "gw-a", now.Add(2*time.Minute), 42); err != nil || !ok {
			t.Fatalf("renew %v %v", ok, err)
		}
		if ok, _ := b.Renew(ctx, campaignID, "run", "gw-b", now.Add(2*time.Minute), 1); ok {
			t.Fatal("b renewed a's job")
		}
		if _, ok, _ := a.Claim(ctx, campaignID, "run", "gw-a", now, now.Add(3*time.Minute)); !ok {
			t.Fatal("the owner claims again")
		}
		// a dies: its claim time passes; b takes it on with the checkpoint.
		later := now.Add(10 * time.Minute)
		j, ok, err = b.Claim(ctx, campaignID, "run", "gw-b", later, later.Add(time.Minute))
		if err != nil || !ok || j.Owner != "gw-b" || j.Checkpoint != 42 {
			t.Fatalf("takeover %+v %v %v", j, ok, err)
		}
		if ids, err := b.JobCampaigns(ctx, campaignID-1, 10); err != nil || len(ids) == 0 || ids[0] != campaignID {
			t.Fatalf("job campaigns %v %v", ids, err)
		}
		if err := b.Release(ctx, campaignID, "run", "gw-b"); err != nil {
			t.Fatal(err)
		}
		if _, ok, _ := a.Claim(ctx, campaignID, "run", "gw-a", now, now.Add(time.Minute)); !ok {
			t.Fatal("a released job is free")
		}
		if _, ok, _ := a.Claim(ctx, campaignID, "prep", "gw-b", now, now.Add(time.Minute)); !ok {
			t.Fatal("the other kind is its own job")
		}
		if err := a.DeleteJobs(ctx, campaignID); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Job(ctx, campaignID, "run"); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("deleted job: %v", err)
		}
	})
	t.Run("a batch is written with its checkpoint, only by the job's owner", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		if _, ok, err := a.Claim(ctx, campaignID, "prep", "gw-a", now, now.Add(time.Minute)); err != nil || !ok {
			t.Fatalf("claim %v %v", ok, err)
		}
		row := func(seq int64, n string) dal.BulkRow {
			return dal.BulkRow{CampaignID: campaignID, Seq: seq, MSISDN: n, TextHash: pad64("c"), Text: "t", Parts: 1, CostMicro: 300}
		}
		from := func(line int64, n string) dal.BulkDrop {
			return dal.BulkDrop{CampaignID: campaignID, FileID: 5, LineNo: line, MSISDNRaw: n}
		}
		batch := dal.BulkBatch{CampaignID: campaignID, Kind: "prep", Owner: "gw-b", Checkpoint: 9, Until: now.Add(time.Minute),
			Rows: []dal.BulkRow{row(10, "923000000010")}, From: []dal.BulkDrop{from(1, "923000000010")}}
		if _, ok, err := b.PutBatch(ctx, batch); err != nil || ok {
			t.Fatalf("not the owner: %v %v", ok, err)
		}
		if seen, _ := b.Seen(ctx, campaignID, "923000000010", pad64("c")); seen {
			t.Fatal("a refused batch wrote its rows")
		}
		batch.Owner = "gw-a"
		batch.Rows = append(batch.Rows, row(11, "923000000010"), row(12, "923000000012"))
		batch.From = append(batch.From, from(2, "+92 300 0000010"), from(3, "923000000012"))
		batch.Drops = []dal.BulkDrop{{CampaignID: campaignID, FileID: 5, LineNo: 4, MSISDNRaw: "abc", Reason: "bad_number"}}
		dups, ok, err := a.PutBatch(ctx, batch)
		if err != nil || !ok || len(dups) != 1 || dups[0] != 11 {
			t.Fatalf("batch: dups %v ok %v err %v", dups, ok, err)
		}
		if c, _ := b.DropCounts(ctx, campaignID); c["duplicate"] != 1 || c["bad_number"] != 1 {
			t.Fatalf("drops %v", c)
		}
		if j, _ := b.Job(ctx, campaignID, "prep"); j.Checkpoint != 9 || !j.ClaimUntil.Equal(now.Add(time.Minute)) {
			t.Fatalf("job %+v", j)
		}
		// Many keys in one read (20 Nov 2026): the rows' keys only.
		keys := []dal.BulkKey{{MSISDN: "923000000010", TextHash: pad64("c")}, {MSISDN: "923000000012", TextHash: pad64("c")},
			{MSISDN: "923000000010", TextHash: pad64("d")}, {MSISDN: "923000009999", TextHash: pad64("c")}}
		seen, err := b.SeenMany(ctx, campaignID, keys)
		if err != nil || len(seen) != 2 || !seen[keys[0]] || !seen[keys[1]] {
			t.Fatalf("seen many %v %v", seen, err)
		}
		if seen, err := b.SeenMany(ctx, campaignID, nil); err != nil || len(seen) != 0 {
			t.Fatalf("seen none %v %v", seen, err)
		}
		a.DeleteDrops(ctx, campaignID, 5, 100)
		a.DeleteJobs(ctx, campaignID)
	})
	t.Run("a row sending counts in its hour and is settled once; rows of one state deleted", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		done, err := a.MarkRows(ctx, campaignID, "ready", []dal.BulkRowMark{{Seq: 10, State: "sending",
			MessageID: "01JTESTMSG0000000000000010", Reason: "units", SentAt: now}})
		if err != nil || len(done) != 1 {
			t.Fatalf("sending %v %v", done, err)
		}
		if n, err := b.SentSince(ctx, campaignID, now.Add(-time.Minute)); err != nil || n != 2 {
			t.Fatalf("sent and sending since %d %v", n, err)
		}
		rows, _ := b.Rows(ctx, campaignID, "sending", 0, 10)
		if len(rows) != 1 || rows[0].MessageID != "01JTESTMSG0000000000000010" || rows[0].Reason != "units" {
			t.Fatalf("sending rows %+v", rows)
		}
		if done, _ := b.MarkRows(ctx, campaignID, "sending", []dal.BulkRowMark{{Seq: 10, State: "sent"}}); len(done) != 1 {
			t.Fatal("sending -> sent")
		}
		if done, _ := a.MarkRows(ctx, campaignID, "sending", []dal.BulkRowMark{{Seq: 10, State: "dropped", Reason: "lost"}}); len(done) != 0 {
			t.Fatal("a row settled twice")
		}
		rows, _ = b.Rows(ctx, campaignID, "sent", 9, 10)
		if len(rows) != 1 || rows[0].MessageID != "01JTESTMSG0000000000000010" || !rows[0].SentAt.Equal(now) {
			t.Fatalf("settled row keeps its id and time: %+v", rows)
		}
		if n, err := a.DeleteRowsIn(ctx, campaignID, "ready", 1<<62); err != nil || n != 3 {
			t.Fatalf("ready rows deleted: %d %v", n, err)
		}
		// The charge mark's row (kind hlr, owned by nobody).
		if _, _, err := a.Claim(ctx, campaignID, "hlr", "", now, now); err != nil {
			t.Fatal(err)
		}
		if ok, err := b.Renew(ctx, campaignID, "hlr", "", now, 42); err != nil || !ok {
			t.Fatalf("mark %v %v", ok, err)
		}
		if j, err := a.Job(ctx, campaignID, "hlr"); err != nil || j.Checkpoint != 42 {
			t.Fatalf("mark read %+v %v", j, err)
		}
		a.DeleteJobs(ctx, campaignID)
	})
	t.Run("rows are deleted by seq", func(t *testing.T) {
		if n, err := a.DeleteRows(ctx, campaignID, 2); err != nil || n != 2 {
			t.Fatalf("up to 2: %d %v", n, err)
		}
		if n, _ := a.DeleteRows(ctx, campaignID, 1<<62); n != 1 {
			t.Fatalf("the rest: %d", n)
		}
	})
}

func pad64(s string) string {
	for len(s) < 64 {
		s += "0"
	}
	return s
}

// bulkSameJSON says two JSON texts hold the same value (a database may space
// them its own way).
func bulkSameJSON(a, b string) bool {
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	xa, _ := json.Marshal(x)
	ya, _ := json.Marshal(y)
	return string(xa) == string(ya)
}

func must(m map[int64]int64, _ error) map[int64]int64 { return m }

// RunCampaignFollowups is the contract of the store calls added for the
// campaign review of 19 Nov 2026: a bundle's units held (config/0199) left
// out of its seed, and the credit count's epoch (the last reset). bundleID
// names an active bundle of 100 units, none used, that expires after now;
// company a company with no credit_history rows (the caller removes both).
func RunCampaignFollowups(t *testing.T, bs dal.BundleStore, cs dal.CreditStore, bundleID, company int64) {
	ctx := context.Background()
	t.Run("units held are left out of a seed, never below 0", func(t *testing.T) {
		left := func() int64 {
			t.Helper()
			n, ok, err := bs.LeftToSeed(ctx, bundleID, time.Now())
			if err != nil || !ok {
				t.Fatalf("seed: %v %v", ok, err)
			}
			return n
		}
		if n := left(); n != 100 {
			t.Fatalf("left %d", n)
		}
		if err := bs.AddHeld(ctx, bundleID, 30); err != nil {
			t.Fatal(err)
		}
		if n := left(); n != 70 {
			t.Fatalf("left with 30 held %d", n)
		}
		if err := bs.AddHeld(ctx, bundleID, -50); err != nil {
			t.Fatal(err)
		}
		if n := left(); n != 100 {
			t.Fatalf("left after more given back than held %d", n)
		}
	})
	t.Run("the credit epoch is the last reset", func(t *testing.T) {
		if e, err := cs.LastReset(ctx, company); err != nil || e != 0 {
			t.Fatalf("never reset: %d %v", e, err)
		}
		row := func(kind string) {
			if err := cs.InsertCreditHistory(ctx, dal.CreditHistoryRow{Company: company, Kind: kind, At: time.Now().UTC()}); err != nil {
				t.Fatal(err)
			}
		}
		row(dal.CreditReset)
		e1, _ := cs.LastReset(ctx, company)
		row(dal.CreditRaise)
		if e, _ := cs.LastReset(ctx, company); e != e1 || e1 == 0 {
			t.Fatalf("a raise moved the epoch: %d %d", e, e1)
		}
		row(dal.CreditReset)
		if e, _ := cs.LastReset(ctx, company); e <= e1 {
			t.Fatalf("a second reset: %d after %d", e, e1)
		}
	})
}
