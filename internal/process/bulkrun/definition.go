// Package bulkrun is the bulk-run role (bulk campaigns, Saleem 19 Nov 2026;
// build-spec.md section 6): it sends approved campaigns. One gateway owns
// all of an account's campaigns at a time (the lock bulk_run_acct_<id>), so
// the account's campaign TPS needs no split; a campaign's job (bulk_jobs,
// kind run) keeps its checkpoint and claim time, so another eligible gateway
// carries on after one dies, and a row is marked sent before it is queued,
// so none is sent twice.
//
// A campaign is sent when its time has come, no kill switch is on, it is
// outside the account's campaign quiet window, and the account runs fewer
// than its max_running; row by row in seq order, skipping paused networks,
// dropping (and refunding) a row past its validity, at the account's tps and
// the campaign's per_hour, through pipeline.NewEnqueueOnly (the money was
// held at approval). When every row is done it is completed and what it
// holds and did not spend goes back. It also sends test sends, sends an
// approval that expired back for approval (its hold released), and gives
// back and cleans up after any campaign that reached a final state.
//
// Definition: types and construction. The workings: workings.go (each
// step), runner.go (one account's campaigns), send.go (one campaign's rows),
// tests.go (test sends).
package bulkrun

import (
	"context"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/acceptwire"
	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/pipeline"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/logging"
	"github.com/yakugate/yakugate/internal/platform/worker"
)

// Role is the role's name.
const Role = "bulk-run"

// Process is the bulk-run role.
type Process struct {
	cfg  config.Config
	log  *logging.Logger
	off  string
	said bool

	camps dal.BulkCampaigns
	store dal.CampaignStore
	locks dal.Locks

	ref    acceptwire.Reference
	money  acceptwire.Money
	deps   pipeline.SubmitDeps
	cry    *crypto.Service
	enc    pipeline.Encryptor
	eo     *pipeline.EnqueueOnly
	wallet *bulk.Wallet
	// status reads a message's record (rows left sending; nil = no record
	// store: such a row is taken as never queued).
	status dal.RecordStatus
	// recq is the record queue when the DB worker writes the records (nil =
	// this role writes them): a record may still wait in it.
	recq recordWaiter

	here, owner string

	batch    int           // rows read at a time
	parts    int           // parts of a batch queued at once (YAKU_BULK_RUN_PARTS, 4; NEWB-F3)
	claimFor time.Duration // a job's claim, renewed while it sends
	tick     time.Duration // an account runner's pace
	backoff  time.Duration // an account this gateway could not send waits this long here
	// lostAfter: a row left sending with no record this long after it was
	// marked never reached its queue (YAKU_BULK_LOST_SEC, 600).
	lostAfter time.Duration
	// settleEvery: how often rows still sending are looked at again.
	settleEvery time.Duration
	// crash, when set (a test), is asked at each step of sending a batch
	// ("marked", then "queued" with the rows queued so far): true = stop
	// there, as a process that died would.
	crash func(stage string, n int) bool

	startOnce sync.Once
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	mu      sync.Mutex
	runners map[int64]bool      // accounts whose runner is here
	notHere map[int64]time.Time // accounts this gateway could not send, until
	looks   map[int64]campLook  // the runners' campaigns, for the status (status.go)

	now func() time.Time
	// dies makes a stop leave the jobs claimed, as a process that died
	// would (a test of a takeover).
	dies bool

	// figs: what the role reports to monitoring (status.go).
	figs figures
}

// New builds the role from the settings.
func New(cfg config.Config) worker.Worker {
	p := newProcess(cfg)
	if !cfg.CampaignOn() {
		p.off = "no campaign database (YAKU_CAMPAIGN_DSN): campaigns are off on this gateway"
		return p
	}
	var err error
	if p.store, err = dal.OpenCampaignStore(cfg); err != nil {
		p.off = "the campaign database cannot be opened: " + err.Error()
		return p
	}
	if p.camps, err = dal.OpenBulkCampaigns(cfg); err != nil {
		p.off = "the campaigns' rows cannot be opened: " + err.Error()
		return p
	}
	if l, err := dal.OpenLeases(cfg); err == nil {
		p.locks = l.Locks
	}
	p.ref = acceptwire.BuildReference(cfg, Role, false)
	p.money = acceptwire.BuildMoney(cfg, Role)
	p.cry, p.enc = acceptwire.Crypto(cfg, Role)
	counters := acceptwire.BuildCounters(cfg, Role)
	q := acceptwire.Queue(cfg, Role)
	accepted, hot, rq := acceptwire.Records(cfg, Role)
	if hot != nil {
		p.status = hot
	}
	if rq != nil {
		p.recq = rq
	}
	p.deps = acceptwire.Deps(cfg, p.ref, p.money, counters, p.enc, q, accepted)
	p.eo = pipeline.NewEnqueueOnly(p.deps)
	p.wallet = Wallet(p.camps, p.store, p.money, p.log.Printf)
	p.wallet.Locks = p.locks
	return p
}

// recordWaiter is what bulk-run asks the record queue (recordq.Client).
type recordWaiter interface {
	Pending(ctx context.Context, msgID string) (bool, error)
	WaitingBefore(ctx context.Context, t time.Time) (bool, error)
}

// Wallet is the campaigns' money on what acceptwire built.
func Wallet(camps dal.BulkCampaigns, store dal.CampaignStore, m acceptwire.Money, logf func(string, ...any)) *bulk.Wallet {
	w := &bulk.Wallet{Camps: camps, Store: store, Bundles: m.Bundles, Credit: m.Credit, Logf: logf}
	switch {
	case m.Redis != nil:
		w.Balance = bulk.RedisBalance{R: m.Redis}
	case m.Balances != nil:
		w.Balance = bulk.SQLBalance{DB: m.Balances}
	}
	return w
}

func newProcess(cfg config.Config) *Process {
	return &Process{
		cfg: cfg, log: logging.New(Role),
		here:        deployment.Owner(),
		owner:       bulk.OwnerName(deployment.ID()),
		batch:       envInt("YAKU_BULK_RUN_BATCH", 200),
		parts:       envInt("YAKU_BULK_RUN_PARTS", 4),
		claimFor:    time.Duration(envInt("YAKU_BULK_CLAIM_SEC", 60)) * time.Second,
		tick:        200 * time.Millisecond,
		backoff:     30 * time.Second,
		lostAfter:   time.Duration(envInt("YAKU_BULK_LOST_SEC", 600)) * time.Second,
		settleEvery: 30 * time.Second,
		runners:     map[int64]bool{},
		notHere:     map[int64]time.Time{},
		looks:       map[int64]campLook{},
		now:         time.Now,
	}
}

// Name is the role's name.
func (p *Process) Name() string { return Role }

// StepEvery: a look for work every second.
func (p *Process) StepEvery() time.Duration { return time.Second }

// Stop lets the account runners write their checkpoints and end.
func (p *Process) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n > 0 {
		return n
	}
	return def
}
