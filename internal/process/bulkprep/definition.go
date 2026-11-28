// Package bulkprep is the bulk-prep role (bulk campaigns, Saleem 19 Nov
// 2026; build-spec.md section 6): it prepares a campaign whose files are
// uploaded. Each uploaded row (and each contact of the groups chosen) is
// cleaned, its final text made, checked for a duplicate, run through the
// submit pipeline's dry run (no money, quiet hours not judged; a live HLR
// lookup when the account pays for one), priced, and written to bulk_rows
// ready to send — or written to bulk_drops with why. Paid lookups are
// charged now, from the balance; with nothing to charge them from the
// prepare pauses, resumes by itself, and fails after the account's
// prep_pause_days.
//
// Definition: types and construction. The workings are in workings.go
// (finding and claiming work) and prepare.go (one campaign).
package bulkprep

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
const Role = "bulk-prep"

// Process is the bulk-prep role.
type Process struct {
	cfg config.Config
	log *logging.Logger
	// off says why campaigns are off here ("" = on): no campaign database,
	// or one of the stores cannot be opened. The role idles, said once.
	off  string
	said bool

	camps dal.BulkCampaigns
	store dal.CampaignStore
	locks dal.Locks // nil: the job's claim time alone

	ref   acceptwire.Reference
	money acceptwire.Money
	deps  pipeline.SubmitDeps
	cry   *crypto.Service
	enc   pipeline.Encryptor
	// lookupLog files the paid lookups of a prepare (hlr_, summary_lookup):
	// the record queue in worker mode, else the record store; nil = none.
	lookupLog lookupWriter
	// crash, when set (a test), is asked before a batch is written
	// ("charged"): true = stop there, as a process that died would.
	crash func(stage string) bool

	// here is this gateway's deployment (its queue owner; "" = an install
	// with no deployments), owner the name this process claims jobs under.
	here, owner string

	maxRows   int           // most rows in one file (YAKU_BULK_MAX_FILE_ROWS)
	maxMB     int           // largest file, MB (YAKU_BULK_MAX_FILE_MB; the Admin API checks it)
	workers   int           // campaigns prepared at once
	batch     int           // uploaded rows read at a time
	parallel  int           // batches of one campaign judged at once (flow.go)
	claimFor  time.Duration // a job's claim, renewed while it works
	progEvery time.Duration // how often progress is written

	startOnce sync.Once
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	mu sync.Mutex
	// active: the campaigns being prepared here (status.go prepLook).
	active map[int64]*prepLook

	now func() time.Time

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
	// The dry run writes nothing: no queue, no record writer.
	p.deps = acceptwire.Deps(cfg, p.ref, p.money, counters, p.enc, acceptwire.UnavailableQueue{}, nil)
	// Its paid lookups are logged as a lookup with no message is.
	if _, hot, recQ := acceptwire.Records(cfg, Role); recQ != nil {
		p.lookupLog = recQ
	} else if hot != nil {
		p.lookupLog = hot
	}
	return p
}

// lookupWriter files a lookup with no message (recordq.Client and
// dal.RecordStore both do).
type lookupWriter interface {
	WriteLookup(ctx context.Context, r dal.LookupRow) error
}

func newProcess(cfg config.Config) *Process {
	return &Process{
		cfg: cfg, log: logging.New(Role),
		here:      deployment.Owner(),
		owner:     bulk.OwnerName(deployment.ID()),
		maxRows:   envInt("YAKU_BULK_MAX_FILE_ROWS", 1_000_000),
		maxMB:     envInt("YAKU_BULK_MAX_FILE_MB", 100),
		workers:   envInt("YAKU_BULK_PREP_WORKERS", 2),
		batch:     envInt("YAKU_BULK_PREP_BATCH", 1000),
		parallel:  envInt("YAKU_BULK_PREP_PARALLEL", 4),
		claimFor:  time.Duration(envInt("YAKU_BULK_CLAIM_SEC", 60)) * time.Second,
		progEvery: 3 * time.Second,
		active:    map[int64]*prepLook{},
		now:       time.Now,
	}
}

// Name is the role's name.
func (p *Process) Name() string { return Role }

// StepEvery: a look for work every two seconds.
func (p *Process) StepEvery() time.Duration { return 2 * time.Second }

// Stop lets the campaigns being prepared write their checkpoint and end.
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

// SetCrashHook sets the hook a test uses to stop a prepare before a batch is
// written (stage "charged"), as a process that died there would.
func (p *Process) SetCrashHook(f func(stage string) bool) { p.crash = f }
