// Package pullvendor implements the "pull-vendor" role (Saleem, 23 Nov 2026):
// the door of a vendor of transport "pull", one that comes to US for its
// messages. Messages routed to it wait in its own vendor queue; it calls
// GET|POST /pull/<cid> (or its door's own path) on YAKU_PULL_ADDR and is
// given up to N of them, in the shape its pull dialect says.
//
// Once handed out a message is sent: no lease, no ack from the vendor. It is
// filed as an HTTP vendor's accepted answer is (httpvendor chunk.go
// fileChunk): billed, its receipt facts filed under our own id, its sub_ row,
// the client's notice. Receipts come in at the vendor's DLR door as for any
// vendor.
//
// Definition: types + construction. The Run loop lives in workings.go.
package pullvendor

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/ackkeep"
	"github.com/yakugate/yakugate/internal/auth"
	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/dal"
	redisstore "github.com/yakugate/yakugate/internal/dal/redis"
	"github.com/yakugate/yakugate/internal/dal/runtimequeue"
	"github.com/yakugate/yakugate/internal/deployment"
	dlrsvc "github.com/yakugate/yakugate/internal/dlr"
	"github.com/yakugate/yakugate/internal/doorlog"
	"github.com/yakugate/yakugate/internal/giveup"
	"github.com/yakugate/yakugate/internal/handoff"
	"github.com/yakugate/yakugate/internal/inboundauth"
	"github.com/yakugate/yakugate/internal/lockout"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/logging"
	"github.com/yakugate/yakugate/internal/platform/worker"
	"github.com/yakugate/yakugate/internal/queues"
	"github.com/yakugate/yakugate/internal/ratelimit"
	"github.com/yakugate/yakugate/internal/receiptfacts"
	"github.com/yakugate/yakugate/internal/receiptpolicy"
	"github.com/yakugate/yakugate/internal/recordq"
	"github.com/yakugate/yakugate/internal/seclog"
	"github.com/yakugate/yakugate/internal/vendorgroup"
	"github.com/yakugate/yakugate/internal/vendorhealth"
	"github.com/yakugate/yakugate/internal/vendors/httpadapter"
)

// pullQueue is what this role needs of the vendor queues (dal.Queues; a pull
// vendor's queue is where its pull_store says, the DAL's router picks).
type pullQueue interface {
	ClaimSplit(ctx context.Context, vendor string, n int, mode queues.Mode) ([]model.Message, error)
	Ack(ctx context.Context, vendor string, msgIDs ...string) error
	Enqueue(ctx context.Context, m model.Message) error
	FetchConcatGroup(ctx context.Context, vendor string, accountID int64,
		sender, dest string, ref, total int) ([]model.Message, error)
	QueuedForVendor(ctx context.Context, vendor string) (int64, error)
}

// biller is the money of a message handed out (billing.Moments).
type biller interface {
	VendorAnswered(ctx context.Context, msg *model.Message, vendorID int64, accepted bool) billing.BillNote
}

// pullVendor is one active pull vendor on this deployment.
type pullVendor struct {
	id  int64
	cid string
	// max is protocol_config.pull_max: the most one fetch gives.
	max int
	// store is where its messages wait: database | redis (pull_store, or
	// this install's queues when it names none).
	store string
	// tps is this deployment's share of its rate (deployments[].mt_throughput),
	// in SMS parts a second; 0 = no cap.
	tps int
	// split is how its rate is shared between its queues (issue 22).
	split queues.Mode
	// Its receipt settings (dlr_config, D-136).
	sendsNoReceipts  bool
	receiptWaitHours int
	ownIntermediate  bool
	// downAfter is down_after_sec: messages waiting and no fetch for this
	// long = down (0 = never).
	downAfter time.Duration
}

// Process is the pull-vendor role (Runnable).
type Process struct {
	cfg  config.Config
	log  *logging.Logger
	addr string

	queue pullQueue
	// rec is where this role's records go: the record store, or with
	// YAKU_RECORDS_VIA=worker the record queue (recordq); recQ is that
	// queue's client, nil when the role writes its own.
	rec  recordq.Recorder
	recQ *recordq.Client
	// bill books a message handed out; moments is the same value for the
	// refusals (giveup). Both nil without billing.
	bill    biller
	moments *billing.Moments
	svc     *dlrsvc.Service
	// groups is the vendors' companies: a receipt's facts are filed under
	// the vendor's company (D-135), where the dlr role looks (NEWC-F6).
	groups *vendorgroup.Groups
	// note files what a message's receipt will need (noteSent); a test
	// replaces it.
	note     func(ctx context.Context, vendorID int64, vendorMsgID string, m model.Message, group string)
	policies *receiptpolicy.Cache
	retries  giveup.Retries
	cry      *crypto.Service
	eng      *dal.EngineConfig
	traffic  *dal.TrafficConfig
	// rows reads the pull vendors (the DAL value that serves VendorRows);
	// nil = none served (said once in the log).
	rows dal.PullVendorRows

	doors *inboundauth.Cache
	guard *inboundauth.Guard
	ipres *auth.IPResolver

	// rate paces the parts handed to a vendor against this deployment's
	// share of its rate; owed is what a fetch took past its grant.
	rate ratelimit.Granter
	owed ratelimit.Owed

	health   *vendorhealth.Tracker
	acks     *ackkeep.Keeper
	acksOnce sync.Once

	reload   time.Duration
	loadedAt time.Time
	// queuesStore is where this install's queues are: database | redis,
	// the store of a pull vendor that names none.
	queuesStore string

	vmu     sync.Mutex
	vendors map[string]pullVendor // by lower-case cid

	stats *pullStats
	// listening is set once the listener is up (ReadyForTraffic).
	listening atomic.Bool
	// noRows says the "no pull vendors read" line once.
	noRows sync.Once
	drain  sync.WaitGroup
	now    func() time.Time
}

// New wires the stores the role reads and writes.
func New(cfg config.Config) worker.Worker {
	p := newProcess()
	p.cfg, p.log, p.addr = cfg, logging.New("pull-vendor"), env("YAKU_PULL_ADDR", ":8092")
	if v := os.Getenv("YAKU_VENDOR_RELOAD_SEC"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			p.reload = time.Duration(n) * time.Second
		}
	}
	if res, invalid := auth.NewIPResolver(env("YAKU_TRUSTED_PROXIES", "")); res != nil {
		p.ipres = res
		if len(invalid) > 0 {
			p.log.Printf("YAKU_TRUSTED_PROXIES: ignoring invalid entries %v", invalid)
		}
	}
	p.queuesStore = "database"
	if dal.QueuesOn(cfg) == config.BackendRedis {
		p.queuesStore = "redis"
	}
	// The vendor queues: dal.OpenQueues puts a pull vendor's queue where
	// its pull_store says.
	var qs dal.Queues
	var qredis *redisstore.Store
	if q, on, err := dal.OpenQueues(cfg); err == nil {
		qs, p.queue = q, q
		// The client's receipts go with the record queue in one Redis
		// transaction: the install's own store, not the pull router.
		qredis, _ = dal.InstallQueues(q).(*redisstore.Store)
	} else {
		p.log.Printf("queues unavailable on %s: %v", on, err)
	}
	// What was queued on the other side of YAKU_QUEUE_BACKEND moves over at
	// start, as every role that takes traffic does it.
	runtimequeue.HandOver(cfg, p.log.Printf)
	// A counter: the main Redis, else the SQL database; per process when
	// neither keeps them (as http-vendor).
	if l, err := dal.OpenLimits(cfg); err == nil {
		p.rate = ratelimit.NewShared(l)
	}
	if h, err := dal.OpenRecordStore(cfg); err == nil {
		p.rec, p.recQ = recordq.ForRole(context.Background(), cfg, h, p.log.Printf)
		// The door's refused fetches (24 Nov 2026), on the role's record
		// writer, the request masked as a vendor call's is.
		doorlog.Use(p.rec, doorlog.Masking{Headers: httpadapter.MaskHeadersWith, Query: httpadapter.MaskQueryWith, Body: httpadapter.MaskBodyWith}, p.log.Printf)
		var pusher dlrsvc.ClientPusher
		if qredis != nil && p.recQ != nil {
			pusher = dlrsvc.NewQueuePusher(recordq.WithReceipts(qredis, p.recQ))
		} else if qs != nil {
			pusher = dlrsvc.NewQueuePusher(qs)
		}
		p.useReceipts(dlrsvc.New(h, pusher))
		if p.recQ != nil {
			p.svc.SetRecordWrites(p.recQ)
		}
		// A notice for a client on another gateway is parked for it (issue 5).
		handoff.Attach(cfg, pusher, p.log.Printf)
		// The receipt facts, as http-vendor files them (noteSent): the
		// receipt that comes in at the vendor's DLR door finds them.
		if cfg.RedisEnabled() && receiptfacts.On() {
			if rcpts, err := dal.OpenReceipts(cfg, deployment.Owner()); err == nil {
				var writes dlrsvc.RecordWriter = receiptfacts.NewQueue(rcpts.Writes)
				if p.recQ != nil {
					writes = p.recQ
				}
				p.svc.SetFast(receiptfacts.New(rcpts.Facts), writes)
			} else {
				p.log.Printf("receipts not finished in Redis: %v", err)
			}
		}
	}
	p.eng = dal.EngineConfigOrNone(cfg)
	if t, err := dal.OpenTrafficConfig(cfg); err == nil {
		p.traffic = t
		// The pull vendors are read on the DAL value that serves VendorRows
		// (nil when that DAL does not read them: logged once at load).
		p.rows = t.PullVendorRows()
		if bs, err := dal.OpenBilling(cfg); err == nil {
			p.moments = billing.NewMoments(context.Background(), bs, p.log.Printf)
			p.bill = p.moments
			if p.svc != nil {
				p.svc.SetBiller(p.moments)
			}
		} else {
			p.log.Printf("billing unavailable: %v", err)
		}
	}
	p.policies = receiptpolicy.New(p.eng.Policies)
	if p.svc != nil {
		p.svc.SetPolicies(p.policies)
	}
	if cs, err := dal.OpenDataKeys(cfg); err == nil {
		if c, err := crypto.FromEnv(context.Background(), cs, config.Secrets); err == nil {
			p.cry = c
			if c != nil && p.svc != nil {
				p.svc.SetSealer(c)
			}
		} else {
			p.log.Printf("crypto init: %v", err)
		}
	}
	// The door is judged as a DLR or MO door is (inboundauth, D-116).
	p.doors = inboundauth.NewCache(p.eng.Doors)
	p.guard = inboundauth.New(
		inboundauth.WithPepper(env("YAKU_TOKEN_PEPPER", "yaku-dev-token-pepper")),
		inboundauth.WithLadder(lockout.New(envInt("YAKU_INBOUND_FAIL_THRESHOLD", 5))),
		inboundauth.WithIPThrottle(lockout.New(envInt("YAKU_INBOUND_IP_THRESHOLD", 20))),
		inboundauth.WithSprayGuard(lockout.NewSprayGuard(envInt("YAKU_SPRAY_DISTINCT_THRESHOLD", 3))),
		inboundauth.WithThroughput(p.rate),
		inboundauth.WithSecrets(config.Secrets),
		inboundauth.WithReporter(seclog.Sink("pull-vendor")),
		inboundauth.WithIPResolver(func(r *http.Request) string { return p.ipres.FromRequest(r) }),
	)
	return p
}

// newProcess is a Process with its in-memory parts and no stores: what New
// starts from, and what a test fills with fakes.
func newProcess() *Process {
	p := &Process{reload: 30 * time.Second, rate: ratelimit.New(), stats: newPullStats(),
		health: vendorhealth.NewTracker(), vendors: map[string]pullVendor{}, now: time.Now,
		log: logging.New("pull-vendor"), queuesStore: "database"}
	p.note = p.noteSent
	return p
}

// Name returns the role's name.
func (p *Process) Name() string { return "pull-vendor" }

// engine is the config store's parts the shared packages read; empty
// without a config store.
func (p *Process) engine() *dal.EngineConfig {
	if p.eng == nil {
		p.eng = &dal.EngineConfig{}
	}
	return p.eng
}

// refuser refuses and puts back messages with this role's record, receipt
// and billing paths (internal/giveup), as http-vendor's.
func (p *Process) refuser() giveup.Deps {
	d := giveup.Deps{Rec: p.rec, Bill: p.moments, Policies: p.policies, Retries: &p.retries, Logf: p.log.Printf}
	if p.svc != nil {
		d.Push = p.svc.Pusher()
	}
	if p.queue != nil {
		d.Requeue = p.queue.Enqueue
	}
	return d
}

// ack takes handed-out messages off the vendor's queue, made again while the
// queue store refuses (internal/ackkeep).
func (p *Process) ack(ctx context.Context, cid string, ids ...string) {
	p.acksOnce.Do(func() {
		var q ackkeep.Acker
		if p.queue != nil {
			q = p.queue
		}
		p.acks = ackkeep.New(q, func(vendor string, failed bool, text string) {
			p.log.ForVendor(vendor).Warnf("queue_ack", "%s", text)
		})
	})
	if err := p.acks.Ack(ctx, cid, ids...); err != nil {
		p.log.ForVendor(cid).Warnf("queue_ack", "ack of %d message(s): %v", len(ids), err)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(k)); err == nil && n > 0 {
		return n
	}
	return def
}

// useReceipts makes svc the role's receipt service, with the vendors'
// companies: the facts of a vendor in a company are filed under the company,
// as every other vendor role files them and the dlr role reads them (D-135).
// Without them they went under the vendor id and no receipt of a pull vendor
// in a company was matched (NEWC-F6, 23 Nov 2026). loadVendors loads them.
func (p *Process) useReceipts(svc *dlrsvc.Service) {
	p.svc = svc
	p.groups = vendorgroup.New()
	p.svc.SetGroups(p.groups)
}
