// Package acceptwire builds what the accept pipeline needs
// (pipeline.SubmitDeps) from the settings: the reference cache and the HLR,
// the text sealer, the money (reservers, rater, FX, bundles), the shared
// counters, the vendor queue and the record writer. It was written twice,
// inline in the http-server's and the smpp-server's New; the bulk campaign
// roles (bulk-prep, bulk-run, 19 Nov 2026) need the same, and a role may not
// import another role (internal/lanes), so it lives here, once.
//
// Each function builds one part and logs under the role's name; a part that
// cannot be built is left nil, and the stages that need it degrade as their
// own contracts say (pipeline.SubmitDeps).
package acceptwire

import (
	"context"
	"errors"
	"os"
	"strconv"
	"time"

	"github.com/yakugate/yakugate/internal/abusecount"
	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/campaignwin"
	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/dal/redis"
	"github.com/yakugate/yakugate/internal/dal/runtimequeue"
	"github.com/yakugate/yakugate/internal/dedupe"
	"github.com/yakugate/yakugate/internal/hlr"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/pipeline"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/platform/logging"
	"github.com/yakugate/yakugate/internal/ratelimit"
	"github.com/yakugate/yakugate/internal/recordq"
	"github.com/yakugate/yakugate/internal/refdata"
	"github.com/yakugate/yakugate/internal/vendorhealth"
	"github.com/yakugate/yakugate/internal/wire"
)

// Reference is the reference cache and the HLR as a role reads them.
type Reference struct {
	Ref *refdata.Mem
	HLR *hlr.Service
	// Cache is the in-memory HLR reference (no Redis, SQL HLR store), when
	// asked for; nil otherwise. Its Start is the role's.
	Cache *hlr.Cache
	// Syncer and RedisLoader are set when Redis is: the MySQL -> Redis and
	// Redis -> memory legs of the reference data (the role starts them).
	Syncer      *refdata.Syncer
	RedisLoader *refdata.RedisLoader
	Ranges      *hlr.Ranges
	Live        *hlr.Live
}

// BuildReference opens the reference cache and the HLR (PO 2026-07-24):
// with Redis, the cache hydrates from the Redis snapshot and numbers are read
// from Redis (then our HLR data); without, the cache loads from the config
// store and numbers are read from the HLR store — through an in-memory copy
// when withCache (the http-server's), else directly. Live lookups' answers
// go to every copy. role names the log lines.
func BuildReference(cfg config.Config, role string, withCache bool) Reference {
	loader, hlrStore := Loader(cfg, role)
	var r Reference
	var hlrRedis *hlr.RedisStore
	if cfg.RedisEnabled() {
		rc := redis.FromConfig(cfg).Client()
		snaps := redis.NewReferenceSnapshots(rc)
		r.RedisLoader = refdata.NewRedisLoader(snaps)
		r.Ref = refdata.New(r.RedisLoader)
		ds, _ := hlrStore.(hlr.DeltaSource) // nil-tolerant: syncer skips HLR without a delta source
		r.Syncer = refdata.NewSyncer(loader, ds, snaps, logging.New("redis-sync").Printf)
		hlrRedis = hlr.NewRedisStore(redis.NewHLRCopies(rc))
		// A number Redis lacks is read from our HLR data in the database
		// before a paid lookup (Saleem, 6 Nov 2026).
		if hlrStore != nil {
			hlrRedis.SetDatabase(hlrStore)
		}
		r.HLR = hlr.New(hlrRedis)
	} else {
		r.Ref = refdata.New(loader)
		if hlrStore != nil {
			if ds, ok := hlrStore.(hlr.DeltaSource); ok && withCache && cfg.QueueBackend != config.BackendRedis {
				r.Cache = hlr.NewCache(ds, logging.New("hlr-cache").Printf)
				r.HLR = hlr.New(r.Cache)
			} else {
				r.HLR = hlr.New(hlrStore)
			}
		}
	}
	var writers []hlr.Writer
	if r.Cache != nil {
		writers = append(writers, r.Cache)
	}
	if hlrRedis != nil {
		writers = append(writers, hlrRedis)
	}
	// HLR shards live in the HLR store: YAKU_HLR_DSN, else the queue
	// database where they always were (D-124).
	if _, hd := cfg.HLRStore(); hd != "" {
		if w, err := dal.OpenHLRShardWriter(cfg); err == nil {
			writers = append(writers, hlr.NewPersister(w, logging.New("hlr-dip").Printf))
		}
	}
	var hlrCfgDB dal.HLRLookupConfig
	if dal.ConfigOnSQL(cfg) {
		if e, err := dal.OpenEngineConfig(cfg); err == nil {
			hlrCfgDB = e.HLR
		}
	}
	r.Ranges, r.Live = hlr.StartLookups(context.Background(), hlrCfgDB, hlr.MultiWriter(writers...),
		hlr.LiveSettingsFrom(env), logging.New("hlr").Printf)
	return r
}

// Loader returns the reference-cache loader AND the HLR store, chosen apart:
// the cache reads the config store, the hlr_<first4> shards live in the HLR
// store (YAKU_HLR_DSN, else the queue database; D-124), which may be MySQL
// or SQL Server whatever the config store is.
func Loader(cfg config.Config, role string) (refdata.Loader, hlr.Store) {
	log := logging.New(role)
	var loader refdata.Loader
	var hlrStore hlr.Store
	if dal.ConfigOnSQL(cfg) {
		if l, err := refdata.For(cfg); err == nil {
			loader = l
			if cfg.HLRStoreMySQL() {
				hlrStore = l
			}
		} else {
			log.Error(logging.SystemScope, "refdata_loader", "reference loader ("+string(dal.SQL(cfg))+") init failed", logging.Fields{"error": err.Error()})
		}
	}
	if hb, hd := cfg.HLRStore(); hlrStore == nil && hb == config.BackendMSSQL && hd != "" {
		if s, err := dal.OpenHLRShards(cfg); err == nil {
			hlrStore = hlr.FromShards(s)
		} else {
			log.Error(logging.SystemScope, "hlr_store", "HLR store (mssql) init failed — every lookup will miss",
				logging.Fields{"error": err.Error()})
		}
	}
	if loader == nil {
		log.Error(logging.SystemScope, "refdata_loader",
			"no reference loader for this config backend — the account cache stays EMPTY and every request will be refused 401",
			logging.Fields{"configBackend": cfg.ConfigBackend})
	}
	if hlrStore == nil {
		log.Warn(logging.SystemScope, "hlr_store", "no HLR store (YAKU_HLR_DSN, else the queue database); operator lookups will always miss",
			logging.Fields{"queueBackend": cfg.QueueBackend})
	}
	return loader, hlrStore
}

// Crypto starts the text sealer: for everyone when YAKU_CRYPTO_AT_REST=on,
// and for any company set to encrypted. When encryption is required but
// cannot start, enc is crypto.Broken, which refuses every message 503 (fail
// closed). svc is the service itself (nil when no encryption runs).
func Crypto(cfg config.Config, role string) (svc *crypto.Service, enc pipeline.Encryptor) {
	cs, err := dal.OpenDataKeys(cfg)
	if err != nil {
		return nil, nil
	}
	c, cerr := crypto.FromEnv(context.Background(), cs, config.Secrets)
	switch {
	case cerr != nil:
		logging.New(role).Error(logging.SystemScope, "crypto",
			"encryption is required but failed to start — every message will be refused 503 until it is fixed",
			logging.Fields{"error": cerr.Error()})
		return nil, crypto.Broken{Err: cerr}
	case c != nil:
		wire.UseSealer(c)
		return c, c
	}
	return nil, nil
}

// Money is the accept path's money: the reserver, the rater and FX, the
// bundles, the balance of record and the config store's small parts.
type Money struct {
	Reserver pipeline.Reserver
	// Redis is the reserver when Redis keeps the live balances (nil
	// otherwise); SQL when the SQL database books (no Redis).
	Redis    *billing.RedisReserver
	SQL      *billing.SQLReserver
	Bundles  *billing.Bundles
	Credit   *billing.Credit
	Rater    *billing.Rater
	FX       *billing.FXResolver
	Billing  *dal.Billing
	Traffic  *dal.TrafficConfig
	Balances dal.CompanyBalances
	Health   *vendorhealth.View
}

// BuildMoney opens billing's stores on the DAL the settings pick
// (dal.OpenBilling): prepaid balances on Redis (Lua check-and-decrement,
// written back every 30 s) when it is set, else one transaction of the SQL
// database (step 3); the rater and the FX resolver on the config store's
// pool (NoWait: no client ever waits on a rate provider); the SMS bundles.
func BuildMoney(cfg config.Config, role string) Money {
	var m Money
	bs, berr := dal.OpenBilling(cfg)
	if berr != nil {
		logging.New(role).Printf("billing unavailable: %v", berr)
	}
	tc, err := dal.OpenTrafficConfig(cfg)
	if err != nil || berr != nil {
		return m
	}
	m.Billing, m.Traffic, m.Balances = bs, tc, bs.Store
	m.Health = vendorhealth.NewView(tc.VendorHealth())
	m.Rater = billing.NewRater(bs.Store)
	m.FX = billing.NewFXResolver(bs.Store).NoWait()
	if cfg.RedisEnabled() {
		m.Redis = billing.NewRedisReserver(context.Background(), bs.Live, bs.Queue, bs.Store, logging.New(role).Printf)
		m.Reserver = m.Redis
	} else if sr := billing.NewSQLReserver(bs); sr != nil {
		m.SQL, m.Reserver = sr, sr
	} else {
		m.Reserver = billing.DBReserver{DB: bs.Store}
	}
	m.Bundles = billing.SharedBundles(bs, logging.New(role).Printf)
	if sb, ok := m.Reserver.(interface{ SetBundles(*billing.Bundles) }); ok {
		sb.SetBundles(m.Bundles)
	}
	// Postpaid credit limits (config/0196): counted where the money is
	// booked, refused at the credit stage in stop mode.
	m.Credit = billing.SharedCredit(bs, logging.New(role).Printf)
	if sc, ok := m.Reserver.(interface{ SetCredit(*billing.Credit) }); ok {
		sc.SetCredit(m.Credit)
	}
	return m
}

// Booker is the money's billing queue (nil when none).
func (m Money) Booker() *billing.Booker {
	switch {
	case m.Redis != nil:
		return m.Redis.Booker()
	case m.SQL != nil:
		return m.SQL.Booker()
	}
	return nil
}

// Counters is the per-request counters and the shared stores beside them.
type Counters struct {
	Shared    *dal.Counters
	Rate      pipeline.RateAllower
	Dedupe    pipeline.Deduper
	DedupeTTL time.Duration
	Usage     pipeline.UsageCounter
	DestCap   pipeline.UsageCounter
	Campaigns pipeline.CampaignNoter
	Abuse     *abusecount.Counter
}

// BuildCounters opens the shared counters on the DAL the settings pick
// (dal.CountersOn): the main Redis when it is set, else the SQL database; an
// area neither keeps stays in this process's memory.
func BuildCounters(cfg config.Config, role string) Counters {
	c := Counters{Rate: ratelimit.New(), DedupeTTL: dedupe.DefaultTTL}
	if n, err := strconv.Atoi(env("YAKU_DEDUPE_TTL_SEC", "1800")); err == nil && n > 0 {
		c.DedupeTTL = time.Duration(n) * time.Second
	}
	c.Dedupe = dedupe.NewMem(c.DedupeTTL)
	shared, _, _ := dal.OpenCounters(cfg)
	if shared == nil {
		shared = &dal.Counters{}
	}
	c.Shared = shared
	if shared.Dedupe != nil {
		ded := dedupe.NewShared(shared.Dedupe, c.DedupeTTL)
		go ded.StartSweep(context.Background(), time.Hour, logging.New(role).Printf)
		c.Dedupe = ded
	}
	c.Usage = ratelimit.NewUsage()
	c.DestCap = ratelimit.NewUsageIdle(ratelimit.DestCapKeyLife)
	if shared.Limits != nil {
		c.Rate = ratelimit.NewChunked(ratelimit.NewShared(shared.Limits))
	}
	if shared.Usage != nil {
		c.Usage = ratelimit.NewSharedUsage(shared.Usage)
		c.DestCap = ratelimit.NewSharedUsageTTL(shared.Usage, ratelimit.DestCapKeyLife)
	}
	if shared.Campaigns != nil {
		c.Campaigns = campaignwin.New(context.Background(), shared.Campaigns, logging.New("campaign-window").Printf)
	}
	if shared.Abuse != nil {
		c.Abuse = abusecount.New(context.Background(), shared.Abuse, logging.New("abuse-counters").Printf)
	}
	return c
}

// UnavailableQueue is the queue when none could be built: it REFUSES every
// message (503), never accepts and drops one.
type UnavailableQueue struct{}

func (UnavailableQueue) Enqueue(context.Context, model.Message) error {
	return errors.New("queue backend unavailable")
}

// Queue opens the vendor queue on the DAL the settings pick (dal.QueuesOn):
// with YAKU_QUEUE_BACKEND=redis on Redis and no SQL fallback (D-122). Items
// left on the other side of the setting move over first.
func Queue(cfg config.Config, role string) pipeline.QueueWriter {
	log := logging.New(role)
	runtimequeue.HandOver(cfg, log.Printf)
	q, on, err := dal.OpenQueues(cfg)
	if err != nil {
		log.Error(logging.SystemScope, "queue_backend", "queue backend unavailable; messages are refused until it is fixed",
			logging.Fields{"queueBackend": on, "error": err.Error()})
		return UnavailableQueue{}
	}
	if rs, ok := dal.InstallQueues(q).(*redis.Store); ok {
		if err := rs.Ping(context.Background()); err != nil {
			log.Error(logging.SystemScope, "queue_backend", "queue Redis unreachable — enqueues will fail until it returns",
				logging.Fields{"addr": cfg.ForQueueRedis().RedisWhere(), "error": err.Error()})
		}
	}
	return q
}

// Records opens the record store and how an accepted message's record (mt_)
// is written at acceptance (the three-table design, 27 Oct 2026): through
// the DB worker's queue (with the vendor queue in one Redis step) when it
// writes the records, else the store itself (no Redis: committed together,
// dal.AcceptGroup). hot is nil when the hot store's DAL keeps no records.
func Records(cfg config.Config, role string) (accepted pipeline.AcceptRecorder, hot dal.RecordStore, recQ *recordq.Client) {
	if !dal.ServesRecords(cfg) {
		return nil, nil, nil
	}
	h, err := dal.OpenRecordStore(cfg)
	if err != nil {
		logging.New(role).Warn(logging.SystemScope, "records", "the record store cannot be opened: accepted messages are not recorded at acceptance",
			logging.Fields{"error": err.Error()})
		return nil, nil, nil
	}
	if _, rq := recordq.ForRole(context.Background(), cfg, h, logging.New(role).Printf); rq != nil {
		return rq, h, rq
	}
	if !cfg.RedisEnabled() {
		return dal.NewAcceptGroup(h), h, nil
	}
	return h, h, nil
}

// env is a setting, or def when it is not set.
func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// Start starts what a role's reference cache and rater need while it runs
// (the http-server's Run does the same): with Redis, the MySQL -> Redis sync
// and the Redis -> memory watch; the first load now; then a look for
// changes every refdata.RefreshEvery (without Redis); the rate cards
// following the reference data, read again until they are read. Returns
// once the first load was tried.
func Start(ctx context.Context, r Reference, m Money, role string) {
	log := logging.New(role)
	if r.Syncer != nil {
		if err := r.Syncer.SyncRef(ctx); err != nil {
			log.Printf("initial redis reference sync failed: %v", err)
		}
		go r.Syncer.Start(ctx, seconds("YAKU_REDIS_SYNC_SEC", 30))
		go r.Ref.StartRedisWatch(ctx, r.RedisLoader, seconds("YAKU_REDIS_WATCH_SEC", 3), log.Printf)
	}
	if err := r.Ref.RefreshForce(ctx); err != nil {
		log.Printf("reference cache refresh failed: %v", err)
	}
	if r.Syncer == nil {
		go r.Ref.StartRefresh(ctx, refdata.RefreshEvery(), log.Printf)
		if r.Cache != nil {
			r.Cache.Start(ctx, seconds("YAKU_CACHE_REFRESH_SEC", 300))
		}
	}
	if m.Rater != nil {
		if err := m.Rater.Reload(ctx); err != nil {
			log.Printf("rate cards not read: %v", err)
		}
		r.Ref.OnReload(m.Rater.FollowReferenceData(log.Printf))
		go m.Rater.KeepTrying(ctx, 2*time.Second, log.Printf)
	}
	if m.Health != nil {
		go m.Health.Run(ctx, log.Printf)
	}
}

func seconds(name string, def int) time.Duration {
	if n, err := strconv.Atoi(env(name, "")); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return time.Duration(def) * time.Second
}

// Deps is the submit pipeline's dependencies of the parts built here.
func Deps(cfg config.Config, r Reference, m Money, c Counters, enc pipeline.Encryptor, q pipeline.QueueWriter,
	accepted pipeline.AcceptRecorder) pipeline.SubmitDeps {
	d := pipeline.SubmitDeps{
		QualityMinSample: int64(cfg.QualityMinSample),
		Ref:              r.Ref,
		HLR:              r.HLR,
		HLRLive:          r.Live,
		HLRRanges:        r.Ranges,
		Rate:             c.Rate,
		Dedupe:           c.Dedupe,
		Queue:            q,
		Crypto:           enc,
		Reserve:          m.Reserver,
		Pricer:           pipeline.RaterPricer{R: m.Rater, FX: m.FX},
		DedupeDefaultTTL: c.DedupeTTL,
		Usage:            c.Usage,
		DestCapUsage:     c.DestCap,
		Campaigns:        c.Campaigns,
		FX:               m.FX,
		Accepted:         accepted,
	}
	if c.Abuse != nil {
		d.AbuseCounts = c.Abuse
	}
	if m.Health != nil {
		d.VendorHealth = m.Health
	}
	return d
}
