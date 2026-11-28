package dal

// Pull vendors' queues (Saleem, 23 Nov 2026). A pull vendor's waiting
// messages are kept where its protocol_config.pull_store says: "" = where
// this install's queues are (YAKU_QUEUE_BACKEND), "database" = the install's
// SQL queue database, "redis" = the queue Redis. So one install may keep
// some vendors' queues in the other store. OpenQueues hands out a router
// (vendorStores) when the install can reach both stores: each vendor queue
// method goes to the store its vendor's messages are kept in; everything
// else (receipts, MO, part ids, concat, stats) stays on the install's store.
//
// The router knows the vendors kept in the other store from PullStores,
// read once at open (2 s at most) and every 30 s after; a read that fails
// keeps the last list. A message queued before the list was read waits in
// the install's store: a take for a vendor of the other store also takes
// from the install's store when the other gave fewer than asked.

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/platform/config"
	"github.com/yakugate/yakugate/internal/queues"
	"github.com/yakugate/yakugate/internal/store"
)

// The pull_store words (provision.PullStores).
const (
	PullStoreDatabase = "database"
	PullStoreRedis    = "redis"
)

// CleanPullStore is a pull_store as read: trimmed, lower-cased; a JSON null
// (read as the word "null") is "".
func CleanPullStore(s string) string {
	w := strings.ToLower(strings.TrimSpace(s))
	if w == "null" {
		return ""
	}
	return w
}

// PullStoreElsewhere says whether a pull_store names the store that is NOT
// where the install's queues are (installRedis: the queues run in Redis).
func PullStoreElsewhere(pullStore string, installRedis bool) bool {
	switch CleanPullStore(pullStore) {
	case PullStoreDatabase:
		return installRedis
	case PullStoreRedis:
		return !installRedis
	}
	return false
}

// PullVendorRows is the pull vendors' reads of this TrafficConfig: its
// vendor rows when their DAL serves pull vendors, else nil. How a role (the
// pull-vendor role) reaches them: dal.OpenTrafficConfig(cfg), then
// t.PullVendorRows().
func (t *TrafficConfig) PullVendorRows() PullVendorRows {
	if t == nil {
		return nil
	}
	p, _ := t.Vendors.(PullVendorRows)
	return p
}

// ReadPullStores reads every pull vendor's pull_store by cid from the
// config store.
func ReadPullStores(ctx context.Context, cfg config.Config) (map[string]string, error) {
	t, err := OpenTrafficConfig(cfg)
	if err != nil {
		return nil, err
	}
	p := t.PullVendorRows()
	if p == nil {
		return nil, fmt.Errorf("dal: pull vendors on %s: %w", SQL(cfg), ErrNotServed)
	}
	return p.PullStores(ctx)
}

// PullVendorsElsewhere is the cids of the pull vendors whose messages are
// kept in the store that is not where the install's queues are (the queue
// hand-over at start leaves their queues alone).
func PullVendorsElsewhere(ctx context.Context, cfg config.Config) (map[string]bool, error) {
	stores, err := ReadPullStores(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return elsewhereOf(stores, QueuesOn(cfg) == config.BackendRedis), nil
}

func elsewhereOf(stores map[string]string, installRedis bool) map[string]bool {
	out := map[string]bool{}
	for cid, s := range stores {
		if PullStoreElsewhere(s, installRedis) {
			out[strings.ToLower(strings.TrimSpace(cid))] = true
		}
	}
	return out
}

// VendorStoresOn says whether the install can reach both queue stores: a
// Redis (the queues' own or the main one) and a SQL queue database. Only
// then may a pull vendor's queue be in the other store.
func VendorStoresOn(cfg config.Config) bool {
	return (cfg.RedisEnabled() || cfg.QueueRedisSet()) && cfg.QueueStoreSQL() != ""
}

// openOtherQueues opens the queue family on the store that is not the
// install's: the SQL queue database when the queues run in Redis, else the
// queue Redis (the queues' own, else the main one), which its DAL opens
// whatever YAKU_QUEUE_BACKEND says.
func openOtherQueues(cfg config.Config, installRedis bool) (Queues, error) {
	if installRedis {
		return OpenSQLQueues(cfg)
	}
	d, ok := Lookup(config.BackendRedis)
	if !ok {
		return nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", config.BackendRedis, Registered())
	}
	if d.Queues == nil {
		return nil, fmt.Errorf("dal: queues on %s: %w", config.BackendRedis, ErrNotServed)
	}
	return d.Queues(cfg)
}

// InstallQueues is the install's own queue store behind q: q itself unless
// q is the pull vendors' router. A role that needs the store itself (a
// Redis-only transaction, a ping) asks this, not q.
func InstallQueues(q Queues) Queues {
	if r, ok := q.(interface{ installQueues() Queues }); ok {
		return r.installQueues()
	}
	return q
}

// How often the router reads PullStores again, how long the first read may
// take, and how long it waits before it tries again to open the other store.
const (
	vendorStoresEvery     = 30 * time.Second
	vendorStoresFirstRead = 2 * time.Second
	vendorStoresReopen    = 10 * time.Second
)

// wrapVendorStores puts the router in front of the install's queues.
func wrapVendorStores(cfg config.Config, home Queues, on config.Backend) Queues {
	installRedis := on == config.BackendRedis
	return newVendorStores(home, installRedis,
		func() (Queues, error) { return openOtherQueues(cfg, installRedis) },
		func(ctx context.Context) (map[string]string, error) { return ReadPullStores(ctx, cfg) },
		log.Printf, vendorStoresEvery)
}

// txQueues is a queue store that queues record tasks in the same
// transaction as a message's enqueue or ack (the Redis store; the method
// sets recordq.TxEnqueuer and recordq.TxAcker ask for).
type txQueues interface {
	EnqueueWithRecords(ctx context.Context, m model.Message, p RecordPut) error
	AckWithRecords(ctx context.Context, vendor string, msgIDs []string, p RecordPut) error
}

// newVendorStores builds the router: the install's queues, whether they run
// in Redis, how to open the other store, how to read the pull stores, a
// logger, and how often to read them again (0 = never).
func newVendorStores(home Queues, installRedis bool, openOther func() (Queues, error),
	read func(ctx context.Context) (map[string]string, error), logf func(string, ...any), every time.Duration) Queues {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	r := &vendorStores{home: home, installRedis: installRedis, openOther: openOther, read: read, logf: logf,
		stop: make(chan struct{})}
	empty := map[string]bool{}
	r.elsewhere.Store(&empty)
	ctx, cancel := context.WithTimeout(context.Background(), vendorStoresFirstRead)
	if err := r.reload(ctx); err != nil {
		logf("[queues] pull vendors' stores not read (%v): every vendor's queue is in the install's store until they are", err)
	}
	cancel()
	if every > 0 {
		go r.refresh(every)
	}
	// What the roles ask of the install's store beyond Queues (by type
	// assertion) stays reachable through the router: the Redis store's
	// record tasks in one step and the receipts and MO parked by other
	// gateways; the MySQL store's check of receipts filed. A SQL install's
	// roles record in two steps, as they always did.
	if rs, ok := home.(redisExtras); ok {
		return &vendorStoresTx{vendorStores: r, tx: rs, strays: rs}
	}
	if c, ok := home.(receiptsQueuedChecker); ok {
		return &vendorStoresChecked{vendorStores: r, c: c}
	}
	return r
}

// strayQueues is the Redis store's hand-over of receipts and MO parked for
// other gateways (handoff.StrayReceipts, handoff.StrayMO).
type strayQueues interface {
	HandOverReceiptsOf(ctx context.Context, which func(owner string) bool, fn func(d model.ClientDLR) error) (int, error)
	HandOverMOOf(ctx context.Context, which func(owner string) bool, fn func(m model.Message) error) (int, error)
}

// redisExtras is what the Redis queue store gives beyond Queues.
type redisExtras interface {
	txQueues
	strayQueues
}

// receiptsQueuedChecker is the MySQL store's check of receipts filed
// (dlr.QueuedChecker).
type receiptsQueuedChecker interface {
	ClientDLRsQueued(ctx context.Context, ds []model.ClientDLR) ([]bool, error)
}

// vendorStoresChecked is the router over a store that can say whether
// receipts are filed.
type vendorStoresChecked struct {
	*vendorStores
	c receiptsQueuedChecker
}

func (r *vendorStoresChecked) ClientDLRsQueued(ctx context.Context, ds []model.ClientDLR) ([]bool, error) {
	return r.c.ClientDLRsQueued(ctx, ds)
}

// vendorStores is the router (see the top of the file).
type vendorStores struct {
	home         Queues
	installRedis bool
	openOther    func() (Queues, error)
	read         func(ctx context.Context) (map[string]string, error)
	logf         func(string, ...any)

	// elsewhere: the cids kept in the other store.
	elsewhere atomic.Pointer[map[string]bool]

	mu        sync.Mutex
	other     Queues // nil until first needed
	otherErr  error
	otherNext time.Time // when to try opening again after a failure
	owner     string
	ownerSet  bool

	stop     chan struct{}
	stopOnce sync.Once
}

func (r *vendorStores) installQueues() Queues { return r.home }

// reload reads the pull stores; on an error the last list stays.
func (r *vendorStores) reload(ctx context.Context) error {
	stores, err := r.read(ctx)
	if err != nil {
		return err
	}
	m := elsewhereOf(stores, r.installRedis)
	r.elsewhere.Store(&m)
	return nil
}

func (r *vendorStores) refresh(every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := r.reload(ctx); err != nil {
				r.logf("[queues] pull vendors' stores not read again (%v): the last list stays", err)
			}
			cancel()
		}
	}
}

// isElsewhere says whether vendor's messages are kept in the other store.
func (r *vendorStores) isElsewhere(vendor string) bool {
	m := *r.elsewhere.Load()
	if len(m) == 0 {
		return false
	}
	return m[strings.ToLower(strings.TrimSpace(vendor))]
}

// anyElsewhere says whether one of vendors is kept in the other store.
func (r *vendorStores) anyElsewhere(vendors []string) bool {
	for _, v := range vendors {
		if r.isElsewhere(v) {
			return true
		}
	}
	return false
}

// otherStore opens the other store on first need (and again, at most every
// vendorStoresReopen, after it could not).
func (r *vendorStores) otherStore() (Queues, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.other != nil {
		return r.other, nil
	}
	if time.Now().Before(r.otherNext) {
		return nil, r.otherErr
	}
	q, err := r.openOther()
	if err != nil {
		r.otherErr = fmt.Errorf("dal: the pull vendors' other queue store: %w", err)
		r.otherNext = time.Now().Add(vendorStoresReopen)
		return nil, r.otherErr
	}
	if r.ownerSet {
		q.SetQueueOwner(r.owner)
	}
	r.other, r.otherErr = q, nil
	return q, nil
}

// otherIfOpen is the other store when it is open, else nil.
func (r *vendorStores) otherIfOpen() Queues {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.other
}

// storeFor is the store vendor's messages are kept in.
func (r *vendorStores) storeFor(vendor string) (Queues, error) {
	if r.isElsewhere(vendor) {
		return r.otherStore()
	}
	return r.home, nil
}

func (r *vendorStores) Enqueue(ctx context.Context, m model.Message) error {
	s, err := r.storeFor(m.Vendor)
	if err != nil {
		return err
	}
	return s.Enqueue(ctx, m)
}

func (r *vendorStores) HandInQueued(ctx context.Context, m model.Message) (bool, error) {
	s, err := r.storeFor(m.Vendor)
	if err != nil {
		return false, err
	}
	return s.HandInQueued(ctx, m)
}

func (r *vendorStores) Claim(ctx context.Context, vendor string, n int) ([]model.Message, error) {
	return r.take(vendor, n, func(q Queues, n int) ([]model.Message, error) { return q.Claim(ctx, vendor, n) })
}

func (r *vendorStores) ClaimSplit(ctx context.Context, vendor string, n int, mode queues.Mode) ([]model.Message, error) {
	return r.take(vendor, n, func(q Queues, n int) ([]model.Message, error) { return q.ClaimSplit(ctx, vendor, n, mode) })
}

// take takes up to n of vendor's messages from its store; for a vendor of
// the other store, what is short is taken from the install's store (messages
// queued there before the list was read). What was taken is never lost to
// an error: an error is answered only when nothing was taken.
func (r *vendorStores) take(vendor string, n int, take func(q Queues, n int) ([]model.Message, error)) ([]model.Message, error) {
	if !r.isElsewhere(vendor) {
		return take(r.home, n)
	}
	var out []model.Message
	o, err := r.otherStore()
	if err == nil {
		out, err = take(o, n)
	}
	if len(out) < n {
		more, herr := take(r.home, n-len(out))
		out = append(out, more...)
		if err == nil {
			err = herr
		}
	}
	if len(out) > 0 {
		return out, nil
	}
	return nil, err
}

func (r *vendorStores) Ack(ctx context.Context, vendor string, msgIDs ...string) error {
	if !r.isElsewhere(vendor) {
		return r.home.Ack(ctx, vendor, msgIDs...)
	}
	// Some may have come from the install's store (take): both are asked.
	o, err := r.otherStore()
	if err == nil {
		err = o.Ack(ctx, vendor, msgIDs...)
	}
	if herr := r.home.Ack(ctx, vendor, msgIDs...); err == nil {
		err = herr
	}
	return err
}

// Return gives each message back to its vendor's store (a straggler taken
// from the install's store goes back where its vendor's messages are kept).
func (r *vendorStores) Return(ctx context.Context, ms ...model.Message) error {
	var home, other []model.Message
	for _, m := range ms {
		if r.isElsewhere(m.Vendor) {
			other = append(other, m)
		} else {
			home = append(home, m)
		}
	}
	if len(other) > 0 {
		o, err := r.otherStore()
		if err != nil {
			// Not lost: back in the install's store, taken as a straggler.
			home = append(home, other...)
		} else if err := o.Return(ctx, other...); err != nil {
			return err
		}
	}
	if len(home) > 0 {
		return r.home.Return(ctx, home...)
	}
	return nil
}

// MoveQueued moves a waiting message from vendor `from` to m.Vendor. In one
// store it is that store's move. Across the stores it is the message read
// as it waits, taken off the old store (QueueDropper) and handed in to the
// new one (ready now, on the new vendor's common queue, as the Redis move
// leaves it); if the new store refuses it, it goes back as it was.
func (r *vendorStores) MoveQueued(ctx context.Context, from string, m model.Message) (bool, error) {
	src, err := r.storeFor(from)
	if err != nil {
		return false, err
	}
	dst, err := r.storeFor(m.Vendor)
	if err != nil {
		return false, err
	}
	if src == dst {
		return src.MoveQueued(ctx, from, m)
	}
	if from == m.Vendor {
		return false, nil
	}
	drop, ok := src.(QueueDropper)
	if !ok {
		return false, fmt.Errorf("dal: the queue store of %s cannot give a message to another store", from)
	}
	// As it waits now, to put back if the new store will not take it.
	was, found, err := src.FindQueued(ctx, m.ID, m.AccountID, []string{from})
	if err != nil || !found {
		return false, err
	}
	gone, err := drop.DropQueued(ctx, from, m)
	if err != nil || !gone {
		return false, err
	}
	in := m
	in.ShortCode = "" // a short code is the old vendor's
	in.NextAttemptAt = time.Time{}
	in.QueueItem = ""
	in.TriedVendors = withTried(in.TriedVendors, from)
	if _, err := dst.HandInQueued(ctx, in); err != nil {
		was.Vendor, was.QueueItem = from, ""
		if _, berr := src.HandInQueued(ctx, was); berr != nil {
			return false, fmt.Errorf("dal: message %s left %s and %s did not take it (%v); putting it back failed: %w", m.ID, from, m.Vendor, err, berr)
		}
		return false, err
	}
	return true, nil
}

// withTried is tried with vendor added once (the SQL move's tried_vendors).
func withTried(tried []string, vendor string) []string {
	for _, v := range tried {
		if v == vendor {
			return tried
		}
	}
	return append(append([]string(nil), tried...), vendor)
}

func (r *vendorStores) PeekMovable(ctx context.Context, vendor string, after int64, n int) ([]model.Message, int64, error) {
	s, err := r.storeFor(vendor)
	if err != nil {
		return nil, after, err
	}
	return s.PeekMovable(ctx, vendor, after, n)
}

// FindQueued looks in the store the vendors' messages are kept in first,
// then in the other one (when one of them is kept there, or it is open).
func (r *vendorStores) FindQueued(ctx context.Context, msgID string, accountID int64, vendors []string) (model.Message, bool, error) {
	first, second := r.home, r.otherIfOpen()
	if r.anyElsewhere(vendors) {
		o, err := r.otherStore()
		if err != nil {
			return r.home.FindQueued(ctx, msgID, accountID, vendors)
		}
		first, second = o, r.home
	}
	m, ok, err := first.FindQueued(ctx, msgID, accountID, vendors)
	if ok || second == nil {
		return m, ok, err
	}
	m2, ok2, err2 := second.FindQueued(ctx, msgID, accountID, vendors)
	if ok2 {
		return m2, true, nil
	}
	if err == nil {
		err = err2
	}
	return model.Message{}, false, err
}

// QueueDepths is both stores' figures, summed per vendor. The other store's
// are left out when it cannot be read.
func (r *vendorStores) QueueDepths(ctx context.Context) (map[string]store.VendorQueueStat, error) {
	out, err := r.home.QueueDepths(ctx)
	if err != nil {
		return out, err
	}
	o := r.otherIfOpen()
	if o == nil && len(*r.elsewhere.Load()) > 0 {
		o, _ = r.otherStore()
	}
	if o == nil {
		return out, nil
	}
	more, oerr := o.QueueDepths(ctx)
	if oerr != nil {
		return out, nil
	}
	return mergeDepths(out, more), nil
}

// mergeDepths adds b's figures to a's, vendor by vendor.
func mergeDepths(a, b map[string]store.VendorQueueStat) map[string]store.VendorQueueStat {
	if a == nil {
		a = map[string]store.VendorQueueStat{}
	}
	for v, s := range b {
		t := a[v]
		t.Depth += s.Depth
		t.Ready += s.Ready
		t.Held += s.Held
		t.Tried += s.Tried
		if s.OldestAgeSec > t.OldestAgeSec {
			t.OldestAgeSec = s.OldestAgeSec
		}
		t.Stale = t.Stale || s.Stale
		a[v] = t
	}
	return a
}

// QueuedForVendor counts both stores (a vendor is not deleted while any
// wait in either). The other store's error counts only for a vendor kept
// there.
func (r *vendorStores) QueuedForVendor(ctx context.Context, vendor string) (int64, error) {
	n, err := r.home.QueuedForVendor(ctx, vendor)
	if err != nil {
		return n, err
	}
	o, oerr := r.otherStore()
	if oerr != nil {
		if r.isElsewhere(vendor) {
			return n, oerr
		}
		return n, nil
	}
	m, oerr := o.QueuedForVendor(ctx, vendor)
	if oerr != nil && r.isElsewhere(vendor) {
		return n, oerr
	}
	return n + m, nil
}

func (r *vendorStores) SetQueueOwner(owner string) {
	r.mu.Lock()
	r.owner, r.ownerSet = owner, true
	o := r.other
	r.mu.Unlock()
	r.home.SetQueueOwner(owner)
	if o != nil {
		o.SetQueueOwner(owner)
	}
}

// Close stops the reads and closes both stores.
func (r *vendorStores) Close() error {
	r.stopOnce.Do(func() { close(r.stop) })
	err := r.home.Close()
	if o := r.otherIfOpen(); o != nil {
		if oerr := o.Close(); err == nil {
			err = oerr
		}
	}
	return err
}

// ---- the rest of the family: the install's store ----

func (r *vendorStores) EnqueueClientDLR(ctx context.Context, d model.ClientDLR) error {
	return r.home.EnqueueClientDLR(ctx, d)
}
func (r *vendorStores) EnqueueClientDLRBatch(ctx context.Context, ds []model.ClientDLR) error {
	return r.home.EnqueueClientDLRBatch(ctx, ds)
}
func (r *vendorStores) ClaimClientDLR(ctx context.Context, claims []model.DLRClaim, n int) ([]model.ClientDLR, error) {
	return r.home.ClaimClientDLR(ctx, claims, n)
}
func (r *vendorStores) ClaimClientDLRStale(ctx context.Context, claims []model.DLRClaim, minAgeSec, n int) ([]model.ClientDLR, error) {
	return r.home.ClaimClientDLRStale(ctx, claims, minAgeSec, n)
}
func (r *vendorStores) AckClientDLR(ctx context.Context, ids ...int64) error {
	return r.home.AckClientDLR(ctx, ids...)
}
func (r *vendorStores) RescheduleClientDLR(ctx context.Context, id int64, delay time.Duration) error {
	return r.home.RescheduleClientDLR(ctx, id, delay)
}
func (r *vendorStores) GiveUpClientDLR(ctx context.Context, id int64) error {
	return r.home.GiveUpClientDLR(ctx, id)
}
func (r *vendorStores) SweepGiveUpClientDLR(ctx context.Context, olderThan time.Duration) (int64, error) {
	return r.home.SweepGiveUpClientDLR(ctx, olderThan)
}
func (r *vendorStores) StageMO(ctx context.Context, m model.Message) error {
	return r.home.StageMO(ctx, m)
}
func (r *vendorStores) ClaimMO(ctx context.Context, claims []model.MOClaim, n int) ([]model.Message, error) {
	return r.home.ClaimMO(ctx, claims, n)
}
func (r *vendorStores) ClaimMOStale(ctx context.Context, claims []model.MOClaim, minAgeSec, n int) ([]model.Message, error) {
	return r.home.ClaimMOStale(ctx, claims, minAgeSec, n)
}
func (r *vendorStores) AckMO(ctx context.Context, msgIDs ...string) error {
	return r.home.AckMO(ctx, msgIDs...)
}
func (r *vendorStores) RescheduleMO(ctx context.Context, msgID string, delay time.Duration) error {
	return r.home.RescheduleMO(ctx, msgID, delay)
}
func (r *vendorStores) GiveUpMO(ctx context.Context, msgID string) error {
	return r.home.GiveUpMO(ctx, msgID)
}
func (r *vendorStores) SweepGiveUpMO(ctx context.Context, olderThan time.Duration) (int64, error) {
	return r.home.SweepGiveUpMO(ctx, olderThan)
}
func (r *vendorStores) SaveClientPartIDs(ctx context.Context, msgID string, partIDs []string) error {
	return r.home.SaveClientPartIDs(ctx, msgID, partIDs)
}
func (r *vendorStores) ClientPartIDs(ctx context.Context, msgID string) ([]string, error) {
	return r.home.ClientPartIDs(ctx, msgID)
}
func (r *vendorStores) ClientPartIDsMany(ctx context.Context, msgIDs []string) (map[string][]string, error) {
	return r.home.ClientPartIDsMany(ctx, msgIDs)
}
func (r *vendorStores) DropClientPartIDs(ctx context.Context, msgID string) error {
	return r.home.DropClientPartIDs(ctx, msgID)
}
func (r *vendorStores) FetchConcatGroup(ctx context.Context, vendor string, accountID int64,
	sender, dest string, ref, total int) ([]model.Message, error) {
	return r.home.FetchConcatGroup(ctx, vendor, accountID, sender, dest, ref, total)
}
func (r *vendorStores) PendingCounts(ctx context.Context) (dlr, mo store.VendorQueueStat, err error) {
	return r.home.PendingCounts(ctx)
}
func (r *vendorStores) PendingByAccount(ctx context.Context, kind string, limit int) (map[int64]store.VendorQueueStat, error) {
	return r.home.PendingByAccount(ctx, kind, limit)
}

// vendorStoresTx is the router over the Redis store: record tasks in the
// same step as the queue write, and the receipts and MO parked for other
// gateways (the install's store's). A vendor kept in Redis keeps the one
// step; a vendor kept in the SQL store is enqueued (or acked) there and its
// tasks put through Redis alone, in two steps, as a SQL install does them.
type vendorStoresTx struct {
	*vendorStores
	tx     txQueues
	strays strayQueues
}

func (r *vendorStoresTx) HandOverReceiptsOf(ctx context.Context, which func(owner string) bool, fn func(d model.ClientDLR) error) (int, error) {
	return r.strays.HandOverReceiptsOf(ctx, which, fn)
}

func (r *vendorStoresTx) HandOverMOOf(ctx context.Context, which func(owner string) bool, fn func(m model.Message) error) (int, error) {
	return r.strays.HandOverMOOf(ctx, which, fn)
}

func (r *vendorStoresTx) EnqueueWithRecords(ctx context.Context, m model.Message, p RecordPut) error {
	s, err := r.storeFor(m.Vendor)
	if err != nil {
		return err
	}
	if t, ok := s.(txQueues); ok {
		return t.EnqueueWithRecords(ctx, m, p)
	}
	if err := s.Enqueue(ctx, m); err != nil {
		return err
	}
	// Queued: the message is the client's now. A record not put is said,
	// as the two-step path says it (pipeline's acceptRecordFailed).
	if err := r.tx.AckWithRecords(ctx, m.Vendor, nil, p); err != nil {
		r.logf("[queues] message %s queued for %s, its record task not put: %v", m.ID, m.Vendor, err)
	}
	return nil
}

func (r *vendorStoresTx) AckWithRecords(ctx context.Context, vendor string, msgIDs []string, p RecordPut) error {
	if !r.isElsewhere(vendor) {
		return r.tx.AckWithRecords(ctx, vendor, msgIDs, p)
	}
	// The record first, then the ack (nothing on a store that removes what
	// it hands out), as a role always ran them.
	if err := r.tx.AckWithRecords(ctx, vendor, nil, p); err != nil {
		return err
	}
	// The tasks are put: an error now would have them put again. The ack
	// takes nothing off (the take did), so its error is not answered.
	_ = r.Ack(ctx, vendor, msgIDs...)
	return nil
}
