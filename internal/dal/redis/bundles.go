package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The SMS bundles' live counters (dal.LiveBundles, 18 Nov 2026): one per
// bundle on the main Redis, bdl:<id> = the units left, beside the live
// balances and on their client (mainBillingClient), and the index of the
// counters seeded from the config store, bdlidx — as balidx is for the
// balances. The counter is the live truth while the bundle is usable; the
// DB worker books the units into bundles.units_used from the billing queue.
//
// A use is ONE script (bundleTakeScript): it takes what is there, up to what
// was asked, and never makes a counter or takes it below zero. The ruling
// asked for a DECRBY, given back with INCRBY when it went below zero; the
// script does the same in one step, so no other gateway ever sees a counter
// below zero (and turns a message to pay-as-you-go for units that were
// there), and a counter Redis lost is never made from nothing by a DECRBY.
//
// Remover: the bundle sweep (billing.Bundles.Sweep) ends a counter when its
// bundle expires or is cancelled (End: GETDEL), and drops any counter on the
// index whose bundle is no longer usable.

// BundleIndexKey is the set of seeded bundle counters (their ids).
const BundleIndexKey = "bdlidx"

// BundleKey is a bundle's live counter.
func BundleKey(id int64) string { return "bdl:" + strconv.FormatInt(id, 10) }

// LiveBundles is dal.LiveBundles on one Redis (the main one).
type LiveBundles struct{ rc *redis.Client }

var _ dal.LiveBundles = (*LiveBundles)(nil)

// NewLiveBundles keeps the bundles' counters on rc.
func NewLiveBundles(rc *redis.Client) *LiveBundles {
	if rc == nil {
		return nil
	}
	return &LiveBundles{rc: rc}
}

func openLiveBundles(cfg config.Config) (dal.LiveBundles, error) {
	return NewLiveBundles(mainBillingClient(cfg)), nil
}

// bundleTakeScript: {-2} = no counter (seed it); else {taken, left}.
var bundleTakeScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if not v then return {-2, 0} end
v = tonumber(v)
local n = tonumber(ARGV[1])
if v <= 0 or n <= 0 then return {0, v} end
if n > v then n = v end
return {n, redis.call('DECRBY', KEYS[1], n)}
`)

// bundleGiveScript gives ARGV[1] back to a counter that is there (1), and
// leaves a missing one alone (0).
var bundleGiveScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('INCRBY', KEYS[1], ARGV[1])
  return 1
end
return 0
`)

// bundleSeedScript makes the counter at ARGV[1] when it is not there and
// names it on the index (ARGV[2] = the id); answers the counter.
var bundleSeedScript = redis.NewScript(`
redis.call('SET', KEYS[1], ARGV[1], 'NX')
redis.call('SADD', KEYS[2], ARGV[2])
return tonumber(redis.call('GET', KEYS[1]))
`)

// bundleCreditScript: as creditScript is for a balance — a counter that is
// there is the live truth and gets the change; one that is not is made at
// the new figure. Run under the bundle's row lock, before the commit.
var bundleCreditScript = redis.NewScript(`
redis.call('SADD', KEYS[2], ARGV[3])
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.call('INCRBY', KEYS[1], ARGV[1])
end
redis.call('SET', KEYS[1], ARGV[2])
return tonumber(ARGV[2])
`)

// bundleEndScript removes a counter and its index entry: {1, left} or {0}.
var bundleEndScript = redis.NewScript(`
redis.call('SREM', KEYS[2], ARGV[1])
local v = redis.call('GET', KEYS[1])
if not v then return {0, 0} end
redis.call('DEL', KEYS[1])
return {1, tonumber(v)}
`)

// balanceDebitScript takes a bundle's price from a company's live balance
// only when it covers it: {1, left} taken, {0, balance} short. A counter that
// is not there is made from the balance of record (ARGV[2]) less the price.
// The balance index names it either way (seeded from the record).
var balanceDebitScript = redis.NewScript(`
local units = tonumber(ARGV[1])
local v = redis.call('GET', KEYS[1])
if v then
  v = tonumber(v)
  if v < units then return {0, v} end
  redis.call('SADD', KEYS[2], KEYS[1])
  return {1, redis.call('DECRBY', KEYS[1], units)}
end
local before = tonumber(ARGV[2])
if before < units then return {0, before} end
redis.call('SET', KEYS[1], before - units)
redis.call('SADD', KEYS[2], KEYS[1])
return {1, before - units}
`)

func (l *LiveBundles) Take(ctx context.Context, id, n int64) (int64, int64, bool, error) {
	r, err := bundleTakeScript.Run(ctx, l.rc, []string{BundleKey(id)}, n).Int64Slice()
	if err != nil {
		return 0, 0, false, err
	}
	if len(r) != 2 {
		return 0, 0, false, fmt.Errorf("bundle take: unexpected answer %v", r)
	}
	if r[0] == -2 {
		return 0, 0, false, nil
	}
	return r[0], r[1], true, nil
}

func (l *LiveBundles) Give(ctx context.Context, id, n int64) (bool, error) {
	done, err := bundleGiveScript.Run(ctx, l.rc, []string{BundleKey(id)}, n).Int()
	return done == 1, err
}

func (l *LiveBundles) Seed(ctx context.Context, id, left int64) (int64, error) {
	return bundleSeedScript.Run(ctx, l.rc, []string{BundleKey(id), BundleIndexKey}, left, id).Int64()
}

func (l *LiveBundles) Credit(ctx context.Context, id, delta, newLeft int64) error {
	return bundleCreditScript.Run(ctx, l.rc, []string{BundleKey(id), BundleIndexKey}, delta, newLeft, id).Err()
}

func (l *LiveBundles) End(ctx context.Context, id int64) (int64, bool, error) {
	r, err := bundleEndScript.Run(ctx, l.rc, []string{BundleKey(id), BundleIndexKey}, id).Int64Slice()
	if err != nil {
		return 0, false, err
	}
	if len(r) != 2 || r[0] != 1 {
		return 0, false, nil
	}
	return r[1], true, nil
}

func (l *LiveBundles) Lefts(ctx context.Context, ids []int64) (map[int64]int64, error) {
	out := map[int64]int64{}
	for from := 0; from < len(ids); from += 500 {
		part := ids[from:min(from+500, len(ids))]
		keys := make([]string, len(part))
		for i, id := range part {
			keys[i] = BundleKey(id)
		}
		vals, err := l.rc.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, err
		}
		for i, v := range vals {
			s, ok := v.(string)
			if !ok {
				continue
			}
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				out[part[i]] = n
			}
		}
	}
	return out, nil
}

func (l *LiveBundles) Seeded(ctx context.Context) ([]int64, error) {
	ms, err := l.rc.SMembers(ctx, BundleIndexKey).Result()
	if err != nil {
		return nil, err
	}
	out := make([]int64, 0, len(ms))
	for _, m := range ms {
		if id, err := strconv.ParseInt(strings.TrimSpace(m), 10, 64); err == nil {
			out = append(out, id)
		}
	}
	return out, nil
}

func (l *LiveBundles) Drop(ctx context.Context, id int64) error {
	pipe := l.rc.TxPipeline()
	pipe.Del(ctx, BundleKey(id))
	pipe.SRem(ctx, BundleIndexKey, strconv.FormatInt(id, 10))
	_, err := pipe.Exec(ctx)
	return err
}

func (l *LiveBundles) DebitBalance(ctx context.Context, company, units, before int64) (bool, int64, error) {
	if company == 0 {
		return false, 0, fmt.Errorf("a live balance debit needs a company")
	}
	r, err := balanceDebitScript.Run(ctx, l.rc, []string{BalanceKey(0, company), BalanceIndexKey}, units, before).Int64Slice()
	if err != nil {
		return false, 0, err
	}
	if len(r) != 2 {
		return false, 0, fmt.Errorf("balance debit: unexpected answer %v", r)
	}
	return r[0] == 1, r[1], nil
}

func (l *LiveBundles) CreditBalance(ctx context.Context, company, units int64) error {
	return l.rc.IncrBy(ctx, BalanceKey(0, company), units).Err()
}

func (l *LiveBundles) Unsent(err error) bool { return unsent(err) }
