package redis

import (
	"context"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The live credit counts of postpaid companies with a credit limit
// (dal.LiveCredit; bulk campaigns plan, Saleem 19 Nov 2026): one counter per
// company on the main Redis, cr:co:<company> = millionths of its currency
// counted, beside the live balances and on their client. The index cridx
// names the counters seeded from companies.credit_used_micro (as balidx does
// for the balances), so a counter Redis lost is seeded again on top, and the
// write-back reads the few there are.
//
// A counted message is ONE INCRBY. A give-back (a negative add) is one small
// script that never takes the count below 0 (a reset may come between a hold
// and its give-back).
//
// Remover: none needed — one small counter per company with a limit; a reset
// puts it to 0, it is never deleted while the company exists.

// CreditIndexKey is the set of seeded credit counters (company ids).
const CreditIndexKey = "cridx"

// CreditKey is a company's live credit count.
func CreditKey(company int64) string { return "cr:co:" + strconv.FormatInt(company, 10) }

// LiveCredit is dal.LiveCredit on one Redis (the main one).
type LiveCredit struct{ rc *redis.Client }

var _ dal.LiveCredit = (*LiveCredit)(nil)

// NewLiveCredit keeps the credit counts on rc.
func NewLiveCredit(rc *redis.Client) *LiveCredit {
	if rc == nil {
		return nil
	}
	return &LiveCredit{rc: rc}
}

func openLiveCredit(cfg config.Config) (dal.LiveCredit, error) {
	return NewLiveCredit(mainBillingClient(cfg)), nil
}

// creditBackSrc gives micro back (ARGV[1], negative) and never leaves the
// count below 0. Answers the count after.
const creditBackSrc = `
local v = redis.call('INCRBY', KEYS[1], ARGV[1])
if v < 0 then
  redis.call('SET', KEYS[1], 0)
  return 0
end
return v
`

var creditBackScript = redis.NewScript(creditBackSrc)

// creditSeedOnTopScript adds credit_used_micro (ARGV[1]) to a counter not
// yet on the index, and puts it there — once, whoever asks. Answers the
// count after.
var creditSeedOnTopScript = redis.NewScript(`
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then
  return tonumber(redis.call('GET', KEYS[1]) or '0')
end
redis.call('SADD', KEYS[2], ARGV[2])
return redis.call('INCRBY', KEYS[1], ARGV[1])
`)

// creditResetScript puts the count to 0 and on the index; answers what it
// was (0 when there was no counter).
var creditResetScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
redis.call('SET', KEYS[1], 0)
redis.call('SADD', KEYS[2], ARGV[1])
return tonumber(v or '0')
`)

// Add is one INCRBY (a give-back: creditBackScript).
func (l *LiveCredit) Add(ctx context.Context, company, micro int64) (int64, error) {
	if micro < 0 {
		return creditBackScript.Run(ctx, l.rc, []string{CreditKey(company)}, micro).Int64()
	}
	return l.rc.IncrBy(ctx, CreditKey(company), micro).Result()
}

// AddMany is one pipeline of Add.
func (l *LiveCredit) AddMany(ctx context.Context, adds []dal.Deduction) []dal.Deducted {
	out := make([]dal.Deducted, len(adds))
	if len(adds) == 0 {
		return out
	}
	pipe := l.rc.Pipeline()
	cmds := make([]redis.Cmder, len(adds))
	for i, a := range adds {
		if a.Units < 0 {
			cmds[i] = pipe.Eval(ctx, creditBackSrc, []string{CreditKey(a.Company)}, a.Units)
		} else {
			cmds[i] = pipe.IncrBy(ctx, CreditKey(a.Company), a.Units)
		}
	}
	_, _ = pipe.Exec(ctx)
	for i, c := range cmds {
		switch x := c.(type) {
		case *redis.IntCmd:
			out[i].Left, out[i].Err = x.Result()
		case *redis.Cmd:
			out[i].Left, out[i].Err = x.Int64()
		}
	}
	return out
}

// IsSeeded says the counter is on the index.
func (l *LiveCredit) IsSeeded(ctx context.Context, company int64) (bool, error) {
	return l.rc.SIsMember(ctx, CreditIndexKey, strconv.FormatInt(company, 10)).Result()
}

// SeedOnTop runs creditSeedOnTopScript.
func (l *LiveCredit) SeedOnTop(ctx context.Context, company, micro int64) (int64, error) {
	return creditSeedOnTopScript.Run(ctx, l.rc, []string{CreditKey(company), CreditIndexKey},
		micro, strconv.FormatInt(company, 10)).Int64()
}

// Used is the count as it stands.
func (l *LiveCredit) Used(ctx context.Context, company int64) (int64, bool, error) {
	v, err := l.rc.Get(ctx, CreditKey(company)).Int64()
	if err == redis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return v, true, nil
}

// Reset runs creditResetScript.
func (l *LiveCredit) Reset(ctx context.Context, company int64) (int64, error) {
	return creditResetScript.Run(ctx, l.rc, []string{CreditKey(company), CreditIndexKey},
		strconv.FormatInt(company, 10)).Int64()
}

// Seeded is every company on the index.
func (l *LiveCredit) Seeded(ctx context.Context) ([]int64, error) {
	ids, err := l.rc.SMembers(ctx, CreditIndexKey).Result()
	if err != nil {
		return nil, err
	}
	out := make([]int64, 0, len(ids))
	for _, s := range ids {
		if id, err := strconv.ParseInt(s, 10, 64); err == nil {
			out = append(out, id)
		}
	}
	return out, nil
}
