package redis

// Long messages' parts waiting to be sent again (dal/partresend.go), in the
// MAIN Redis, shared by every gateway, so a session of the vendor on another
// gateway can take a record a gateway that died left:
//
//	partresend:<vendor>      HASH  msg id -> record (JSON: owner, state)
//	partresend:<vendor>:at   ZSET  msg id scored by its claim time (unix ms)
//
// A claim is one Lua script: the ids whose claim time has passed get the new
// claim time and are returned with their records, so two sessions never take
// the same one.

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

func openPartResends(cfg config.Config) (dal.PartResends, error) {
	return NewPartResends(FromConfig(cfg).Client()), nil
}

// PartResends keeps the records in the main Redis.
type PartResends struct{ c *redis.Client }

var _ dal.PartResends = (*PartResends)(nil)

// NewPartResends keeps the records on c.
func NewPartResends(c *redis.Client) *PartResends { return &PartResends{c: c} }

func partResendKeys(vendorID int64) (hash, at string) {
	h := "partresend:" + strconv.FormatInt(vendorID, 10)
	return h, h + ":at"
}

// partResendRec is a record as the hash keeps it.
type partResendRec struct {
	Owner string `json:"owner"`
	State string `json:"state"`
}

func (s *PartResends) Save(ctx context.Context, r dal.PartResend) error {
	hash, at := partResendKeys(r.VendorID)
	body, err := json.Marshal(partResendRec{Owner: r.Owner, State: string(r.State)})
	if err != nil {
		return err
	}
	pipe := s.c.TxPipeline()
	pipe.HSet(ctx, hash, r.MsgID, body)
	pipe.ZAdd(ctx, at, redis.Z{Score: float64(r.ClaimUntil.UnixMilli()), Member: r.MsgID})
	_, err = pipe.Exec(ctx)
	return err
}

func (s *PartResends) Drop(ctx context.Context, vendorID int64, msgID string) error {
	hash, at := partResendKeys(vendorID)
	pipe := s.c.TxPipeline()
	pipe.HDel(ctx, hash, msgID)
	pipe.ZRem(ctx, at, msgID)
	_, err := pipe.Exec(ctx)
	return err
}

// partResendClaim: KEYS[1] hash, KEYS[2] zset; ARGV[1] now ms, ARGV[2] until
// ms, ARGV[3] n. Returns id, record, id, record, … An id with no record (its
// hash field gone) is taken out of the zset.
var partResendClaim = redis.NewScript(`
local ids = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
local out = {}
for _, id in ipairs(ids) do
  local rec = redis.call('HGET', KEYS[1], id)
  if rec then
    redis.call('ZADD', KEYS[2], ARGV[2], id)
    table.insert(out, id)
    table.insert(out, rec)
  else
    redis.call('ZREM', KEYS[2], id)
  end
end
return out`)

func (s *PartResends) Claim(ctx context.Context, vendorID int64, owner string, now, until time.Time, n int) ([]dal.PartResend, error) {
	if n <= 0 {
		return nil, nil
	}
	hash, at := partResendKeys(vendorID)
	got, err := partResendClaim.Run(ctx, s.c, []string{hash, at}, now.UnixMilli(), until.UnixMilli(), n).StringSlice()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}
	var out []dal.PartResend
	for i := 0; i+1 < len(got); i += 2 {
		var rec partResendRec
		if err := json.Unmarshal([]byte(got[i+1]), &rec); err != nil {
			return out, fmt.Errorf("part resend %s: %w", got[i], err)
		}
		// The record keeps its old owner until the new one saves it (fewest
		// calls); the claim time in the zset is what guards it.
		out = append(out, dal.PartResend{MsgID: got[i], VendorID: vendorID, Owner: owner, ClaimUntil: until, State: []byte(rec.State)})
	}
	return out, nil
}
