package redis

import (
	"context"

	"github.com/redis/go-redis/v9"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/platform/config"
)

// The numbers' copies in the main Redis, one hlr:<msisdn> key per number,
// kept by refdata.Syncer's 30 s delta sync from MySQL and by every live dip
// — moved here unchanged on 29 Oct 2026 (the DAL plan) from
// internal/hlr/redis.go. The 30 s memory in front of it stays in internal/hlr.

// openHLRCopies is the copies' opener: the main Redis (FromConfig).
func openHLRCopies(cfg config.Config) (dal.HLRCopies, error) {
	return NewHLRCopies(FromConfig(cfg).Client()), nil
}

// HLRCopies is dal.HLRCopies on one Redis client.
type HLRCopies struct{ c *redis.Client }

var _ dal.HLRCopies = (*HLRCopies)(nil)

// NewHLRCopies wraps a shared Redis client a role already has.
func NewHLRCopies(c *redis.Client) *HLRCopies { return &HLRCopies{c: c} }

// GetHLR reads one number's copy: one GET.
func (h *HLRCopies) GetHLR(ctx context.Context, msisdn string) ([]byte, bool, error) {
	raw, err := h.c.Get(ctx, "hlr:"+msisdn).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return raw, true, nil
}

// SetHLR writes one number's copy with no TTL (the synced records carry
// none): one SET, its answer not waited on beyond the call.
func (h *HLRCopies) SetHLR(ctx context.Context, msisdn string, raw []byte) {
	h.c.Set(ctx, "hlr:"+msisdn, raw, 0)
}

var _ dal.HLRCopiesMany = (*HLRCopies)(nil)

// GetHLRMany reads many numbers' copies in one round trip (MGET; a bulk
// prepare's batch, 20 Nov 2026): the numbers that have one.
func (h *HLRCopies) GetHLRMany(ctx context.Context, msisdns []string) (map[string][]byte, error) {
	out := map[string][]byte{}
	if len(msisdns) == 0 {
		return out, nil
	}
	keys := make([]string, len(msisdns))
	for i, n := range msisdns {
		keys[i] = "hlr:" + n
	}
	vals, err := h.c.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	for i, v := range vals {
		if s, ok := v.(string); ok {
			out[msisdns[i]] = []byte(s)
		}
	}
	return out, nil
}

// SetHLRMany writes many numbers' copies with no TTL in one round trip (a
// pipeline of SETs). Best effort, as SetHLR.
func (h *HLRCopies) SetHLRMany(ctx context.Context, copies map[string][]byte) {
	if len(copies) == 0 {
		return
	}
	pipe := h.c.Pipeline()
	for n, raw := range copies {
		pipe.Set(ctx, "hlr:"+n, raw, 0)
	}
	pipe.Exec(ctx)
}
