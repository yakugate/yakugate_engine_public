package hlr

import (
	"context"
	"encoding/json"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// Many numbers read at once (20 Nov 2026, Saleem: "why does processing take
// so long?"): a bulk campaign's prepare looked each number up on its own, a
// query (or a Redis GET) a row. Now it reads a batch's numbers in one go
// (Service.LookupMany) and hands the answers to the dry run (Service.With),
// which reads them as it read the store: a number the batch read did not
// answer is looked up on its own, as before. Every answer is the one the
// store's own Lookup gives for that number.

// Answer is one number's lookup: its entry, and whether it was found.
type Answer struct {
	Entry Entry
	Found bool
}

// ManyStore is a Store that can look up many numbers at once. It answers
// every number it could read (found or not); a number left out (the read
// failed for it) is looked up on its own by the caller.
type ManyStore interface {
	LookupMany(ctx context.Context, msisdns []string) (map[string]Answer, error)
}

// LookupMany looks up many numbers at once, when the store can (nil when it
// cannot, or the read failed: the numbers are then looked up one by one).
func (s *Service) LookupMany(ctx context.Context, msisdns []string) map[string]Answer {
	if s == nil || len(msisdns) == 0 {
		return nil
	}
	m, ok := s.store.(ManyStore)
	if !ok {
		return nil
	}
	a, err := m.LookupMany(ctx, uniq(msisdns))
	if err != nil {
		return nil
	}
	return a
}

// With is the service with answers read before (LookupMany): a number among
// them is answered from them, any other from the store.
func (s *Service) With(answers map[string]Answer) *Service {
	if s == nil || len(answers) == 0 {
		return s
	}
	return &Service{store: prefetched{a: answers, base: s.store}}
}

type prefetched struct {
	a    map[string]Answer
	base Store
}

func (p prefetched) Lookup(msisdn string) (Entry, bool) {
	if a, ok := p.a[msisdn]; ok {
		return a.Entry, a.Found
	}
	return p.base.Lookup(msisdn)
}

// LookupMany reads the numbers from their shards, one query a shard.
func (s shards) LookupMany(ctx context.Context, msisdns []string) (map[string]Answer, error) {
	rows, err := s.s.LookupMany(ctx, msisdns)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Answer, len(msisdns))
	for _, n := range msisdns {
		if r, ok := rows[n]; ok {
			out[n] = Answer{Entry: entryOf(r), Found: true}
		} else {
			out[n] = Answer{}
		}
	}
	return out, nil
}

// dbManyTimeout bounds the database read of a batch's numbers Redis lacks
// (Lookup's dbTimeout is for one number): past it those numbers are looked
// up one by one.
const dbManyTimeout = 5 * time.Second

// LookupMany is Lookup for many numbers: the ones in memory from it, the
// others by one MGET, the ones Redis lacks from the database in one read
// (put back in Redis by one pipeline), each kept in memory as Lookup keeps
// it. Numbers Redis or the database could not be asked about are left out
// (looked up one by one). Copies that cannot be read many at a time (a
// test's) answer nothing.
func (s *RedisStore) LookupMany(ctx context.Context, msisdns []string) (map[string]Answer, error) {
	many, ok := s.c.(dal.HLRCopiesMany)
	if !ok {
		return nil, nil
	}
	now := time.Now()
	out := make(map[string]Answer, len(msisdns))
	var ask []string
	s.mu.Lock()
	for _, n := range msisdns {
		if m, ok := s.mem[n]; ok && now.Before(m.until) {
			out[n] = Answer{Entry: m.e, Found: m.found}
			continue
		}
		ask = append(ask, n)
	}
	s.mu.Unlock()
	if len(ask) == 0 {
		return out, nil
	}
	c, cancel := context.WithTimeout(ctx, lookupTimeout)
	got, err := many.GetHLRMany(c, ask)
	cancel()
	if err != nil {
		return out, nil // Redis did not answer: these are looked up one by one
	}
	var missing []string
	for _, n := range ask {
		raw, found := got[n]
		if !found {
			missing = append(missing, n)
			continue
		}
		var e Entry
		if json.Unmarshal(raw, &e) != nil || e.Deleted {
			s.keep(n, Entry{}, false, now)
			out[n] = Answer{}
			continue
		}
		s.keep(n, e, true, now)
		out[n] = Answer{Entry: e, Found: true}
	}
	if len(missing) == 0 {
		return out, nil
	}
	if s.db == nil {
		for _, n := range missing {
			s.keep(n, Entry{}, false, now)
			out[n] = Answer{}
		}
		return out, nil
	}
	dbm, ok := s.db.(ManyStore)
	if !ok {
		return out, nil
	}
	c, cancel = context.WithTimeout(ctx, dbManyTimeout)
	ans, err := dbm.LookupMany(c, missing)
	cancel()
	if err != nil {
		return out, nil
	}
	back := map[string][]byte{}
	for _, n := range missing {
		a, read := ans[n]
		if !read {
			continue // not answered: looked up on its own
		}
		if a.Found && !a.Entry.Deleted {
			e := a.Entry
			e.MSISDN = n
			s.keep(n, e, true, now)
			out[n] = Answer{Entry: e, Found: true}
			if b, err := json.Marshal(e); err == nil {
				back[n] = b
			}
			continue
		}
		s.keep(n, Entry{}, false, now)
		out[n] = Answer{}
	}
	c, cancel = context.WithTimeout(ctx, lookupTimeout)
	many.SetHLRMany(c, back)
	cancel()
	return out, nil
}

// uniq is the numbers each once, in their first order.
func uniq(ns []string) []string {
	seen := make(map[string]bool, len(ns))
	out := make([]string, 0, len(ns))
	for _, n := range ns {
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}
