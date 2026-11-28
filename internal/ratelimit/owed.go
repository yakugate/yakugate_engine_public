package ratelimit

import "sync"

// Owed is the packets a sender put on the wire past the units it was granted
// (Saleem, 11 Nov 2026: "counting should be in packets everywhere"). Rates
// are taken off the queue in messages — what a message costs is known only
// once it is taken — and a long message is never held back halfway, so its
// extra parts can go out past the grant. They are owed to the rate, per
// bucket key, and paid first out of the next units the bucket grants: over
// any few seconds the packets sent stay at the limit.
//
// The zero value is ready to use. Safe for concurrent use.
type Owed struct {
	mu sync.Mutex
	m  map[string]int
}

// Add records n more packets sent past the grant of key.
func (o *Owed) Add(key string, n int) {
	if n < 1 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.m == nil {
		o.m = map[string]int{}
	}
	o.m[key] += n
}

// Of is what key owes now.
func (o *Owed) Of(key string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.m[key]
}

// AddUpTo records n more units owed by key, never letting what key owes go
// past most (12 Nov 2026: the receipts and MO a vendor sends us use its TPS,
// and a flood of them must stop our sends for a second, not for minutes
// after it). most < 1 = no cap.
func (o *Owed) AddUpTo(key string, n, most int) {
	if n < 1 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.m == nil {
		o.m = map[string]int{}
	}
	d := o.m[key] + n
	if most > 0 && d > most {
		d = most
	}
	o.m[key] = d
}

// Pay takes what key owes out of got, the units just granted, and returns
// what is left to spend.
func (o *Owed) Pay(key string, got int) int {
	if got < 1 {
		return got
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	d := o.m[key]
	if d == 0 {
		return got
	}
	pay := min(d, got)
	if d -= pay; d == 0 {
		delete(o.m, key)
	} else {
		o.m[key] = d
	}
	return got - pay
}

// Packets is how many packets m-like messages cost on the wire: a part
// already split (concatTotal > 1, one row a part) is one; a whole message is
// its segments, at least one.
func Packets(segments, concatTotal int) int {
	if concatTotal > 1 || segments < 1 {
		return 1
	}
	return segments
}
