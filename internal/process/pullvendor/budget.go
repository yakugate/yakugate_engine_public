package pullvendor

import (
	"github.com/yakugate/yakugate/internal/deployment"
)

// A pull vendor's rate on this deployment (its deployments[].mt_throughput),
// in SMS parts a second, as http-vendor's budget.go counts it: one Grant a
// fetch, asked one part a message; settled once the messages are taken
// (giveBack: the rest back, parts past the grant owed to the next fetch).

// budget is what a fetch was granted of a vendor's rate.
type budget struct {
	n   int    // parts granted
	key string // "" = nothing to give back to
}

// sendBudget is how many parts the vendor may be given now, at most max.
// A limit of 0 = no cap: max. What an earlier fetch owes is paid first.
func (p *Process) sendBudget(cid string, limit, max int) budget {
	if limit <= 0 || p.rate == nil {
		return budget{n: max}
	}
	key := budgetKey(cid)
	want := max + p.owed.Of(key)
	n := p.owed.Pay(key, p.rate.Grant(key, limit, want))
	if n > max {
		p.rate.Return(key, n-max)
		n = max
	}
	return budget{n: n, key: key}
}

// budgetKey names a vendor's rate bucket: this deployment's share of it (the
// key http-vendor uses, so one vendor's rate is one bucket).
func budgetKey(cid string) string {
	key := "vendor:" + cid
	if id := deployment.ID(); id != "" {
		key = "dep:" + id + "|" + key
	}
	return key
}

// giveBack settles a fetch's budget against the parts it gave: the unused
// part goes back, parts past the grant (a long message is given whole) are
// owed.
func (p *Process) giveBack(b budget, used int) {
	if b.key == "" {
		return
	}
	if used > b.n {
		p.owed.Add(b.key, used-b.n)
		return
	}
	if back := b.n - used; back > 0 {
		p.rate.Return(b.key, back)
	}
}
