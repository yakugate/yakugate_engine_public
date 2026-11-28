package pullvendor

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/deployment"
	dlrsvc "github.com/yakugate/yakugate/internal/dlr"
	"github.com/yakugate/yakugate/internal/provision"
	"github.com/yakugate/yakugate/internal/queues"
)

// Loading the pull vendors placed on this deployment, every
// YAKU_VENDOR_RELOAD_SEC (30 s), as http-vendor loads its vendors.

// pullSettings are a pull vendor's settings in protocol_config.
type pullSettings struct {
	Store string `json:"pull_store"`
	Max   int    `json:"pull_max"`
}

// vendorOf builds one vendor from its row. installStore is where this
// install's queues are (database | redis).
func vendorOf(r dal.PullVendorRow, installStore string) pullVendor {
	v := pullVendor{id: r.ID, cid: r.CID}
	var ps pullSettings
	_ = json.Unmarshal([]byte(r.ProtocolConfig), &ps)
	v.max = pullMax(ps.Max)
	v.store = installStore
	if s, err := provision.CleanPullStore(ps.Store); err == nil && s != "" {
		v.store = s
	}
	deps, _ := deployment.Parse(r.Deployments)
	v.tps = deps.Rate(deployment.ID(), deployment.MT)
	v.sendsNoReceipts, v.receiptWaitHours = dlrsvc.ReceiptSettings(r.DLRConfig)
	v.ownIntermediate = r.OwnIntermediate != 0
	v.downAfter = time.Duration(r.DownAfterSec) * time.Second
	return v
}

// pullMax is pull_max as it applies: none = DefaultPullMax, a stored value
// past the cap (written by hand) = the cap.
func pullMax(n int) int {
	if m, err := provision.CleanPullMax(n); err == nil {
		return m
	}
	if n > provision.PullMaxCap {
		return provision.PullMaxCap
	}
	return provision.DefaultPullMax
}

// loadVendors reads the active pull vendors of this deployment. A read that
// fails keeps the vendors read last.
func (p *Process) loadVendors(ctx context.Context) {
	p.loadedAt = p.now()
	// Every routing rule's retries, for the refusals at the take.
	if err := p.retries.Load(ctx, p.engine().VendorSends, p.log.Printf); err != nil {
		p.log.Printf("routing rules' retries not read: %v — the ones read last apply", err)
	}
	if err := p.policies.Reload(ctx); err != nil {
		p.log.Printf("%v", err)
	}
	// The vendors' companies, for filing receipt facts (vendorgroup, NEWC-F6).
	if p.traffic != nil {
		if err := p.groups.Load(ctx, p.traffic.VendorCompanies()); err != nil {
			p.log.Printf("vendor companies for receipts: %v", err)
		}
	}
	if p.rows == nil {
		p.noRows.Do(func() {
			p.log.Printf("the config store's DAL does not read pull vendors (dal.PullVendorRows): no pull vendor is served")
		})
		return
	}
	got := map[string]pullVendor{}
	err := p.rows.PullVendors(ctx, deployment.ID(), func(r dal.PullVendorRow, err error) {
		if err != nil {
			return
		}
		got[strings.ToLower(r.CID)] = vendorOf(r, p.queuesStore)
	})
	if err != nil {
		p.log.Printf("load pull vendors: %v", err)
		return
	}
	modes := queues.SplitModes(ctx, p.engine().VendorSends)
	served := make(map[int64]bool, len(got))
	for k, v := range got {
		v.split = modes[v.cid]
		got[k] = v
		served[v.id] = true
	}
	p.setVendors(got)
	p.health.Keep(served)
}

// setVendors replaces the vendor set; a vendor seen for the first time is
// served from now (its "no fetch" clock starts here).
func (p *Process) setVendors(got map[string]pullVendor) {
	p.vmu.Lock()
	p.vendors = got
	p.vmu.Unlock()
	now := p.now()
	keep := make(map[string]bool, len(got))
	for _, v := range got {
		keep[v.cid] = true
		p.stats.serve(v.cid, now)
	}
	p.stats.keep(keep)
}

// vendor is the active pull vendor with this cid.
func (p *Process) vendor(cid string) (pullVendor, bool) {
	p.vmu.Lock()
	defer p.vmu.Unlock()
	v, ok := p.vendors[strings.ToLower(cid)]
	return v, ok
}

// vendorList is the active pull vendors, in no order.
func (p *Process) vendorList() []pullVendor {
	p.vmu.Lock()
	defer p.vmu.Unlock()
	out := make([]pullVendor, 0, len(p.vendors))
	for _, v := range p.vendors {
		out = append(out, v)
	}
	return out
}
