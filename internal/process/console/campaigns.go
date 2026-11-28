package console

import (
	"bufio"
	"context"

	"github.com/yakugate/yakugate/internal/provision"
)

// An account's Campaigns tab (bulk campaigns, Saleem 19 Nov 2026;
// config/0195): Accounts → an account → 8 Campaigns. One setting at a time,
// each shown with what it is now; the rules are provision's
// (CleanCampaignConfig, CleanOptOutCompany — the Admin API's
// services/campaignConfig.js, change together). "default" puts a setting
// back to its default.
func (p *Process) accountCampaigns(ctx context.Context, sc *bufio.Scanner, d provision.AccountDetail) {
	a, err := p.store.GetAccountCampaign(ctx, d.ID)
	if err != nil {
		p.refusal(err)
		return
	}
	if !a.Have {
		p.warnf("\n  This database has no campaign settings yet (config/0195): run the migrations first.\n")
		return
	}
	p.printf("\n  Campaigns of %q\n", d.Username)
	for _, f := range provision.CampaignFields() {
		p.printf("   %-34s %s\n", f.Label, provision.CampaignValue(a, f.Key))
	}
	p.editOneShowing(ctx, sc, provision.CampaignFields(), nil, func(key string) string {
		return provision.CampaignValue(a, key)
	}, func(key, val string) error {
		return p.store.SetCampaignSetting(ctx, d.ID, key, val)
	})
}
