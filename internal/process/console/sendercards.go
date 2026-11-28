package console

import (
	"bufio"
	"context"

	"github.com/yakugate/yakugate/internal/provision"
)

// Cards per short code (config/0194, Saleem 19 Nov 2026). An account's
// short codes are on its Short codes screen (sendermasters.go); here are a
// rule's (a selling card per short code of its account, of the rule's
// direction) and a vendor's (an MT and an MO buying card per short code of
// its own). The rules are provision's, the Admin API's twins.

// ruleSenderCards shows a rule's cards per short code and sets them.
func (p *Process) ruleSenderCards(ctx context.Context, sc *bufio.Scanner, routeID int64) {
	for {
		rows, direction, have, err := p.store.RouteSenderCards(ctx, routeID)
		if err != nil {
			p.refusal(err)
			return
		}
		if !have {
			p.warnf("\n  This database has no cards per short code yet (config/0194): run the gateway's migrations first.\n")
			return
		}
		p.printf("\n  Cards per short code of rule #%d — a %s selling card for a short code of its account.\n", routeID, direction)
		p.printf("  It prices this rule's messages of that short code first, whatever their type\n")
		p.printf("  (then the account's card for the short code, the plan vendor's, the rule's, the account's).\n\n")
		if len(rows) == 0 {
			p.printf("   The account has no short codes listed (an account that may send with any sender: name the one you mean).\n")
		}
		cur := map[string]int64{}
		for _, r := range rows {
			cur[r.Sender] = r.Card
			p.printf("   %-20s %s\n", trim(r.Sender, 20), orDefault(r.CardName, "no card"))
		}
		sender, ok := p.ask(sc, "\n  Short code to change (0 to go back)")
		if !ok || sender == "0" || sender == "" {
			return
		}
		card, ok := p.askCardID(sc, direction+" selling card for it — its number (none to clear, Enter keeps it)", cur[sender])
		if !ok {
			return
		}
		changed, err := p.store.SetRouteSenderCard(ctx, routeID, sender, card, "console")
		if err != nil {
			p.refusal(err)
			continue
		}
		if !changed {
			p.printf("  Nothing changed.\n")
			continue
		}
		p.okf("  Saved. A running gateway uses it within 30 seconds.\n")
	}
}

// vendorSenderCards shows a vendor's buying cards per short code and sets
// them.
func (p *Process) vendorSenderCards(ctx context.Context, sc *bufio.Scanner, d provision.VendorDetail) {
	for {
		rows, have, err := p.store.VendorSenderCards(ctx, d.ID)
		if err != nil {
			p.refusal(err)
			return
		}
		if !have {
			p.warnf("\n  This database has no cards per short code yet (config/0194): run the gateway's migrations first.\n")
			return
		}
		p.printf("\n  Buying cards per short code of vendor %q — what it charges for a message sent\n", d.CID)
		p.printf("  with one of its short codes (an MO: arriving on it). After a rule's own card for the\n")
		p.printf("  short code, before the rule's and the vendor's other buy cards.\n\n")
		if len(rows) == 0 {
			p.printf("   It has no short codes: set them first (Change a setting → short codes).\n")
			return
		}
		cur := map[string]provision.SenderCardView{}
		for _, r := range rows {
			cur[r.Sender] = r
			p.printf("   %-16s MT %s · MO %s\n", trim(r.Sender, 16), orDefault(r.MTName, "none"), orDefault(r.MOName, "none"))
		}
		sender, ok := p.ask(sc, "\n  Short code to change (0 to go back)")
		if !ok || sender == "0" || sender == "" {
			return
		}
		c := cur[sender]
		mt, ok := p.askCardID(sc, "MT buying card for it — its number (none to clear, Enter keeps it)", c.MT)
		if !ok {
			return
		}
		mo, ok := p.askCardID(sc, "MO buying card for it — its number (none to clear, Enter keeps it)", c.MO)
		if !ok {
			return
		}
		changed, err := p.store.SetVendorSenderCards(ctx, d.ID, sender, mt, mo, "console")
		if err != nil {
			p.refusal(err)
			continue
		}
		if !changed {
			p.printf("  Nothing changed.\n")
			continue
		}
		p.okf("  Saved. A running gateway uses it within 30 seconds.\n")
	}
}
