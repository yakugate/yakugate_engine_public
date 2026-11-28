package console

import (
	"bufio"
	"context"
	"fmt"
	"strings"

	"github.com/yakugate/yakugate/internal/provision"
)

// accountSenderMasters shows an account's senders with their master numbers
// and transaction types, and sets them (config/0181, Saleem 17 Nov 2026: a
// master number for each sender; config/0183, 18 Nov 2026: each sender is
// Transactional or Promotional). The rules are provision.SetSenderMaster
// and provision.SetSenderType, the Admin API's twins. Enter keeps a value;
// none clears a number.
func (p *Process) accountSenderMasters(ctx context.Context, sc *bufio.Scanner, d provision.AccountDetail) {
	for {
		rows, have, err := p.store.SenderMasters(ctx, d.ID)
		if err != nil {
			p.refusal(err)
			return
		}
		if !have {
			p.warnf("\n  This database has no master numbers per sender yet (config/0181): run the gateway's migrations first.\n")
			return
		}
		types, haveTypes, err := p.store.SenderTypes(ctx, d.ID)
		if err != nil {
			p.refusal(err)
			return
		}
		typeOf := map[string]string{}
		for _, t := range types {
			typeOf[t.Sender] = t.MsgType
		}
		// Each short code's own selling cards (config/0194).
		cards, haveCards, err := p.store.SenderCards(ctx, d.ID)
		if err != nil {
			p.refusal(err)
			return
		}
		cardsOf := map[string]provision.SenderCardView{}
		for _, c := range cards {
			cardsOf[c.Sender] = c
		}
		p.printf("\n  Short codes of account %q — your own number (billing or CRM) and the transaction type of each sender.\n", d.Username)
		p.printf("  The summaries and the money are split by both; a message keeps the type it was sent with.\n")
		if haveCards {
			p.printf("  A short code's own MT and MO cards price its messages first, whatever their type\n")
			p.printf("  (after a rule's card for it; before the plan vendor's, the rule's and the account's).\n")
		}
		p.printf("\n")
		if len(rows) == 0 {
			p.printf("   No senders are listed for it")
			if provision.AllowsAnySender(d.AllowedSenders) {
				p.printf(" (it may send with any sender: name the one you mean)")
			}
			p.printf(".\n")
		}
		cur := map[string]string{}
		for _, r := range rows {
			cur[r.Sender] = r.MasterNumber
			t := orDefault(typeOf[r.Sender], "transactional")
			p.printf("   %-20s %-14s %s\n", trim(r.Sender, 20), t, orDefault(r.MasterNumber, "no master number"))
			if c := cardsOf[r.Sender]; haveCards && (c.MT != 0 || c.MO != 0) {
				p.printf("   %-20s MT card %s · MO card %s\n", "", orDefault(c.MTName, "none"), orDefault(c.MOName, "none"))
			}
		}
		sender, ok := p.ask(sc, "\n  Sender to change (0 to go back)")
		if !ok || sender == "0" || sender == "" {
			return
		}
		was, known := cur[sender]
		prompt := "Master number (" + provision.MasterNumberNone + " to clear, Enter keeps it)"
		if known && was != "" {
			prompt += " [" + was + "]"
		}
		num, ok := p.ask(sc, prompt)
		if !ok || num == "0" {
			return
		}
		saved := false
		if num != "" && num != was {
			changed, err := p.store.SetSenderMaster(ctx, d.ID, sender, num, "console")
			if err != nil {
				p.refusal(err)
				continue
			}
			saved = saved || changed
		}
		if haveTypes {
			wasType := orDefault(typeOf[sender], "transactional")
			t, ok := p.ask(sc, "Transaction type: transactional or promotional (Enter keeps it) ["+wasType+"]")
			if !ok || t == "0" {
				return
			}
			if t != "" {
				changed, err := p.store.SetSenderType(ctx, d.ID, sender, t, "console")
				if err != nil {
					p.refusal(err)
					continue
				}
				saved = saved || changed
			}
		}
		if haveCards {
			c := cardsOf[sender]
			mt, ok := p.askCardID(sc, "MT selling card for it — its number (none to clear, Enter keeps it)", c.MT)
			if !ok {
				return
			}
			mo, ok := p.askCardID(sc, "MO selling card for it — its number (none to clear, Enter keeps it)", c.MO)
			if !ok {
				return
			}
			if mt != cardText(c.MT) || mo != cardText(c.MO) {
				changed, err := p.store.SetSenderCards(ctx, d.ID, sender, mt, mo, "console")
				if err != nil {
					p.refusal(err)
					continue
				}
				saved = saved || changed
			}
		}
		if !saved {
			p.printf("  Nothing changed.\n")
			continue
		}
		p.okf("  Saved. A running gateway uses it within 30 seconds.\n")
	}
}

// cardText is a card id as the console passes it on: "" for none.
func cardText(id int64) string {
	if id == 0 {
		return ""
	}
	return fmt.Sprint(id)
}

// askCardID asks for a card's number: Enter keeps was, none (or -) clears
// it. It answers the card as text ("" = none) for the store's rule
// (provision.CleanCardID); ok=false: the operator backed out (0).
func (p *Process) askCardID(sc *bufio.Scanner, prompt string, was int64) (string, bool) {
	if was != 0 {
		prompt += fmt.Sprintf(" [#%d]", was)
	}
	v, ok := p.ask(sc, prompt)
	if !ok || v == "0" {
		return "", false
	}
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "":
		return cardText(was), true
	case "none", "-":
		return "", true
	}
	return strings.TrimPrefix(strings.TrimSpace(v), "#"), true
}
