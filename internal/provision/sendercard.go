package provision

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/sendplan"
)

// Selling cards per short code (config/0194, Saleem 19 Nov 2026).
// [SCOPE P14-ACCT]
//
// A price for one short code is no longer a rate-card setting (the rate
// rows' match_sender, config/0186, is retired: ValidateRate refuses it).
// Instead each short code of an account may have its own cards — an MT
// selling card and an MO selling card (sender_rate_cards) — and each short
// code of a routing rule a selling card of the rule's direction
// (route_sender_rate_cards; an MO's short code is its destination). The card
// that prices a message, first that prices it:
//
//	MT: the rule's card for the message's short code, the account's MT card
//	    for it, the plan vendor's, the rule's, the account's default (each
//	    Promotional or not by the message's type), none.
//	MO: the MO rule's card for the short code, the account's MO card for it,
//	    then the MO order as before.
//
// A short code's card prices the message whatever its transaction type.
//
// ONE RULE AT BOTH DOORS: the Admin API's twin is
// p13-backend/src/services/senderCards.js (cleanSenderCards). Both read
// sqa/e2e/shared/sender-card-vectors.json. Change together.

// The fields a refusal of CleanSenderCard / CleanRouteSenderCard names.
const (
	SCFieldMT   SenderMasterField = "mt_rate_card_id"
	SCFieldMO   SenderMasterField = "mo_rate_card_id"
	SCFieldCard SenderMasterField = "rate_card_id"
)

// MaxCardID is the largest card id a door takes (the Admin API's bound).
const MaxCardID = 4294967294

// CleanCardID reads one card id as a door is given it: a whole number 1 to
// MaxCardID (a JSON number, or its digits as text, spaces around ignored),
// or none — nil, "" (or only spaces), which is 0. Anything else is refused
// (0, negatives, fractions, words, signs, true/false).
func CleanCardID(v any) (int64, error) {
	bad := func() (int64, error) {
		return 0, refusef("%v is not a rate card: give the card's number, or leave it empty for none", v)
	}
	switch x := v.(type) {
	case nil:
		return 0, nil
	case string:
		t := strings.TrimSpace(x)
		if t == "" {
			return 0, nil
		}
		for _, r := range t {
			if r < '0' || r > '9' {
				return bad()
			}
		}
		n, err := strconv.ParseInt(t, 10, 64)
		if err != nil || n <= 0 || n > MaxCardID {
			return bad()
		}
		return n, nil
	case float64:
		if x <= 0 || x != math.Trunc(x) || x > MaxCardID {
			return bad()
		}
		return int64(x), nil
	case int:
		if x <= 0 || int64(x) > MaxCardID {
			return bad()
		}
		return int64(x), nil
	case int64:
		if x <= 0 || x > MaxCardID {
			return bad()
		}
		return x, nil
	}
	return bad()
}

// SenderCard is one short code of an account and its selling cards (0 =
// none).
type SenderCard struct {
	Sender string
	MT, MO int64
}

// CleanSenderCard judges one short code's cards on an account, with no
// database: senders and anySender as for CleanSenderMaster, whose sender
// rule it shares (trimmed, 1–32 characters, never "*", one of the account's
// short codes exactly, or for an account that allows every sender any sender
// the gateway accepts); each card by CleanCardID (none = 0). The sender is
// judged first, then the MT card, then the MO card.
func CleanSenderCard(senders []string, anySender bool, sender string, mt, mo any) (SenderCard, error) {
	s, err := cleanAccountSender(senders, anySender, sender, "a card")
	if err != nil {
		return SenderCard{}, err
	}
	m, err := CleanCardID(mt)
	if err != nil {
		return SenderCard{}, SenderMasterRefusal{Field: SCFieldMT, Err: err}
	}
	o, err := CleanCardID(mo)
	if err != nil {
		return SenderCard{}, SenderMasterRefusal{Field: SCFieldMO, Err: err}
	}
	return SenderCard{Sender: s, MT: m, MO: o}, nil
}

// SenderCardItem is one item of a list of short codes' cards as a door is
// given it.
type SenderCardItem struct {
	Sender string
	MT, MO any
}

// CleanSenderCards judges a list of short codes' cards: each by
// CleanSenderCard, and one item per sender (a second item for a sender is
// refused, naming its sender). index is the item a refusal is about (-1 =
// none).
func CleanSenderCards(senders []string, anySender bool, items []SenderCardItem) (out []SenderCard, index int, err error) {
	seen := map[string]bool{}
	for i, it := range items {
		c, err := CleanSenderCard(senders, anySender, it.Sender, it.MT, it.MO)
		if err != nil {
			return nil, i, err
		}
		if seen[c.Sender] {
			return nil, i, SenderMasterRefusal{Field: SMFieldSender, Err: refusef("%q is given twice: one item per short code", c.Sender)}
		}
		seen[c.Sender] = true
		out = append(out, c)
	}
	return out, -1, nil
}

// RouteSenderCardItem is one item of a rule's list of short codes' cards as
// a door is given it.
type RouteSenderCardItem struct {
	Sender string
	Card   any
}

// CleanRouteSenderCards judges a rule's list (CleanRouteSenderCard each, one
// item per sender); index is the item a refusal is about (-1 = none).
func CleanRouteSenderCards(senders []string, anySender bool, items []RouteSenderCardItem) (out []SenderCard, index int, err error) {
	seen := map[string]bool{}
	for i, it := range items {
		sender, card, err := CleanRouteSenderCard(senders, anySender, it.Sender, it.Card)
		if err != nil {
			return nil, i, err
		}
		if seen[sender] {
			return nil, i, SenderMasterRefusal{Field: SMFieldSender, Err: refusef("%q is given twice: one item per short code", sender)}
		}
		seen[sender] = true
		out = append(out, SenderCard{Sender: sender, MT: card})
	}
	return out, -1, nil
}

// CleanRouteSenderCard is CleanSenderCard for a routing rule: the senders are
// the rule's account's short codes; one card (rate_card_id), of the rule's
// direction (checked against the store by the caller).
func CleanRouteSenderCard(senders []string, anySender bool, sender string, card any) (string, int64, error) {
	s, err := cleanAccountSender(senders, anySender, sender, "a card")
	if err != nil {
		return "", 0, err
	}
	c, err := CleanCardID(card)
	if err != nil {
		return "", 0, SenderMasterRefusal{Field: SCFieldCard, Err: err}
	}
	return s, c, nil
}

// assertShortCodeCard is the database's part of the rule: the card is a SELL
// card for traffic (its type, when it has one), not switched off, and of the
// account's own company (assertSellCardCompany). field names it in a refusal.
func (s Store) assertShortCodeCard(ctx context.Context, cardID, accountID int64, traffic string, field SenderMasterField) error {
	if cardID == 0 {
		return nil
	}
	refuse := func(format string, a ...any) error {
		return SenderMasterRefusal{Field: field, Err: refusef(format, a...)}
	}
	c, err := s.DB.RateCardState(ctx, cardID)
	if err == dal.ErrNoRows {
		return refuse("there is no rate card #%d", cardID)
	}
	if err != nil {
		return fmt.Errorf("read rate card %d: %w", cardID, err)
	}
	if !strings.EqualFold(c.Kind, "sell") {
		return refuse("card #%d %q is a %s card: a short code is charged by a sell card", cardID, c.Name, c.Kind)
	}
	if c.Type != "" && !strings.EqualFold(c.Type, traffic) {
		return refuse("card #%d %q prices %s traffic, not %s", cardID, c.Name, strings.ToUpper(c.Type), traffic)
	}
	if c.Disabled {
		return refuse("card #%d %q is switched off: it prices nothing", cardID, c.Name)
	}
	if err := s.assertSellCardCompany(ctx, cardID, accountID); err != nil {
		return SenderMasterRefusal{Field: field, Err: err}
	}
	return nil
}

// cardName is a card's name for a screen ("" when it cannot be read).
func (s Store) cardName(ctx context.Context, id int64) string {
	if id == 0 {
		return ""
	}
	c, err := s.DB.RateCardState(ctx, id)
	if err != nil {
		return fmt.Sprintf("#%d — missing", id)
	}
	if c.Disabled {
		return fmt.Sprintf("#%d %s (switched off)", id, c.Name)
	}
	return fmt.Sprintf("#%d %s", id, c.Name)
}

// SenderCardView is one short code of an account with its cards, as a
// screen shows it (0 / "" = none).
type SenderCardView struct {
	Sender         string
	MT, MO         int64
	MTName, MOName string
	UpdatedBy      string
}

// senderCardRows are the stored rows; haveTable false (and no error) on a
// store without config/0194.
func (s Store) senderCardRows(ctx context.Context, accountID int64) ([]dal.SenderCardRow, bool, error) {
	rows, err := s.DB.SenderCardRows(ctx, accountID)
	if err != nil {
		var re dal.RowsError
		if errors.As(err, &re) {
			return nil, false, re.Err
		}
		if s.DB.MissingTable(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read account %d's cards per short code: %w", accountID, err)
	}
	return rows, true, nil
}

// SenderCards are an account's short codes with their cards: every short
// code of the account (none where it has no row), then any short code with a
// row that is not in its lists (an account that allows every sender).
// haveTable is false on a store older than config/0194.
func (s Store) SenderCards(ctx context.Context, accountID int64) (rows []SenderCardView, haveTable bool, err error) {
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	senders, _, err := s.accountSenders(ctx, d)
	if err != nil {
		return nil, false, err
	}
	stored, haveTable, err := s.senderCardRows(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	by := map[string]dal.SenderCardRow{}
	for _, r := range stored {
		by[r.Sender] = r
	}
	view := func(v string, r dal.SenderCardRow) SenderCardView {
		return SenderCardView{Sender: v, MT: r.MT, MO: r.MO, MTName: s.cardName(ctx, r.MT), MOName: s.cardName(ctx, r.MO), UpdatedBy: r.UpdatedBy}
	}
	for _, v := range senders {
		rows = append(rows, view(v, by[v]))
		delete(by, v)
	}
	var rest []string
	for v := range by {
		rest = append(rest, v)
	}
	sort.Strings(rest)
	for _, v := range rest {
		rows = append(rows, view(v, by[v]))
	}
	return rows, haveTable, nil
}

// SetSenderCards sets the MT and MO cards of one short code of an account
// (each a card id, or none: nil / "" — the console passes text), by
// CleanSenderCard and the database's checks, and audits it as the Admin API
// does (accounts.sender_masters, the one list of short codes). A short code
// left with no card loses its row. by is who did it (the console:
// "console"). changed=false: it was so already.
func (s Store) SetSenderCards(ctx context.Context, accountID int64, sender string, mt, mo any, by string) (changed bool, err error) {
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return false, err
	}
	senders, anySender, err := s.accountSenders(ctx, d)
	if err != nil {
		return false, err
	}
	want, err := CleanSenderCard(senders, anySender, sender, mt, mo)
	if err != nil {
		return false, err
	}
	if err := s.assertShortCodeCard(ctx, want.MT, accountID, "MT", SCFieldMT); err != nil {
		return false, err
	}
	if err := s.assertShortCodeCard(ctx, want.MO, accountID, "MO", SCFieldMO); err != nil {
		return false, err
	}
	stored, have, err := s.senderCardRows(ctx, accountID)
	if err != nil {
		return false, err
	}
	if !have {
		return false, refusef("this database has no cards per short code yet (config/0194): run the gateway's migrations first")
	}
	var was SenderCard
	was.Sender = want.Sender
	for _, r := range stored {
		if r.Sender == want.Sender {
			was.MT, was.MO = r.MT, r.MO
		}
	}
	if was == want {
		return false, nil
	}
	if want.MT == 0 && want.MO == 0 {
		if _, err := s.DB.DeleteSenderCards(ctx, accountID, []string{want.Sender}); err != nil {
			return false, fmt.Errorf("clear %q's cards: %w", want.Sender, err)
		}
	} else if err := s.DB.PutSenderCards(ctx, accountID, want.Sender, want.MT, want.MO, by); err != nil {
		return false, fmt.Errorf("set %q's cards: %w", want.Sender, err)
	}
	return true, s.audit(ctx, s.senderCardAudit(d, was, want))
}

func (s Store) senderCardAudit(d AccountDetail, was, now SenderCard) auditEntry {
	company := d.Company
	if d.CompanyID == 0 {
		company = ""
	}
	id := func(v int64) any {
		if v == 0 {
			return nil
		}
		return v
	}
	item := func(c SenderCard) map[string]any {
		return map[string]any{"sender_masters": []map[string]any{{"sender": c.Sender, "mt_rate_card_id": id(c.MT), "mo_rate_card_id": id(c.MO)}}}
	}
	return auditEntry{
		Action: "accounts.sender_masters", Entity: "account", Feature: "accounts", EntityID: d.ID,
		AccountID: d.ID, CompanyID: d.CompanyID, CompanyName: company, Label: d.Username,
		Summary: fmt.Sprintf("Set the cards of short code %s of account %s (MT %s, MO %s) from the console",
			now.Sender, d.Username, cardWord(now.MT), cardWord(now.MO)),
		Detail: map[string]any{
			"senders": []string{now.Sender},
			"before":  item(was),
			"after":   item(now),
		},
		Before: item(was),
		After:  item(now),
	}
}

func cardWord(id int64) string {
	if id == 0 {
		return "none"
	}
	return "#" + strconv.FormatInt(id, 10)
}

// cardsToDrop are the short codes with cards — on the account
// (sender_rate_cards) or on its rules (route_sender_rate_cards) — that an
// allowed-list change takes from the account (droppedSenders). A list that
// allows every sender drops none; a store without the tables, none.
func (s Store) cardsToDrop(ctx context.Context, cur AccountDetail, list []string) ([]string, error) {
	if AllowsAnySender(list) {
		return nil, nil
	}
	stored, have, err := s.senderCardRows(ctx, cur.ID)
	if err != nil || !have {
		return nil, err
	}
	known := map[string]bool{}
	var senders []string
	for _, r := range stored {
		if !known[r.Sender] {
			known[r.Sender] = true
			senders = append(senders, r.Sender)
		}
	}
	rules, err := s.DB.AccountRuleRows(ctx, cur.ID)
	if err != nil {
		return nil, fmt.Errorf("read account %d's rules: %w", cur.ID, err)
	}
	for _, r := range rules {
		rows, err := s.DB.RouteSenderCardRows(ctx, r.ID)
		if err != nil {
			if s.DB.MissingTable(err) {
				break
			}
			return nil, fmt.Errorf("read rule %d's cards per short code: %w", r.ID, err)
		}
		for _, x := range rows {
			if !known[x.Sender] {
				known[x.Sender] = true
				senders = append(senders, x.Sender)
			}
		}
	}
	if len(senders) == 0 {
		return nil, nil
	}
	approved, err := s.ApprovedSenders(ctx, cur.ID)
	if err != nil {
		return nil, err
	}
	return droppedSenders(senders, list, approved), nil
}

// ---- a rule's short codes ----

// RouteSenderCardView is one short code of a rule's account with the rule's
// card for it (0 / "" = none).
type RouteSenderCardView struct {
	Sender    string
	Card      int64
	CardName  string
	UpdatedBy string
}

// RouteSenderCards are a rule's short codes with its cards: every short code
// of the rule's account (none where the rule has no card for it), then any
// short code with a card that is not in its lists. direction is the rule's
// (MT | MO: the traffic its cards price); haveTable is false on a store
// older than config/0194.
func (s Store) RouteSenderCards(ctx context.Context, routeID int64) (rows []RouteSenderCardView, direction string, haveTable bool, err error) {
	direction, _, accountID, err := s.DB.RuleShape(ctx, routeID)
	if err != nil {
		return nil, "", false, refusef("there is no rule #%d", routeID)
	}
	direction = strings.ToUpper(strings.TrimSpace(direction))
	if direction == "" {
		direction = "MT"
	}
	var senders []string
	if accountID > 0 {
		d, err := s.GetAccount(ctx, accountID)
		if err != nil {
			return nil, "", false, err
		}
		if senders, _, err = s.accountSenders(ctx, d); err != nil {
			return nil, "", false, err
		}
	}
	stored, err := s.DB.RouteSenderCardRows(ctx, routeID)
	haveTable = true
	if err != nil {
		var re dal.RowsError
		if errors.As(err, &re) {
			return nil, "", false, re.Err
		}
		if !s.DB.MissingTable(err) {
			return nil, "", false, fmt.Errorf("read rule %d's cards per short code: %w", routeID, err)
		}
		haveTable, stored = false, nil
	}
	by := map[string]dal.RouteSenderCardRow{}
	for _, r := range stored {
		by[r.Sender] = r
	}
	for _, v := range senders {
		r := by[v]
		rows = append(rows, RouteSenderCardView{Sender: v, Card: r.Card, CardName: s.cardName(ctx, r.Card), UpdatedBy: r.UpdatedBy})
		delete(by, v)
	}
	var rest []string
	for v := range by {
		rest = append(rest, v)
	}
	sort.Strings(rest)
	for _, v := range rest {
		rows = append(rows, RouteSenderCardView{Sender: v, Card: by[v].Card, CardName: s.cardName(ctx, by[v].Card), UpdatedBy: by[v].UpdatedBy})
	}
	return rows, direction, haveTable, nil
}

// SetRouteSenderCard sets (or, with none, clears) a rule's card for one short
// code of its account: CleanRouteSenderCard, then the card must be a sell
// card of the rule's direction, switched on, of the account's company. by is
// who did it. changed=false: it was so already.
func (s Store) SetRouteSenderCard(ctx context.Context, routeID int64, sender string, card any, by string) (changed bool, err error) {
	direction, _, accountID, err := s.DB.RuleShape(ctx, routeID)
	if err != nil {
		return false, refusef("there is no rule #%d", routeID)
	}
	direction = strings.ToUpper(strings.TrimSpace(direction))
	if direction == "" {
		direction = "MT"
	}
	if accountID <= 0 {
		return false, refusef("rule #%d belongs to no account: a card per short code is for one account's short codes", routeID)
	}
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return false, err
	}
	senders, anySender, err := s.accountSenders(ctx, d)
	if err != nil {
		return false, err
	}
	sender, want, err := CleanRouteSenderCard(senders, anySender, sender, card)
	if err != nil {
		return false, err
	}
	if err := s.assertShortCodeCard(ctx, want, accountID, direction, SCFieldCard); err != nil {
		return false, err
	}
	stored, err := s.DB.RouteSenderCardRows(ctx, routeID)
	if err != nil {
		if s.DB.MissingTable(err) {
			return false, refusef("this database has no cards per short code yet (config/0194): run the gateway's migrations first")
		}
		return false, fmt.Errorf("read rule %d's cards per short code: %w", routeID, err)
	}
	var was int64
	for _, r := range stored {
		if r.Sender == sender {
			was = r.Card
		}
	}
	if was == want {
		return false, nil
	}
	if want == 0 {
		if _, err := s.DB.DeleteRouteSenderCards(ctx, routeID, []string{sender}); err != nil {
			return false, fmt.Errorf("clear %q's card on rule %d: %w", sender, routeID, err)
		}
	} else if err := s.DB.PutRouteSenderCard(ctx, routeID, sender, want, by); err != nil {
		return false, fmt.Errorf("set %q's card on rule %d: %w", sender, routeID, err)
	}
	id := func(v int64) any {
		if v == 0 {
			return nil
		}
		return v
	}
	item := func(v int64) map[string]any {
		return map[string]any{"sender_cards": []map[string]any{{"sender": sender, "rate_card_id": id(v)}}}
	}
	company := d.Company
	if d.CompanyID == 0 {
		company = ""
	}
	return true, s.audit(ctx, auditEntry{
		Action: "routes.update", Entity: "route", Feature: "routes", EntityID: routeID,
		AccountID: accountID, CompanyID: d.CompanyID, CompanyName: company, Label: d.Username,
		Summary: fmt.Sprintf("Set the card of short code %s on rule #%d of account %s to %s from the console",
			sender, routeID, d.Username, cardWord(want)),
		Detail: map[string]any{"fields": []string{"sender_cards"}, "before": item(was), "after": item(want)},
		Before: item(was),
		After:  item(want),
	})
}

// recheckRouteSenderCards drops a rule's cards per short code that its
// (new) account no longer allows: a short code that is not the account's,
// or a card that fails the account's checks (another company's). It answers
// the short codes dropped. A store without the table drops none.
func (s Store) recheckRouteSenderCards(ctx context.Context, routeID, accountID int64, direction string) ([]string, error) {
	stored, err := s.DB.RouteSenderCardRows(ctx, routeID)
	if err != nil {
		if s.DB.MissingTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read rule %d's cards per short code: %w", routeID, err)
	}
	if len(stored) == 0 {
		return nil, nil
	}
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	senders, anySender, err := s.accountSenders(ctx, d)
	if err != nil {
		return nil, err
	}
	var drop []string
	for _, r := range stored {
		if _, _, err := CleanRouteSenderCard(senders, anySender, r.Sender, r.Card); err != nil {
			drop = append(drop, r.Sender)
			continue
		}
		if err := s.assertShortCodeCard(ctx, r.Card, accountID, direction, SCFieldCard); err != nil {
			if !Refused(err) {
				return nil, err
			}
			drop = append(drop, r.Sender)
		}
	}
	if len(drop) > 0 {
		if _, err := s.DB.DeleteRouteSenderCards(ctx, routeID, drop); err != nil {
			return nil, fmt.Errorf("drop rule %d's cards for short codes of the old account: %w", routeID, err)
		}
	}
	return drop, nil
}

// ---- a vendor's short codes (buying, Saleem 19 Nov 2026) ----
//
// A vendor may have a buying card per short code of its own (its
// short_codes, config/0161): an MT and an MO buying card
// (vendor_sender_rate_cards, config/0194). A rule's plan vendor may have one
// too, for that rule (send_plan sender_buy_cards). What the vendor charges,
// first that prices it — for the sender SENT to the vendor (after the rule's
// rewrite): MT, the plan vendor's card for it, the vendor's MT card for it,
// then the plan vendor's buy card, the rule's, the vendor's default; MO, the
// vendor's MO card for the short code (the destination), then as before.
// Buying cards have no company check (as every buy card).

// CleanVendorSenderCard judges one short code's buying cards on a vendor,
// with no database: the sender trimmed, one of the vendor's short codes
// exactly; each card by CleanCardID (none = 0). A refusal names its field
// (sender, mt_rate_card_id, mo_rate_card_id).
func CleanVendorSenderCard(shortCodes []string, sender string, mt, mo any) (SenderCard, error) {
	s := strings.TrimSpace(sender)
	refuse := func(format string, a ...any) (SenderCard, error) {
		return SenderCard{}, SenderMasterRefusal{Field: SMFieldSender, Err: refusef(format, a...)}
	}
	switch {
	case s == "":
		return refuse("name the short code the cards are for")
	case s == "*":
		return refuse(`"*" is not a short code: a card is for one short code at a time`)
	}
	found := false
	for _, v := range shortCodes {
		if v == s {
			found = true
			break
		}
	}
	if !found {
		if len(shortCodes) == 0 {
			return refuse("this vendor has no short codes: give it its short codes first (Short codes with a queue of their own)")
		}
		return refuse("%q is not one of this vendor's short codes (%s)", s, strings.Join(shortCodes, ", "))
	}
	m, err := CleanCardID(mt)
	if err != nil {
		return SenderCard{}, SenderMasterRefusal{Field: SCFieldMT, Err: err}
	}
	o, err := CleanCardID(mo)
	if err != nil {
		return SenderCard{}, SenderMasterRefusal{Field: SCFieldMO, Err: err}
	}
	return SenderCard{Sender: s, MT: m, MO: o}, nil
}

// CleanVendorSenderCards judges a vendor's list (CleanVendorSenderCard each,
// one item per sender); index is the item a refusal is about (-1 = none).
func CleanVendorSenderCards(shortCodes []string, items []SenderCardItem) (out []SenderCard, index int, err error) {
	seen := map[string]bool{}
	for i, it := range items {
		c, err := CleanVendorSenderCard(shortCodes, it.Sender, it.MT, it.MO)
		if err != nil {
			return nil, i, err
		}
		if seen[c.Sender] {
			return nil, i, SenderMasterRefusal{Field: SMFieldSender, Err: refusef("%q is given twice: one item per short code", c.Sender)}
		}
		seen[c.Sender] = true
		out = append(out, c)
	}
	return out, -1, nil
}

// assertShortCodeBuyCard: a BUY card for traffic (its type, when it has
// one), switched on. field names it in a refusal.
func (s Store) assertShortCodeBuyCard(ctx context.Context, cardID int64, traffic string, field SenderMasterField) error {
	if cardID == 0 {
		return nil
	}
	refuse := func(format string, a ...any) error {
		return SenderMasterRefusal{Field: field, Err: refusef(format, a...)}
	}
	c, err := s.DB.RateCardState(ctx, cardID)
	if err == dal.ErrNoRows {
		return refuse("there is no rate card #%d", cardID)
	}
	if err != nil {
		return fmt.Errorf("read rate card %d: %w", cardID, err)
	}
	if !strings.EqualFold(c.Kind, "buy") {
		return refuse("card #%d %q is a %s card: what a vendor charges is a buy card", cardID, c.Name, c.Kind)
	}
	if c.Type != "" && !strings.EqualFold(c.Type, traffic) {
		return refuse("card #%d %q prices %s traffic, not %s", cardID, c.Name, strings.ToUpper(c.Type), traffic)
	}
	if c.Disabled {
		return refuse("card #%d %q is switched off: it prices nothing", cardID, c.Name)
	}
	return nil
}

// vendorSenderCardRows are the stored rows; haveTable false (and no error)
// on a store without config/0194.
func (s Store) vendorSenderCardRows(ctx context.Context, vendorID int64) ([]dal.SenderCardRow, bool, error) {
	rows, err := s.DB.VendorSenderCardRows(ctx, vendorID)
	if err != nil {
		var re dal.RowsError
		if errors.As(err, &re) {
			return nil, false, re.Err
		}
		if s.DB.MissingTable(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read vendor %d's cards per short code: %w", vendorID, err)
	}
	return rows, true, nil
}

// VendorSenderCards are a vendor's short codes with their buying cards: every
// short code of the vendor (none where it has no row), then any row for a
// short code it no longer has. haveTable is false on a store older than
// config/0194.
func (s Store) VendorSenderCards(ctx context.Context, vendorID int64) (rows []SenderCardView, haveTable bool, err error) {
	_, codes, _ := s.vendorQueueSettings(ctx, vendorID)
	stored, haveTable, err := s.vendorSenderCardRows(ctx, vendorID)
	if err != nil {
		return nil, false, err
	}
	by := map[string]dal.SenderCardRow{}
	for _, r := range stored {
		by[r.Sender] = r
	}
	view := func(v string, r dal.SenderCardRow) SenderCardView {
		return SenderCardView{Sender: v, MT: r.MT, MO: r.MO, MTName: s.cardName(ctx, r.MT), MOName: s.cardName(ctx, r.MO), UpdatedBy: r.UpdatedBy}
	}
	for _, v := range codes {
		rows = append(rows, view(v, by[v]))
		delete(by, v)
	}
	var rest []string
	for v := range by {
		rest = append(rest, v)
	}
	sort.Strings(rest)
	for _, v := range rest {
		rows = append(rows, view(v, by[v]))
	}
	return rows, haveTable, nil
}

// SetVendorSenderCards sets the MT and MO buying cards of one short code of a
// vendor (each a card id, or none), by CleanVendorSenderCard and the
// database's checks (a BUY card of that traffic, switched on). A short code
// left with no card loses its row. changed=false: it was so already.
func (s Store) SetVendorSenderCards(ctx context.Context, vendorID int64, sender string, mt, mo any, by string) (changed bool, err error) {
	ok, err := s.DB.VendorExists(ctx, vendorID)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, refusef("there is no vendor #%d", vendorID)
	}
	_, codes, _ := s.vendorQueueSettings(ctx, vendorID)
	want, err := CleanVendorSenderCard(codes, sender, mt, mo)
	if err != nil {
		return false, err
	}
	if err := s.assertShortCodeBuyCard(ctx, want.MT, "MT", SCFieldMT); err != nil {
		return false, err
	}
	if err := s.assertShortCodeBuyCard(ctx, want.MO, "MO", SCFieldMO); err != nil {
		return false, err
	}
	stored, have, err := s.vendorSenderCardRows(ctx, vendorID)
	if err != nil {
		return false, err
	}
	if !have {
		return false, refusef("this database has no cards per short code yet (config/0194): run the gateway's migrations first")
	}
	was := SenderCard{Sender: want.Sender}
	for _, r := range stored {
		if r.Sender == want.Sender {
			was.MT, was.MO = r.MT, r.MO
		}
	}
	if was == want {
		return false, nil
	}
	if want.MT == 0 && want.MO == 0 {
		if _, err := s.DB.DeleteVendorSenderCards(ctx, vendorID, []string{want.Sender}); err != nil {
			return false, fmt.Errorf("clear %q's cards: %w", want.Sender, err)
		}
	} else if err := s.DB.PutVendorSenderCards(ctx, vendorID, want.Sender, want.MT, want.MO, by); err != nil {
		return false, fmt.Errorf("set %q's cards: %w", want.Sender, err)
	}
	id := func(v int64) any {
		if v == 0 {
			return nil
		}
		return v
	}
	item := func(c SenderCard) map[string]any {
		return map[string]any{"sender_cards": []map[string]any{{"sender": c.Sender, "mt_rate_card_id": id(c.MT), "mo_rate_card_id": id(c.MO)}}}
	}
	return true, s.audit(ctx, auditEntry{
		Action: "vendors.update", Entity: "vendor", Feature: "vendors", EntityID: vendorID,
		Summary: fmt.Sprintf("Set the buying cards of short code %s of vendor #%d (MT %s, MO %s) from the console",
			want.Sender, vendorID, cardWord(want.MT), cardWord(want.MO)),
		Detail: map[string]any{"fields": []string{"sender_cards"}, "before": item(was), "after": item(want)},
		Before: item(was),
		After:  item(want),
	})
}

// dropVendorSenderCards removes the buying cards of the short codes a
// vendor no longer has (its short_codes changed to keep). A store without
// the table drops none. It answers the short codes dropped.
func (s Store) dropVendorSenderCards(ctx context.Context, vendorID int64, keep []string) ([]string, error) {
	stored, have, err := s.vendorSenderCardRows(ctx, vendorID)
	if err != nil || !have || len(stored) == 0 {
		return nil, err
	}
	kept := map[string]bool{}
	for _, v := range keep {
		kept[v] = true
	}
	var drop []string
	for _, r := range stored {
		if !kept[r.Sender] {
			drop = append(drop, r.Sender)
		}
	}
	if len(drop) > 0 {
		if _, err := s.DB.DeleteVendorSenderCards(ctx, vendorID, drop); err != nil {
			return nil, fmt.Errorf("drop vendor %d's cards for short codes it no longer has: %w", vendorID, err)
		}
	}
	return drop, nil
}

// assertPlanSenderBuyCards checks every plan vendor's sender_buy_cards at the
// door: the shape (sendplan.CheckSenderBuyCards), each short code one of
// the vendor's short_codes (when the store has them), each card a BUY card
// for MT, switched on.
func (s Store) assertPlanSenderBuyCards(ctx context.Context, p *sendplan.Plan) error {
	if p == nil {
		return nil
	}
	levels := [][]sendplan.Level{p.Levels}
	for _, lv := range p.Exceptions {
		levels = append(levels, lv)
	}
	codesOf := map[int64][]string{}
	for _, list := range levels {
		for _, lv := range list {
			for _, v := range lv.Vendors {
				if len(v.SenderBuyCards) == 0 {
					continue
				}
				if err := sendplan.CheckSenderBuyCards(v.SenderBuyCards); err != nil {
					return refusef("vendor #%d's cards per short code: %v", v.VendorID, err)
				}
				codes, seen := codesOf[v.VendorID]
				known := true
				if !seen {
					_, codes, known = s.vendorQueueSettings(ctx, v.VendorID)
					codesOf[v.VendorID] = codes
				}
				for _, c := range v.SenderBuyCards {
					if known {
						if _, err := CleanVendorSenderCard(codes, c.Sender, nil, nil); err != nil {
							return refusef("vendor #%d: %s", v.VendorID, Reason(err))
						}
					}
					if err := s.assertShortCodeBuyCard(ctx, c.RateCardID, "MT", SCFieldCard); err != nil {
						if Refused(err) {
							return refusef("vendor #%d, short code %s: %s", v.VendorID, c.Sender, Reason(err))
						}
						return err
					}
				}
			}
		}
	}
	return nil
}
