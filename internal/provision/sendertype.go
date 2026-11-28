package provision

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/model"
)

// The transaction type of each sender of an account (config/0183, customer scope
// PF-03, Saleem 18 Nov 2026: "each short code and mask carries a
// transaction-type label: Transactional or Promotional … a short code / mask
// cannot be saved without a transaction type"). [SCOPE P14-ACCT]
//
// Kept per (account, sender) in sender_msg_types, beside the master number
// (sendermaster.go). The gateway stamps it on each message at acceptance (an
// MO: the short code it came in on), so changing it moves no old traffic. A
// sender with no row is transactional (an account that sends as any sender,
// a row lost); every sender an account had on 18 Nov was written as
// transactional by the migration, and a new sender must come with its type.
//
// ONE RULE AT BOTH DOORS: the Admin API's twin is
// p13-backend/src/services/senderTypes.js (cleanSenderType). Both read
// sqa/e2e/shared/sender-type-vectors.json. Change together.

// SenderTypeField names what a refusal of CleanSenderType is about.
const SMFieldMsgType SenderMasterField = "msg_type"

// CleanMsgType is a transaction type as stored: "transactional" or
// "promotional", from either word in any case (surrounding spaces ignored)
// or its letter (T / P). Empty or anything else is refused: a sender is
// never saved without one.
func CleanMsgType(v string) (string, error) {
	w := strings.ToLower(strings.TrimSpace(v))
	switch w {
	case model.MsgTypeTransactional, "t":
		return model.MsgTypeTransactional, nil
	case model.MsgTypePromotional, "p":
		return model.MsgTypePromotional, nil
	case "":
		return "", refusef("pick the sender's transaction type: transactional or promotional")
	}
	return "", refusef("%q is not a transaction type: write transactional or promotional", strings.TrimSpace(v))
}

// CleanSenderType judges one sender's transaction type, with no database:
// senders and anySender as for CleanSenderMaster, whose sender rule it
// shares. It answers the sender as kept (trimmed) and the type word.
func CleanSenderType(senders []string, anySender bool, sender, msgType string) (string, string, error) {
	s, err := cleanAccountSender(senders, anySender, sender, "the transaction type")
	if err != nil {
		return "", "", err
	}
	t, err := CleanMsgType(msgType)
	if err != nil {
		return "", "", SenderMasterRefusal{Field: SMFieldMsgType, Err: err}
	}
	return s, t, nil
}

// SenderType is one sender of an account and its transaction type word.
// Stored is false where no row holds it (it reads as transactional).
type SenderType struct {
	Sender, MsgType, UpdatedBy string
	Stored                     bool
}

// SenderTypes are an account's senders with their types: every sender of the
// account (transactional where no row holds it), then any sender with a row
// that is not in its lists (an account that allows every sender). haveTable
// is false on a store older than config/0183.
func (s Store) SenderTypes(ctx context.Context, accountID int64) (rows []SenderType, haveTable bool, err error) {
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	senders, _, err := s.accountSenders(ctx, d)
	if err != nil {
		return nil, false, err
	}
	stored, haveTable, err := s.senderTypeRows(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	by := map[string]dal.SenderTypeRow{}
	for _, r := range stored {
		by[r.Sender] = r
	}
	for _, v := range senders {
		r, ok := by[v]
		t := model.MsgTypeTransactional
		if ok {
			t = model.MsgTypeWord(model.MsgTypeLetter(r.MsgType))
		}
		rows = append(rows, SenderType{Sender: v, MsgType: t, UpdatedBy: r.UpdatedBy, Stored: ok})
		delete(by, v)
	}
	var rest []string
	for v := range by {
		rest = append(rest, v)
	}
	sort.Strings(rest)
	for _, v := range rest {
		rows = append(rows, SenderType{Sender: v, MsgType: model.MsgTypeWord(model.MsgTypeLetter(by[v].MsgType)),
			UpdatedBy: by[v].UpdatedBy, Stored: true})
	}
	return rows, haveTable, nil
}

// senderTypeRows are the stored rows; haveTable false (and no error) on a
// store without config/0183.
func (s Store) senderTypeRows(ctx context.Context, accountID int64) ([]dal.SenderTypeRow, bool, error) {
	stored, err := s.DB.SenderTypeRows(ctx, accountID)
	if err != nil {
		var re dal.RowsError
		if errors.As(err, &re) {
			return nil, false, re.Err
		}
		if s.DB.MissingTable(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read account %d's transaction types: %w", accountID, err)
	}
	return stored, true, nil
}

// SetSenderType sets the transaction type of one sender of an account, by
// CleanSenderType, and audits it as the Admin API does
// (accounts.sender_masters, the one list of short codes). by is who did it
// (the console: "console"). changed=false: it was so already.
func (s Store) SetSenderType(ctx context.Context, accountID int64, sender, msgType, by string) (changed bool, err error) {
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return false, err
	}
	senders, anySender, err := s.accountSenders(ctx, d)
	if err != nil {
		return false, err
	}
	sender, want, err := CleanSenderType(senders, anySender, sender, msgType)
	if err != nil {
		return false, err
	}
	stored, have, err := s.senderTypeRows(ctx, accountID)
	if err != nil {
		return false, err
	}
	if !have {
		return false, refusef("this database has no transaction types per sender yet (config/0183): run the gateway's migrations first")
	}
	was, had := model.MsgTypeTransactional, false
	for _, r := range stored {
		if r.Sender == sender {
			was, had = model.MsgTypeWord(model.MsgTypeLetter(r.MsgType)), true
		}
	}
	if had && was == want {
		return false, nil
	}
	if err := s.DB.PutSenderType(ctx, accountID, sender, want, by); err != nil {
		return false, fmt.Errorf("set %q's transaction type: %w", sender, err)
	}
	if !had && want == model.MsgTypeTransactional {
		// It read as transactional already; the row only says so now.
		return false, nil
	}
	return true, s.audit(ctx, s.senderTypeAudit(d, sender, was, want))
}

func (s Store) senderTypeAudit(d AccountDetail, sender, was, now string) auditEntry {
	company := d.Company
	if d.CompanyID == 0 {
		company = ""
	}
	item := func(t string) map[string]any {
		return map[string]any{"sender_masters": []map[string]any{{"sender": sender, "msg_type": t}}}
	}
	return auditEntry{
		Action: "accounts.sender_masters", Entity: "account", Feature: "accounts", EntityID: d.ID,
		AccountID: d.ID, CompanyID: d.CompanyID, CompanyName: company, Label: d.Username,
		Summary: fmt.Sprintf("Set the transaction type of sender %s of account %s to %s from the console", sender, d.Username, now),
		Detail: map[string]any{
			"senders": []string{sender},
			"before":  item(was),
			"after":   item(now),
		},
		Before: item(was),
		After:  item(now),
	}
}

// splitTypedSenders reads the console's allowed-senders entry when it gives
// types: "ACME:promotional, 8585:transactional" (a sender never holds a
// colon, so the last one starts the type). It answers the entry without the
// types (for ParseSenderList) and the types given, by sender as typed.
func splitTypedSenders(v string) (string, map[string]string, error) {
	types := map[string]string{}
	parts := strings.Split(v, ",")
	for i, part := range parts {
		j := strings.LastIndexByte(part, ':')
		if j < 0 {
			continue
		}
		sender := strings.TrimSpace(part[:j])
		t, err := CleanMsgType(part[j+1:])
		if err != nil {
			return "", nil, refusef("%s: %s", sender, Reason(err))
		}
		types[sender] = t
		parts[i] = part[:j]
	}
	return strings.Join(parts, ","), types, nil
}

// typesForList works out what an allowed-list change does to the types: the
// senders new to the account must each have one (given, or already stored —
// a sender given back keeps nothing: its row went with it), and the senders
// it loses lose theirs. put = the rows to write; drop = the senders whose
// rows go. A store without config/0183 is left alone (nothing required).
func (s Store) typesForList(ctx context.Context, cur AccountDetail, list []string, given map[string]string) (put map[string]string, drop []string, err error) {
	stored, have, err := s.senderTypeRows(ctx, cur.ID)
	if err != nil || !have {
		return nil, nil, err
	}
	approved, err := s.ApprovedSenders(ctx, cur.ID)
	if err != nil {
		return nil, nil, err
	}
	known := map[string]string{}
	for _, r := range stored {
		known[r.Sender] = r.MsgType
	}
	put = map[string]string{}
	var missing []string
	for _, v := range list {
		if v == "*" || v == "" {
			continue
		}
		if t, ok := given[v]; ok {
			if known[v] != t {
				put[v] = t
			}
			continue
		}
		if _, ok := known[v]; ok {
			continue
		}
		was := false
		for _, a := range append(append([]string{}, cur.AllowedSenders...), approved...) {
			if a == v {
				was = true
				break
			}
		}
		if was {
			// One of its senders before the migration's backfill ran, or a
			// row lost: it reads as transactional; nothing is required.
			continue
		}
		missing = append(missing, v)
	}
	for v := range given {
		found := false
		for _, l := range list {
			if l == v {
				found = true
				break
			}
		}
		if !found {
			return nil, nil, refusef("%q has a transaction type but is not in the list", v)
		}
	}
	if len(missing) > 0 {
		return nil, nil, refusef("give each new sender its transaction type: write it as SENDER:transactional or SENDER:promotional (%s)", strings.Join(missing, ", "))
	}
	have2 := make([]string, 0, len(stored))
	for _, r := range stored {
		have2 = append(have2, r.Sender)
	}
	return put, droppedSenders(have2, list, approved), nil
}
