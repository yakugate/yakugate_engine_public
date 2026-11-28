package provision

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/senderid"
)

// A master number for each sender of an account (config/0181, Saleem 17 Nov
// 2026: "we need to add master number with each shortcode instead of
// company … we need summary on basis of masternumbers"). [SCOPE P14-ACCT]
//
// The number the operator knows a sender's traffic by outside the gateway
// (its own billing or CRM number) — CleanMasterNumber's rule — kept per
// (account, sender) in sender_master_numbers. It decides nothing at send
// time: the summaries and the money are split by it when they are read, and
// the log files carry it beside the account. It is no longer a company's
// (companies.master_number is read and written by nobody since 0181; its
// values were copied onto the companies' senders).
//
// ONE RULE AT BOTH DOORS: the Admin API's twin is
// p13-backend/src/services/masterNumber.js (cleanSenderMaster) and
// routes/accountRoutes.js (sender-masters). Both read
// sqa/e2e/shared/sender-master-vectors.json. Change together.

// SenderMaxLen is the longest sender a master number may be kept for (the
// column, sender_master_numbers.sender).
const SenderMaxLen = 32

// SenderMasterField names what a refusal of CleanSenderMaster is about.
type SenderMasterField string

const (
	SMFieldSender       SenderMasterField = "sender"
	SMFieldMasterNumber SenderMasterField = "master_number"
)

// SenderMasterRefusal is a refusal of CleanSenderMaster, naming its field.
type SenderMasterRefusal struct {
	Field SenderMasterField
	Err   error
}

func (e SenderMasterRefusal) Error() string { return string(e.Field) + ": " + Reason(e.Err) }
func (e SenderMasterRefusal) Unwrap() error { return e.Err }

// CleanSenderMaster judges one sender's master number, with no database:
// senders are the account's own (its allowed senders other than "*", and its
// approved sender IDs), anySender whether it allows every sender. It answers the
// sender as kept (trimmed) and the number as stored — nil to clear it
// (MasterNumberNone, or an empty value).
//
//   - sender: trimmed; 1 to 32 characters; never "*"; one of senders,
//     exactly (case and all, as the gateway matches senders), or, for an
//     account that allows every sender, any sender the gateway would accept
//     (senderid.Problem with the gateway's limits);
//   - number: CleanMasterNumber.
func CleanSenderMaster(senders []string, anySender bool, sender, number string) (string, *string, error) {
	s, err := cleanAccountSender(senders, anySender, sender, "the master number")
	if err != nil {
		return "", nil, err
	}
	n := strings.TrimSpace(number)
	if n == "" || strings.EqualFold(n, MasterNumberNone) {
		return s, nil, nil
	}
	m, err := CleanMasterNumber(n)
	if err != nil {
		return "", nil, SenderMasterRefusal{Field: SMFieldMasterNumber, Err: err}
	}
	if m == "" {
		return s, nil, nil
	}
	return s, &m, nil
}

// cleanAccountSender is the sender rule of CleanSenderMaster and
// CleanSenderType: trimmed; 1 to 32 characters; never "*"; one of senders,
// exactly, or, for an account that allows every sender, any sender the
// gateway would accept. what names what is kept for it ("the master number").
func cleanAccountSender(senders []string, anySender bool, sender, what string) (string, error) {
	s := strings.TrimSpace(sender)
	refuse := func(format string, a ...any) (string, error) {
		return "", SenderMasterRefusal{Field: SMFieldSender, Err: refusef(format, a...)}
	}
	switch {
	case s == "":
		return refuse("name the sender %s is for", what)
	case s == "*":
		return refuse(`"*" is not a sender: %s is kept for one sender at a time`, what)
	case len([]rune(s)) > SenderMaxLen:
		return refuse("a sender may be %d characters; this one is %d", SenderMaxLen, len([]rune(s)))
	}
	for _, v := range senders {
		if v == s && v != "*" {
			return s, nil
		}
	}
	if !anySender {
		return refuse("%q is not one of this account's senders (its allowed senders and approved sender IDs)", s)
	}
	alpha, numeric := SenderLimits()
	if why := senderid.Problem(s, alpha, numeric); why != "" {
		return refuse("%q is not a sender the gateway can send with: %s", s, why)
	}
	return s, nil
}

// SenderMaster is one sender of an account and its master number ("" none).
type SenderMaster struct {
	Sender, MasterNumber, UpdatedBy string
}

// accountSenders are the account's own senders — its allowed list without
// "*", then its approved sender IDs, each once — and whether it allows
// every sender.
func (s Store) accountSenders(ctx context.Context, d AccountDetail) ([]string, bool, error) {
	approved, err := s.ApprovedSenders(ctx, d.ID)
	if err != nil {
		return nil, false, err
	}
	seen := map[string]bool{}
	var out []string
	for _, v := range append(append([]string{}, d.AllowedSenders...), approved...) {
		if v == "" || v == "*" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out, AllowsAnySender(d.AllowedSenders), nil
}

// SenderMasters are an account's senders with their master numbers: every
// sender of the account (none where it has no number), then any sender that
// has a number and is not in its lists (an account that allows every
// sender). haveTable is false on a store older than config/0181.
func (s Store) SenderMasters(ctx context.Context, accountID int64) (rows []SenderMaster, haveTable bool, err error) {
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	senders, _, err := s.accountSenders(ctx, d)
	if err != nil {
		return nil, false, err
	}
	stored, err := s.DB.SenderMasterRows(ctx, accountID)
	haveTable = true
	if err != nil {
		var re dal.RowsError
		if errors.As(err, &re) {
			return nil, false, re.Err
		}
		if !s.DB.MissingTable(err) {
			return nil, false, fmt.Errorf("read account %d's master numbers: %w", accountID, err)
		}
		haveTable, stored = false, nil
	}
	by := map[string]dal.SenderMasterRow{}
	for _, r := range stored {
		by[r.Sender] = r
	}
	for _, v := range senders {
		r := by[v]
		rows = append(rows, SenderMaster{Sender: v, MasterNumber: r.MasterNumber, UpdatedBy: r.UpdatedBy})
		delete(by, v)
	}
	var rest []string
	for v := range by {
		rest = append(rest, v)
	}
	sort.Strings(rest)
	for _, v := range rest {
		rows = append(rows, SenderMaster{Sender: v, MasterNumber: by[v].MasterNumber, UpdatedBy: by[v].UpdatedBy})
	}
	return rows, haveTable, nil
}

// SetSenderMaster sets (or, with MasterNumberNone or "", clears) the master
// number of one sender of an account, by CleanSenderMaster, and audits it as
// the Admin API does (accounts.sender_masters). by is who did it (the
// console: "console"). changed=false: it was so already.
func (s Store) SetSenderMaster(ctx context.Context, accountID int64, sender, number, by string) (changed bool, err error) {
	d, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return false, err
	}
	senders, anySender, err := s.accountSenders(ctx, d)
	if err != nil {
		return false, err
	}
	sender, want, err := CleanSenderMaster(senders, anySender, sender, number)
	if err != nil {
		return false, err
	}
	stored, err := s.DB.SenderMasterRows(ctx, accountID)
	if err != nil {
		if s.DB.MissingTable(err) {
			return false, refusef("this database has no master numbers per sender yet (config/0181): run the gateway's migrations first")
		}
		return false, fmt.Errorf("read account %d's master numbers: %w", accountID, err)
	}
	was := ""
	for _, r := range stored {
		if r.Sender == sender {
			was = r.MasterNumber
		}
	}
	now := ""
	if want != nil {
		now = *want
	}
	if was == now {
		return false, nil
	}
	if want == nil {
		if _, err := s.DB.DeleteSenderMasters(ctx, accountID, []string{sender}); err != nil {
			return false, fmt.Errorf("clear %q's master number: %w", sender, err)
		}
	} else if err := s.DB.PutSenderMaster(ctx, accountID, sender, now, by); err != nil {
		return false, fmt.Errorf("set %q's master number: %w", sender, err)
	}
	return true, s.audit(ctx, s.senderMasterAudit(d, sender, was, now))
}

func (s Store) senderMasterAudit(d AccountDetail, sender, was, now string) auditEntry {
	company := d.Company
	if d.CompanyID == 0 {
		company = ""
	}
	nullable := func(v string) any {
		if v == "" {
			return nil
		}
		return v
	}
	summary := fmt.Sprintf("Set the master number of sender %s of account %s to %s from the console", sender, d.Username, now)
	if now == "" {
		summary = fmt.Sprintf("Cleared the master number of sender %s of account %s from the console", sender, d.Username)
	}
	return auditEntry{
		Action: "accounts.sender_masters", Entity: "account", Feature: "accounts", EntityID: d.ID,
		AccountID: d.ID, CompanyID: d.CompanyID, CompanyName: company, Label: d.Username,
		Summary: summary,
		Detail: map[string]any{
			"senders": []string{sender},
			"before":  map[string]any{"sender_masters": []map[string]any{{"sender": sender, "master_number": nullable(was)}}},
			"after":   map[string]any{"sender_masters": []map[string]any{{"sender": sender, "master_number": nullable(now)}}},
		},
		Before: map[string]any{"sender_masters": []map[string]any{{"sender": sender, "master_number": nullable(was)}}},
		After:  map[string]any{"sender_masters": []map[string]any{{"sender": sender, "master_number": nullable(now)}}},
	}
}

// droppedSenders are the senders an allowed-list change takes from an
// account: in the old list, not in the new one, and not approved sender IDs
// (those stay its senders). A new list that allows every sender drops none.
func droppedSenders(before, after, approved []string) []string {
	if AllowsAnySender(after) {
		return nil
	}
	keep := map[string]bool{}
	for _, v := range after {
		keep[v] = true
	}
	for _, v := range approved {
		keep[v] = true
	}
	var out []string
	for _, v := range before {
		if v != "*" && v != "" && !keep[v] {
			out = append(out, v)
		}
	}
	return out
}

// mastersToDrop are the senders with a master number that an allowed-list
// change takes from the account (droppedSenders), or, when the account
// allowed every sender before, every sender with a number that is no longer
// one of its senders. none on a store without the table.
func (s Store) mastersToDrop(ctx context.Context, cur AccountDetail, list []string) ([]string, error) {
	stored, err := s.DB.SenderMasterRows(ctx, cur.ID)
	if err != nil {
		if s.DB.MissingTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read account %d's master numbers: %w", cur.ID, err)
	}
	if len(stored) == 0 || AllowsAnySender(list) {
		return nil, nil
	}
	approved, err := s.ApprovedSenders(ctx, cur.ID)
	if err != nil {
		return nil, err
	}
	have := make([]string, 0, len(stored))
	for _, r := range stored {
		have = append(have, r.Sender)
	}
	// A number kept for a sender that is no longer the account's would match
	// nothing — and would come back to life if the sender were given back.
	return droppedSenders(have, list, approved), nil
}
