package provision

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/yakugate/yakugate/internal/billing"
	"github.com/yakugate/yakugate/internal/dal"
)

// How an account pays (sms_service_config.bundle_use, config/0192; Saleem,
// 19 Nov 2026): bundle_first (the default: an active bundle that covers the
// message, then the balance), bundle_only (bundle units only; a message no
// bundle covers in full is refused) or balance_only (bundles never used).
// What each means for the money is billing/bundleuse.go.
//
// ONE RULE AT BOTH DOORS: the Admin API's twin is
// p13-backend/src/services/bundleUse.js (cleanBundleUse). Both read
// sqa/e2e/shared/bundle-use-vectors.json. Change together.

// BUFieldBundleUse is the field a refusal of CleanBundleUse names.
const BUFieldBundleUse SenderMasterField = "bundle_use"

// bundleUseRun is a run of spaces, hyphens and underscores: read as one
// underscore.
var bundleUseRun = regexp.MustCompile(`[\s\-_]+`)

// CleanBundleUse reads a bundle_use as typed: trimmed, any case, each run of
// spaces, hyphens and underscores one underscore ("Bundle only",
// "balance-only"), then one of billing.BundleUses. Empty (or only spaces)
// answers "": on an update the stored value is kept, on a create it is
// bundle_first. Anything else is refused naming bundle_use.
func CleanBundleUse(v string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(v))
	if s == "" {
		return "", nil
	}
	s = bundleUseRun.ReplaceAllString(s, "_")
	for _, u := range billing.BundleUses {
		if s == u {
			return u, nil
		}
	}
	return "", SenderMasterRefusal{Field: BUFieldBundleUse,
		Err: refusef("bundle_use must be one of %s", strings.Join(billing.BundleUses, ", "))}
}

// BundleUses are the three values as stored (the console may not reach
// billing: lanes).
func BundleUses() []string { return append([]string(nil), billing.BundleUses...) }

// BundleUseWords says a stored bundle_use as a person reads it.
func BundleUseWords(s string) string { return billing.BundleUseWords(s) }

// bundleUseLabel is how the console asks it.
const bundleUseLabel = "Pays with"

// BundleUseChoices are the console's choices, in its words (CleanBundleUse
// reads each; bundle first = an active bundle, then the balance).
func BundleUseChoices() []string {
	return []string{"bundle first", "bundle only", "balance only"}
}

// setBundleUse writes how an account pays and its accounts.update audit row
// (so a portal form opened before refuses to save over it). A store without
// config/0192 is refused in words.
func (s Store) setBundleUse(ctx context.Context, cur AccountDetail, value string) error {
	use, err := CleanBundleUse(value)
	if err != nil {
		return err
	}
	if use == "" {
		return nil // nothing given: unchanged
	}
	was := billing.NormalBundleUse(cur.BundleUse)
	if use == was {
		return nil
	}
	if !cur.HasBundleUse {
		return refusef("this database has no bundle_use yet (config/0192): run the migrations first")
	}
	if err := s.DB.SetAccountBundleUse(ctx, cur.ID, use); err != nil {
		return fmt.Errorf("update account %d: %w", cur.ID, err)
	}
	company, e := s.DB.CompanyName(ctx, cur.CompanyID)
	if e != nil && !errors.Is(e, dal.ErrNoRows) {
		return fmt.Errorf("read company %d: %w", cur.CompanyID, e)
	}
	return s.audit(ctx, auditEntry{
		Action: "accounts.update", Entity: "account", Feature: "accounts", EntityID: cur.ID,
		AccountID: cur.ID, CompanyID: cur.CompanyID, CompanyName: company,
		Label:   cur.Username,
		Summary: "Updated account " + cur.Username + " from the console",
		Detail:  map[string]any{"fields": []string{"bundle_use"}},
		Before:  map[string]any{"bundle_use": was},
		After:   map[string]any{"bundle_use": use},
	})
}
