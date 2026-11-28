package billing

import "strings"

// How an account pays (sms_service_config.bundle_use, config/0192; Saleem,
// 19 Nov 2026):
//
//	bundle_first  an active bundle that covers the message pays first, then
//	              the balance / pay as you go (the default; the rule since
//	              bundles were built)
//	bundle_only   bundle units only: taken at ACCEPTANCE whatever the
//	              account's charge point; a message no active bundle covers
//	              in full is refused (NO_BUNDLE_UNITS); no money is ever taken
//	              for its MT (message, receipt or lookup); an incoming message
//	              a bundle covers in full takes units, else it is delivered
//	              and not charged
//	balance_only  bundles are never used for the account: the balance / rate
//	              card as before bundles existed
//
// The rule that reads what a person typed is provision.CleanBundleUse (and
// the Admin API's services/bundleUse.js); this is how a stored value is read.
const (
	BundleFirst = "bundle_first"
	BundleOnly  = "bundle_only"
	BalanceOnly = "balance_only"
)

// BundleUses is the three, in the order they are offered.
var BundleUses = []string{BundleFirst, BundleOnly, BalanceOnly}

// NormalBundleUse is a stored bundle_use as the rules read it: one of the
// three, bundle_first for anything else (a store without the column, a
// quote written before).
func NormalBundleUse(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case BundleOnly:
		return BundleOnly
	case BalanceOnly:
		return BalanceOnly
	}
	return BundleFirst
}

// BundleUseWords says a bundle_use as a person reads it.
func BundleUseWords(s string) string {
	switch NormalBundleUse(s) {
	case BundleOnly:
		return "bundle only"
	case BalanceOnly:
		return "balance only"
	}
	return "bundle first, then balance"
}

// ReasonNoBundleUnits is the refusal of a bundle_only account's message that
// no active bundle covers in full (HTTP 402, as an insufficient balance; SMPP
// the insufficient-balance status). Logged as every refusal is (a rejects_
// row and a summary_rejects count).
const ReasonNoBundleUnits = "NO_BUNDLE_UNITS"
