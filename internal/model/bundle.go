package model

// BundleMark is what SMS bundles paid for a message at its charging moment
// (18 Nov 2026, hot/0087): the record of that moment carries it — mt_ at
// acceptance, the vendor's accepted answer (sub_) at submission, the receipt
// that delivered it (dlr_) at delivery. nil = no bundle: pay as you go.
type BundleMark struct {
	ID    int64  `json:"i"`           // the (first) bundle used
	Units int64  `json:"u"`           // units taken from bundles for the message
	Left  int64  `json:"l"`           // units left in the last bundle used, right after
	At    string `json:"a,omitempty"` // the charge point: acceptance | submit | delivery
}

// The charge points a BundleMark is taken at.
const (
	BundleAtAcceptance = "acceptance"
	BundleAtSubmit     = "submit"
	BundleAtDelivery   = "delivery"
)

// BundleOn is the mark when it was taken at the charge point at, else nil.
func (m Message) BundleOn(at string) *BundleMark {
	if m.Bundle == nil || m.Bundle.Units <= 0 || (m.Bundle.At != "" && m.Bundle.At != at) {
		return nil
	}
	return m.Bundle
}
