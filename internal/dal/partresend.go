package dal

import (
	"context"
	"fmt"
	"time"

	"github.com/yakugate/yakugate/internal/platform/config"
)

// A long message's parts waiting to be sent again (smpp-vendor, Saleem 14 Nov
// 2026: "we need both, setting should be in config … can also be db"). When
// some parts of a long message were taken and others refused with a code
// that may be tried again, only the refused parts go again (parts.go in
// internal/process/smppvendor). The session keeps the group in its memory;
// with YAKU_SMPP_PART_RESEND_STORE = redis or sqldatabase it is also written
// here, so a gateway that stops or dies does not lose it: once its claim
// time has passed, a session of the same vendor (on any gateway) takes it
// and sends the missing parts.
//
// One record a message. Written when parts are put back to go again, removed
// when the message is decided. A record whose owner is alive is never taken:
// the owner writes a claim time beyond the longest its round can last.

// PartResend is one message's record: State is the group as JSON (the
// smpp-vendor role reads and writes it; the store only keeps it).
type PartResend struct {
	MsgID      string
	VendorID   int64
	Owner      string
	ClaimUntil time.Time
	State      []byte
}

// PartResends keeps the records.
type PartResends interface {
	// Save writes a message's record, replacing the one there.
	Save(ctx context.Context, r PartResend) error
	// Drop removes a message's record (none there is not an error).
	Drop(ctx context.Context, vendorID int64, msgID string) error
	// Claim takes up to n records of the vendor whose claim time is before
	// now: each is given owner and the claim time until, in one step per
	// record, so two sessions never take the same one.
	Claim(ctx context.Context, vendorID int64, owner string, now, until time.Time, n int) ([]PartResend, error)
}

// OpenPartResends opens the store on the database named (redis = the main
// Redis; mysql or mssql = the queue database).
func OpenPartResends(cfg config.Config, on config.Backend) (PartResends, error) {
	d, ok := Lookup(on)
	if !ok {
		return nil, fmt.Errorf("dal: no %s DAL in this binary (have %v)", on, Registered())
	}
	if d.PartResends == nil {
		return nil, fmt.Errorf("dal: part resends on %s: %w", on, ErrNotServed)
	}
	s, err := d.PartResends(cfg)
	if err != nil {
		return nil, fmt.Errorf("dal: part resends on %s: %w", on, err)
	}
	return s, nil
}
