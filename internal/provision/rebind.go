package provision

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Restarting a vendor's binds by hand (Saleem, 28 Nov 2026: start / stop /
// restart for each vendor on the Monitoring page). Stop and start are the
// vendor's paused / active status (SetVendorStatus); a restart stamps
// protocol_config.rebind_at with the time it was asked for. smpp-vendor keeps
// that stamp in each bind's fingerprint, so a new one restarts every session
// of the vendor on every gateway at its next reload (YAKU_VENDOR_RELOAD_SEC,
// 30 s). An older engine ignores the key.
//
// Change together with the Admin API's services/vendorRebind.js
// (rebindProblem) — one database, two doors.

// RebindProblem says why a vendor's binds cannot be restarted, or "" when
// they can: only an SMPP vendor has binds, and only an active one has them
// open (a paused vendor is started, not restarted).
func RebindProblem(transport, status string) string {
	switch {
	case !strings.EqualFold(strings.TrimSpace(transport), "smpp"):
		return "only an SMPP vendor has binds to restart"
	case !strings.EqualFold(strings.TrimSpace(status), "active"):
		return "the vendor is not active, so it has no binds: start it instead"
	}
	return ""
}

// RebindStamp is the value written to protocol_config.rebind_at: the moment,
// in UTC, to the second.
func RebindStamp(now time.Time) string { return now.UTC().Format(time.RFC3339) }

// RequestRebind asks every gateway to restart the vendor's binds and returns
// the stamp it wrote.
func (s Store) RequestRebind(ctx context.Context, id int64) (string, error) {
	d, err := s.GetVendor(ctx, id)
	if err != nil {
		return "", err
	}
	if p := RebindProblem(d.Transport, d.Status); p != "" {
		return "", refusef("vendor #%d: %s", id, p)
	}
	stamp := RebindStamp(time.Now())
	if err := s.DB.SetVendorProtocolPath(ctx, id, "$.rebind_at", stamp); err != nil {
		return "", fmt.Errorf("update vendor %d: %w", id, err)
	}
	return stamp, nil
}
