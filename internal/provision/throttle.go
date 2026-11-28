package provision

// A vendor's throttle settings at the console's door (25 Nov 2026). The rules
// are vendortps.go's; the Admin API's twin is routes/resources.js
// (assertVendorThrottle). Change together.

import (
	"context"
	"fmt"
	"strings"

	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/throttlectl"
)

// setVendorThrottle changes one of a vendor's throttle settings.
func (s Store) setVendorThrottle(ctx context.Context, id int64, key, value string) error {
	cur, err := s.DB.VendorThrottle(ctx, id)
	if err != nil {
		return refusef("there is no vendor #%d", id)
	}
	switch strings.ToLower(cur.Kind) {
	case "smpp", "http", "soap":
	default:
		return refusef("what a throttle does is for SMPP and HTTP vendors — a %s vendor is not sent to", cur.Kind)
	}
	stored := throttlectl.Parse(cur.Protocol, cur.PauseSec)
	mode, minTPS := stored.Mode, stored.MinTPS

	var path string
	var v any
	switch key {
	case "throttle_pause_sec":
		n, err := CleanThrottlePause(value)
		if err != nil {
			return err
		}
		if err := s.DB.SetVendorThrottlePause(ctx, id, n); err != nil {
			return fmt.Errorf("update vendor %d: %w", id, err)
		}
		return nil
	case "throttle_mode":
		w, err := CleanThrottleMode(value)
		if err != nil {
			return err
		}
		path, v, mode = "$.throttle_mode", w, w
	case "throttle_step_pct":
		n, err := CleanThrottleStep(value)
		if err != nil {
			return err
		}
		path, v = "$.throttle_step_pct", n
	case "throttle_observe_sec":
		n, err := CleanThrottleObserve(value)
		if err != nil {
			return err
		}
		path, v = "$.throttle_observe_sec", n
	case "throttle_min_tps":
		n, err := CleanThrottleMinTPS(value)
		if err != nil {
			return err
		}
		path, v, minTPS = "$.throttle_min_tps", n, n
	}
	if mode == throttlectl.ModeReduce && (key == "throttle_mode" || key == "throttle_min_tps") {
		deps, err := deployment.Parse(cur.Deployments)
		if err != nil {
			return refusef("its deployments cannot be read (%v) — fix them before choosing reduce", err)
		}
		if err := CheckThrottleReduce(deps, minTPS); err != nil {
			return err
		}
	}
	if err := s.DB.SetVendorProtocolPath(ctx, id, path, v); err != nil {
		return fmt.Errorf("update vendor %d: %w", id, err)
	}
	return nil
}
