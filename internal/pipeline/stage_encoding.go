package pipeline

import (
	"context"
	"strconv"
	"sync"

	"github.com/yakugate/yakugate/lib/encoding"
)

// maxSegments caps concatenated SMS at YAKU_MAX_SEGMENTS parts (default 10) —
// a long-message flood is still one request but shouldn't fan out into an
// unbounded number of PDUs/vendor calls. [SCOPE P1-09]
//
// Read on first use, never when the program loads (Raza, 26 Nov 2026): a role
// reads yakugate.config in main(), after every package-level var is set, so a
// value read at load time saw only real environment variables and production's
// YAKU_MAX_SEGMENTS=15 in the file was ignored (MT stopped at 10).
var maxSegments = sync.OnceValue(func() int { return envInt("YAKU_MAX_SEGMENTS", 10) })

// --- stage 9/18: encoding + gsm7 flag (recompute segments) --- [SCOPE P1-09]
type encodingStage struct{}

func (encodingStage) Name() string { return "encoding" }
func (encodingStage) Run(_ context.Context, e *Envelope) *Reject {
	enc, segs, err := encoding.Plan(e.Msg.Body, e.Msg.Gsm7)
	if err != nil {
		return reject(400, "ENCODING_MISMATCH")
	}
	if max := maxSegments(); segs > max {
		return reject(400, "MESSAGE_TOO_LONG: exceeds "+strconv.Itoa(max)+" segments")
	}
	e.Msg.Encoding, e.Msg.Segments = enc, segs
	return nil
}
