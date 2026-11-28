package wire

import (
	"net/http"

	"github.com/yakugate/yakugate/internal/dal"
)

// CapBuf keeps the first Max bytes written to it; Cut says more came.
type CapBuf struct {
	B   []byte
	Max int
	Cut bool
}

func (c *CapBuf) Write(p []byte) (int, error) {
	if room := c.Max - len(c.B); room > 0 {
		if len(p) > room {
			c.B = append(c.B, p[:room]...)
			c.Cut = true
		} else {
			c.B = append(c.B, p...)
		}
	} else if len(p) > 0 {
		c.Cut = true
	}
	return len(p), nil
}

// TapWriter passes an answer on and keeps its status and first
// dal.WireRespCap bytes.
type TapWriter struct {
	http.ResponseWriter
	Status int
	Body   CapBuf
}

// NewTapWriter taps w.
func NewTapWriter(w http.ResponseWriter) *TapWriter {
	return &TapWriter{ResponseWriter: w, Body: CapBuf{Max: dal.WireRespCap}}
}

func (w *TapWriter) WriteHeader(code int) {
	if w.Status == 0 {
		w.Status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *TapWriter) Write(p []byte) (int, error) {
	if w.Status == 0 {
		w.Status = http.StatusOK
	}
	_, _ = w.Body.Write(p)
	return w.ResponseWriter.Write(p)
}
