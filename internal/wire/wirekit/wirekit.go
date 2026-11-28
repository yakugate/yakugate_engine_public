// Package wirekit hands the wire log (internal/wire) the SMPP codec and the
// HTTP call masking it borrows from the vendor edge. Imported for its effect
// by cmd/yakugate, and by the tests that keep wire rows:
//
//	import _ "github.com/yakugate/yakugate/internal/wire/wirekit"
//
// It sits in the vendor-edge lane, beside the code it hands over; the wire
// log itself is in the shared group (internal/lanes).
package wirekit

import (
	"github.com/yakugate/yakugate/internal/vendors/httpadapter"
	"github.com/yakugate/yakugate/internal/wire"
	"github.com/yakugate/yakugate/lib/smpp/pdu"
)

func init() {
	wire.UseKit(wire.Kit{
		Head: func(frame []byte) (uint32, uint32, uint32, bool) {
			h, ok := pdu.Head(frame)
			return h.CommandID, h.CommandStatus, h.SequenceNumber, ok
		},
		CommandName: pdu.CommandName,
		Inspect:     pdu.Inspect,
		Redact:      pdu.Redact,
		SecretName:  httpadapter.SecretName.MatchString,
		Masked:      httpadapter.MaskedSecret,
		MaskHeaders: httpadapter.MaskHeaders,
		MaskURL:     httpadapter.MaskURL,
		MaskBody:    httpadapter.MaskBody,
	})
}
