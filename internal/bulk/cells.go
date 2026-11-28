package bulk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/yakugate/yakugate/internal/crypto"
)

// Opener opens a sealed text (crypto.Service).
type Opener interface {
	Decrypt(ctx context.Context, ciphertext string) (string, error)
}

// ErrNoOpener: a sealed cell and no encryption on this gateway (fail
// closed: the row is not prepared).
var ErrNoOpener = errors.New("a sealed cell and no encryption on this gateway")

// OpenCells reads bulk_upload.cells in each form it is written (19 Nov 2026):
//
//   - a JSON array of texts, each plain or sealed on its own (the contacts
//     of the groups, which bulk-prep seals cell by cell);
//   - a JSON string holding a ciphertext: the row's JSON array of texts
//     sealed whole (the Admin API's upload for a company whose text is
//     sealed: POST /admin/encrypt/batch of JSON.stringify(cells), stored as
//     JSON.stringify(ciphertext));
//   - anything else: one cell, as it is.
func OpenCells(ctx context.Context, o Opener, raw string) ([]string, error) {
	var whole string
	if json.Unmarshal([]byte(raw), &whole) == nil && crypto.IsCiphertext(whole) {
		if o == nil {
			return nil, ErrNoOpener
		}
		plain, err := o.Decrypt(ctx, whole)
		if err != nil {
			return nil, fmt.Errorf("a sealed row cannot be opened: %w", err)
		}
		raw = plain
	}
	var cells []string
	if err := json.Unmarshal([]byte(raw), &cells); err != nil {
		return []string{raw}, nil // a row that is not a list of texts: one cell
	}
	for i, v := range cells {
		if !crypto.IsCiphertext(v) {
			continue
		}
		if o == nil {
			return nil, ErrNoOpener
		}
		plain, err := o.Decrypt(ctx, v)
		if err != nil {
			return nil, fmt.Errorf("a sealed cell cannot be opened: %w", err)
		}
		cells[i] = plain
	}
	return cells, nil
}
