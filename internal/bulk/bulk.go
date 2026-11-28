// Package bulk holds the rules of bulk campaigns that need no database and no
// network (Saleem, 19 Nov 2026; build-spec.md in the portal repo's
// products_docs/engineering/bulk-campaigns): the text's key for the duplicate
// rule, the campaign's states and the moves between them, the send slot of a
// row under an hourly spread and its validity, the campaign quiet window, the
// pacing of a run, and which gateway may prepare or send a campaign.
//
// The two roles that do the work are internal/process/bulkprep and
// internal/process/bulkrun; the data is reached through dal.BulkCampaigns
// (the config store) and dal.CampaignStore (the campaign store).
package bulk

import (
	"crypto/sha256"
	"encoding/hex"

	"golang.org/x/text/unicode/norm"
)

// TextHash is the key of a final text for the duplicate rule: the SHA-256, in
// lower-case hex, of the text's UTF-8 bytes after Unicode NFC normalisation.
// Nothing else is changed (spaces, case and new lines all count). A duplicate
// is the same number with the same text hash (bulk_rows UNIQUE (campaign_id,
// msisdn, text_hash)). Written twice: the Admin API's services/campaignRows.js
// textHash; shared cases sqa/e2e/shared/bulk-text-hash-vectors.json.
func TextHash(text string) string {
	sum := sha256.Sum256([]byte(norm.NFC.String(text)))
	return hex.EncodeToString(sum[:])
}
