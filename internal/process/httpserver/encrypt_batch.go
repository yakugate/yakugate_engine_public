package httpserver

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// POST /admin/encrypt/batch {company_id, account_id?, values: [text]} →
// {ciphertexts: [text]} (19 Nov 2026, bulk campaigns): the twin of
// /admin/decrypt/batch, for the Admin API to seal the rows of a file it
// stores for a company whose message text is sealed (body_privacy
// all_encrypted). Each value is sealed under the key a message of the
// company is sealed under (the company's KMS key, else the gateway key's
// per-account key of account_id, 0 when not given), in order.
//
// Fail closed: no encryption on this gateway, or any value that cannot be
// sealed, is 503 ENCRYPTION_UNAVAILABLE and nothing comes back — a row is
// never stored plain. Same admin gate as the decrypt batch, and like it not
// audited per call (one audit row per uploaded chunk would bury the real
// ones; the Admin API audits the upload itself). At most maxEncryptBatch
// values a call: an upload chunk (5,000 rows).
//
// The Admin API stores each ciphertext as a JSON string in bulk_upload.cells
// (its value is the row's cells as a JSON array of texts); bulk-prep reads
// that form with bulk.OpenCells.

const (
	maxEncryptBatch      = 5000
	maxEncryptBatchBytes = 64 << 20 // an upload chunk of long rows
)

type encryptBatchRequest struct {
	CompanyID int64    `json:"company_id"`
	AccountID int64    `json:"account_id"`
	Values    []string `json:"values"`
}

type encryptBatchResponse struct {
	Ciphertexts []string `json:"ciphertexts"`
}

func (p *Process) handleEncryptBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var req encryptBatchRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, maxEncryptBatchBytes)).Decode(&req); err != nil {
		writeJSON(w, 400, map[string]string{"error": "INVALID_REQUEST: " + err.Error()})
		return
	}
	if req.CompanyID <= 0 {
		writeJSON(w, 400, map[string]string{"error": "INVALID_REQUEST: company_id is required"})
		return
	}
	if len(req.Values) > maxEncryptBatch {
		writeJSON(w, 400, map[string]string{"error": fmt.Sprintf("INVALID_REQUEST: at most %d values per call", maxEncryptBatch)})
		return
	}
	if p.cry == nil {
		writeJSON(w, 503, map[string]string{"error": "ENCRYPTION_UNAVAILABLE", "message": "this gateway has no encryption: nothing was sealed"})
		return
	}
	out := encryptBatchResponse{Ciphertexts: make([]string, len(req.Values))}
	for i, v := range req.Values {
		ct, err := p.cry.Encrypt(r.Context(), req.AccountID, req.CompanyID, v)
		if err != nil {
			writeJSON(w, 503, map[string]string{"error": "ENCRYPTION_UNAVAILABLE",
				"message": fmt.Sprintf("value %d could not be sealed (%v): nothing was sealed", i, err)})
			return
		}
		out.Ciphertexts[i] = ct
	}
	writeJSON(w, 200, out)
}
