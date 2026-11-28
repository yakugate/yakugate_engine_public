package mysql

// The login block history (config/0178, 12 Nov 2026): the gateway's own
// record of every block it makes and lifts. Never deleted.

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

var (
	stBlockStarted = EngineStmts.Add("block_history.started", `
		INSERT INTO login_block_history (block_ref, kind, reason, value, hint, account, address, tried, door, vendor,
		  level, lasts_sec, shared, deployment_id, role, host, started_at, until_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, false)
	stBlocksLifted = EngineStmts.Add("block_history.lifted", `
		UPDATE login_block_history
		   SET lifted_at = ?, lift_via = ?, lifted_by = ?, lift_reason = ?, lifted_on = ?
		 WHERE block_ref IN (?,?,?,?,?,?,?,?) AND lifted_at IS NULL AND until_at > ?
		   AND deployment_id = ? AND (shared = 1 OR role = ?)`, false)
)

// BlockHistory is dal.BlockHistory on the config store.
type BlockHistory struct{ db *sql.DB }

var _ dal.BlockHistory = (*BlockHistory)(nil)

func blockText(s string, n int) any {
	if s == "" {
		return nil
	}
	if len(s) > n {
		return s[:n]
	}
	return s
}

func blockTriedJSON(t []string) any {
	if len(t) == 0 {
		return nil
	}
	b, err := json.Marshal(t)
	if err != nil {
		return nil
	}
	return string(b)
}

// BlockStarted writes one block.
func (h *BlockHistory) BlockStarted(ctx context.Context, b dal.BlockStart) error {
	var lasts any
	if b.Lasts > 0 {
		lasts = int64(b.Lasts / time.Second)
	}
	level := b.Level
	if level < 1 {
		level = 1
	} else if level > 255 {
		level = 255
	}
	_, err := h.db.ExecContext(ctx, stBlockStarted.SQL, b.Ref, blockText(b.Kind, 16), blockText(b.Reason, 16), blockText(b.Value, 190), blockText(b.Hint, 64),
		blockText(b.Account, 64), blockText(b.Address, 64), blockTriedJSON(b.Tried), blockText(b.Door, 8), blockText(b.Vendor, 64), level, lasts, boolInt(b.Shared),
		b.Deployment, blockText(b.Role, 32), blockText(b.Host, 128), b.Started.UTC(), b.Until.UTC())
	return err
}

// BlocksLifted marks the blocks of l.Refs that hold still as lifted.
func (h *BlockHistory) BlocksLifted(ctx context.Context, l dal.BlockLift) (int64, error) {
	refs := make([]any, dal.BlockLiftMost)
	n := 0
	for _, r := range l.Refs {
		if r = strings.TrimSpace(r); r != "" && n < dal.BlockLiftMost {
			refs[n] = r
			n++
		}
	}
	if n == 0 {
		return 0, nil
	}
	for i := n; i < len(refs); i++ {
		refs[i] = ""
	}
	at := l.At.UTC()
	args := append([]any{at, blockText(l.Via, 16), blockText(l.By, 190), blockText(l.Reason, 255), blockText(l.Deployment, 64)}, refs...)
	args = append(args, at, l.Deployment, l.Role)
	res, err := h.db.ExecContext(ctx, stBlocksLifted.SQL, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
