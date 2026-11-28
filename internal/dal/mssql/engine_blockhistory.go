package mssql

// The login block history (config/0178, 12 Nov 2026) on SQL Server, made like
// internal/dal/mysql/engine_blockhistory.go.

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

var (
	stBlockStarted = addEngine("block_history.started", `
		INSERT INTO login_block_history (block_ref, kind, reason, value, hint, account, address, tried, door, vendor,
		  level, lasts_sec, shared, deployment_id, role, host, started_at, until_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	stBlocksLifted = addEngine("block_history.lifted", `
		UPDATE login_block_history
		   SET lifted_at = ?, lift_via = ?, lifted_by = ?, lift_reason = ?, lifted_on = ?
		 WHERE block_ref IN (?,?,?,?,?,?,?,?) AND lifted_at IS NULL AND until_at > ?
		   AND deployment_id = ? AND (shared = 1 OR role = ?)`)
)

// BlockHistory is dal.BlockHistory on the config store.
type BlockHistory struct{ db *sql.DB }

var _ dal.BlockHistory = (*BlockHistory)(nil)

func bhText(s string, n int) any {
	if s == "" {
		return nil
	}
	if len([]rune(s)) > n {
		s = string([]rune(s)[:n])
	}
	return s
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
	}
	var tried any
	if len(b.Tried) > 0 {
		if j, err := json.Marshal(b.Tried); err == nil {
			tried = string(j)
		}
	}
	shared := 0
	if b.Shared {
		shared = 1
	}
	_, err := h.db.ExecContext(ctx, stBlockStarted.SQL, Varchar(b.Ref), bhText(b.Kind, 16), bhText(b.Reason, 16), bhText(b.Value, 190),
		bhText(b.Hint, 64), bhText(b.Account, 64), bhText(b.Address, 64), tried, bhText(b.Door, 8), bhText(b.Vendor, 64), level, lasts,
		shared, b.Deployment, bhText(b.Role, 32), bhText(b.Host, 128), Time(b.Started.UTC()), Time(b.Until.UTC()))
	return err
}

// BlocksLifted marks the blocks of l.Refs that hold still as lifted.
func (h *BlockHistory) BlocksLifted(ctx context.Context, l dal.BlockLift) (int64, error) {
	refs := make([]any, dal.BlockLiftMost)
	n := 0
	for _, r := range l.Refs {
		if r = strings.TrimSpace(r); r != "" && n < dal.BlockLiftMost {
			refs[n] = Varchar(r)
			n++
		}
	}
	if n == 0 {
		return 0, nil
	}
	for i := n; i < len(refs); i++ {
		refs[i] = Varchar("")
	}
	at := Time(l.At.UTC())
	args := append([]any{at, bhText(l.Via, 16), bhText(l.By, 190), bhText(l.Reason, 255), bhText(l.Deployment, 64)}, refs...)
	args = append(args, at, l.Deployment, l.Role)
	res, err := h.db.ExecContext(ctx, stBlocksLifted.SQL, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
