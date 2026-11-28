package dal

import (
	"context"
	"time"
)

// The login block history (config/0178; Saleem, 12 Nov 2026: "keep history
// of unblocks whether auto or from portal", "dont auto delete"): one row a
// block, written by the gateway the moment it blocks, marked when it lifts the
// block on a person's word. A block not lifted ended by itself at its Until.

// BlockStart is one block as it starts.
type BlockStart struct {
	Ref     string // lockout.Ref of the block's key: GET /admin/blocks names it so
	Kind    string // login | smpp | token | address | door | other
	Reason  string // address: failures | guessing
	Value   string // the login, the address, or the door ("vendor:kind"); "" for a token
	Hint    string // a token: who it says it is
	Account string // the account, when the attempts named one we have
	Address string // where the attempt that started it came from
	Tried   []string
	Door    string // http | smpp | dlr | mo
	Vendor  string // a vendor door's vendor (cid)
	Level   int
	Lasts   time.Duration
	// Shared: every process of the deployment sees the block (Redis).
	Shared                 bool
	Deployment, Role, Host string
	Started, Until         time.Time
}

// BlockLift is a lift of blocks by their references, on one deployment: by
// a person through the Admin API (Via "portal") or the admin key alone
// ("admin_key"). Role: the lifting process; a block not Shared is lifted
// only on the process that held it.
type BlockLift struct {
	Refs             []string
	Deployment, Role string
	At               time.Time
	Via, By, Reason  string
}

// BlockLiftMost is how many references one lift names at most.
const BlockLiftMost = 8

// BlockHistory writes the history.
type BlockHistory interface {
	BlockStarted(ctx context.Context, b BlockStart) error
	// BlocksLifted marks the blocks of refs that hold still on the
	// deployment as lifted; it answers how many it marked.
	BlocksLifted(ctx context.Context, l BlockLift) (int64, error)
}
