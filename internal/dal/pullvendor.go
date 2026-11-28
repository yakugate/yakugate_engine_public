package dal

import (
	"context"

	"github.com/yakugate/yakugate/internal/model"
)

// Pull vendors (Saleem, 23 Nov 2026): a vendor of transport "pull" fetches our
// messages from its door on the pull-vendor role. Its waiting messages are
// kept in the store its protocol_config.pull_store names: "" = where this
// install's queues are, "database" = the install's SQL queue database,
// "redis" = the queue Redis, whatever YAKU_QUEUE_BACKEND says
// (internal/provision/pullvendor.go).

// PullVendorRow is one active pull vendor; the JSON columns as text.
type PullVendorRow struct {
	ID, CompanyID                 int64
	CID, Name                     string
	ProtocolConfig, Deployments   string // vendors.protocol_config, vendors.deployments
	DLRConfig                     string // vendors.dlr_config (its receipts settings)
	DownAfterSec, RecheckAfterSec int
	OwnIntermediate               int
}

// PullVendorRows reads the pull vendors. A separate interface so the other
// roles' fakes of VendorRows need not grow.
type PullVendorRows interface {
	// PullVendors is the active pull vendors placed on the deployment named
	// (deployment.SQLFilter's rule, as HTTPVendors); its error is also a read
	// cut short part way.
	PullVendors(ctx context.Context, deploymentID string, each func(PullVendorRow, error)) error
	// PullStores is every pull vendor's pull_store by cid, whatever its
	// status or deployment (a message may wait for a paused one): "",
	// "database" or "redis", trimmed and lower-cased.
	PullStores(ctx context.Context) (map[string]string, error)
}

// QueueDropper takes one waiting message off a vendor's queue: the one
// m.QueueItem (Redis) or its row (SQL) names, as PeekMovable gave it. It is
// half of a move between two stores (the other half is the new store's
// HandInQueued). false = it had already left (taken, sent, moved).
type QueueDropper interface {
	DropQueued(ctx context.Context, vendor string, m model.Message) (bool, error)
}
