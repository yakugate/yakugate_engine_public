package dal

import (
	"context"
	"time"
)

// The doors' refused calls (hot/0093, Saleem 24 Nov 2026: "rejects on mo and
// dlr or pull are not shown anywhere, how will we debug"): every call a
// vendor's DLR, MO or pull door refused before it was read is a row of
// door_rejects_0_<YYYYMMDD>, written off the request path in batches
// (internal/doorlog), through the DB worker in worker mode.

// The doors.
const (
	DoorDLR  = "dlr"
	DoorMO   = "mo"
	DoorPull = "pull"
)

// Why a door refused a call: the reason codes of door_rejects.reason_code.
// The vendor is never told which; the row and the portal are.
const (
	DoorIPThrottled   = "IP_THROTTLED"       // the address failed too often: throttled (429)
	DoorSprayBlocked  = "SPRAY_BLOCKED"      // the address tried many doors: blocked (429)
	DoorLocked        = "DOOR_LOCKED"        // the door failed too often: locked (429)
	DoorRateLimited   = "RATE_LIMITED"       // over the door's callbacks a second (429)
	DoorOff           = "DOOR_OFF"           // the door is switched off (403)
	DoorNotConfigured = "NOT_CONFIGURED"     // the door has no credential and no IP list (403)
	DoorIPNotAllowed  = "IP_NOT_ALLOWED"     // the address is not on the door's list (403)
	DoorAuthFailed    = "AUTH_FAILED"        // the credential is missing or wrong (403)
	DoorUnknownPath   = "UNKNOWN_PATH"       // no door answers this path (404)
	DoorUnknownVendor = "UNKNOWN_VENDOR"     // the path names no vendor we know (404)
	DoorMethod        = "METHOD_NOT_ALLOWED" // a method the door does not take (405)
	DoorNotLoaded     = "NOT_LOADED"         // the doors were not loaded yet (503)
	DoorUnreadable    = "UNREADABLE"         // an MO the door could not read
	DoorMalformed     = "MALFORMED_REQUEST"  // the HTTP server refused it before any door read it (400, 431, …)
)

// DoorReject is one row of door_rejects_: a refused call in full (Calls 1,
// its request kept), or the refused calls of one minute folded into one
// (Calls N, FirstAt / LastAt, no request).
type DoorReject struct {
	RejectID   string    `json:"r"`
	At         time.Time `json:"at"`
	Door       string    `json:"d"`
	VendorID   int64     `json:"v,omitempty"`
	VendorCID  string    `json:"vc,omitempty"`
	Method     string    `json:"mt,omitempty"`
	Path       string    `json:"p,omitempty"`
	Query      string    `json:"q,omitempty"` // the query string, secrets masked
	IP         string    `json:"ip,omitempty"`
	HTTPStatus int       `json:"hs"`
	ReasonCode string    `json:"rc"`
	Reason     string    `json:"rs,omitempty"`
	Calls      int       `json:"n"`
	FirstAt    time.Time `json:"fa,omitempty"`
	LastAt     time.Time `json:"la,omitempty"`
	ReqHeaders string    `json:"qh,omitempty"`
	ReqBody    string    `json:"qb,omitempty"`
	ReqCut     bool      `json:"qc,omitempty"`
	Deployment string    `json:"dp,omitempty"`
}

// DoorRejectRows writes door_rejects rows: the record store (both SQL DALs),
// or the record queue in worker mode. once: a write that may be a repeat
// (the DB worker after a crash) leaves out the rows that are there.
type DoorRejectRows interface {
	WriteDoorRejects(ctx context.Context, rows []DoorReject, once bool) error
}
