// Package doorlogtest gives a role's tests a door refusal log that keeps its
// rows in memory.
package doorlogtest

import (
	"context"
	"net/http"
	"sync"
	"testing"

	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/doorlog"
)

// Rows are the rows a test's log wrote.
type Rows struct {
	mu   sync.Mutex
	rows []dal.DoorReject
	log  *doorlog.Log
}

// WriteDoorRejects keeps the rows (dal.DoorRejectRows).
func (k *Rows) WriteDoorRejects(_ context.Context, rows []dal.DoorReject, _ bool) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.rows = append(k.rows, rows...)
	return nil
}

// Use makes a log in memory the process's for the test, put back after it.
func Use(t *testing.T) *Rows {
	t.Helper()
	k := &Rows{}
	k.log = doorlog.New(k, doorlog.Masking{
		Headers: func(http.Header, string, []string) string { return "Host: test" },
		Query:   func(q string, _ []string) string { return q },
		Body:    func(b []byte, _ []string) []byte { return b },
	}, nil)
	before := doorlog.Swap(k.log)
	t.Cleanup(func() { doorlog.Swap(before) })
	return k
}

// All writes out what waits and gives every row.
func (k *Rows) All() []dal.DoorReject {
	k.log.Close()
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]dal.DoorReject(nil), k.rows...)
}

// Find is the row of a reason code, ok=false when there is none.
func Find(rows []dal.DoorReject, code string) (dal.DoorReject, bool) {
	for _, r := range rows {
		if r.ReasonCode == code {
			return r, true
		}
	}
	return dal.DoorReject{}, false
}
