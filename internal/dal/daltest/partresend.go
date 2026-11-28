package daltest

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/yakugate/yakugate/internal/dal"
)

// RunPartResends is the contract of the records of long messages' parts
// waiting to be sent again (dal/partresend.go): a and b are two gateways'
// stores on one database.
func RunPartResends(t *testing.T, a, b dal.PartResends) {
	ctx := context.Background()
	vendor := time.Now().UnixNano()%1_000_000_000 + 1
	id := func(n int) string { // a ULID-wide id, distinct each run
		s := strconv.FormatInt(vendor, 36) + "P" + strconv.Itoa(n)
		for len(s) < 26 {
			s += "0"
		}
		return s[:26]
	}
	now := time.Now().Truncate(time.Millisecond)
	t.Run("a record whose claim time is ahead is not taken", func(t *testing.T) {
		if err := a.Save(ctx, dal.PartResend{MsgID: id(1), VendorID: vendor, Owner: "gw-a", ClaimUntil: now.Add(time.Minute), State: []byte(`{"n":1}`)}); err != nil {
			t.Fatal(err)
		}
		got, err := b.Claim(ctx, vendor, "gw-b", now, now.Add(time.Minute), 10)
		if err != nil || len(got) != 0 {
			t.Fatalf("claimed %+v (%v), want none", got, err)
		}
	})
	t.Run("once it has passed, one gateway takes it, with its state", func(t *testing.T) {
		if err := a.Save(ctx, dal.PartResend{MsgID: id(1), VendorID: vendor, Owner: "gw-a", ClaimUntil: now.Add(-time.Second), State: []byte(`{"n":2}`)}); err != nil {
			t.Fatal(err)
		}
		got, err := b.Claim(ctx, vendor, "gw-b", now, now.Add(time.Minute), 10)
		if err != nil || len(got) != 1 || got[0].MsgID != id(1) || string(got[0].State) != `{"n":2}` {
			t.Fatalf("claimed %+v (%v), want the record, saved over", got, err)
		}
		again, err := a.Claim(ctx, vendor, "gw-a", now, now.Add(time.Minute), 10)
		if err != nil || len(again) != 0 {
			t.Fatalf("taken twice: %+v (%v)", again, err)
		}
	})
	t.Run("another vendor's records are not seen; n bounds a claim", func(t *testing.T) {
		for i := 2; i <= 4; i++ {
			if err := a.Save(ctx, dal.PartResend{MsgID: id(i), VendorID: vendor, Owner: "gw-a", ClaimUntil: now.Add(-time.Second), State: []byte(`{}`)}); err != nil {
				t.Fatal(err)
			}
		}
		if got, _ := b.Claim(ctx, vendor+1, "gw-b", now, now.Add(time.Minute), 10); len(got) != 0 {
			t.Fatalf("another vendor's: %+v", got)
		}
		if got, err := b.Claim(ctx, vendor, "gw-b", now, now.Add(time.Minute), 2); err != nil || len(got) != 2 {
			t.Fatalf("claimed %d (%v), want 2", len(got), err)
		}
	})
	t.Run("a dropped record is gone", func(t *testing.T) {
		for i := 1; i <= 4; i++ {
			if err := a.Drop(ctx, vendor, id(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.Drop(ctx, vendor, id(9)); err != nil {
			t.Fatalf("dropping none: %v", err)
		}
		if got, _ := b.Claim(ctx, vendor, "gw-b", now.Add(time.Hour), now.Add(2*time.Hour), 10); len(got) != 0 {
			t.Fatalf("after drop: %+v", got)
		}
	})
}
