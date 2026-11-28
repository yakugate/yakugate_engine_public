package billing

import "context"

// QueueEvents puts money events on the billing queue and moves no balance:
// a bulk campaign's message, whose price was held when the campaign was
// approved (19 Nov 2026). The usage books get the events; the balance moved
// once, at the hold (pipeline.EventQueuer).
func (r *RedisReserver) QueueEvents(ctx context.Context, companyID int64, evs []Event) error {
	return r.book.Queue(ctx, companyID, evs)
}

// QueueEvents: see RedisReserver.QueueEvents. Without Redis the queue is a
// table of the config store; the balance of record does not move.
func (r *SQLReserver) QueueEvents(ctx context.Context, companyID int64, evs []Event) error {
	return r.book.Queue(ctx, companyID, evs)
}
