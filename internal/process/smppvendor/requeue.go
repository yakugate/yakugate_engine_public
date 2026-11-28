package smppvendor

import (
	"context"
	"time"

	"github.com/yakugate/yakugate/internal/giveup"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/queues"
)

// A take removes what it takes from the vendor's queue (issue 22 of the
// design audit, 27 Oct 2026): nothing is leased, so a message is never "the
// queue's again when its lease ends". What this role takes and does not send
// is put back here, by name:
//   - taken and never put on the wire (a session that ended or held it too
//     long, a window with no room for every part, a write that failed): back
//     at once, its attempt as it was (putBack);
//   - sent and not taken by the vendor now (an SMPP "try again" or throttle,
//     a submit never answered, a bind that dropped before the answer): one
//     more attempt, then back after its gap — or refused when its tries are
//     used up (tryAgain). A bind that dropped is a timeout (Saleem, 16 Nov
//     2026): its answer is still taken on the next bind for one more
//     response timeout, then the message is tried again (line.go).
// A message past its validity or out of tries is refused when it is taken
// (refuseAtTake, internal/giveup).

// The queue store's take, put-back and enqueue (mysql.Store and redis.Store
// have them; a test's fake queue may not).
type splitTaker interface {
	ClaimSplit(ctx context.Context, vendor string, n int, mode queues.Mode) ([]model.Message, error)
}

type returner interface {
	Return(ctx context.Context, ms ...model.Message) error
}

type enqueuer interface {
	Enqueue(ctx context.Context, m model.Message) error
}

// putTimeout bounds a put-back, which also runs as a session ends.
const putTimeout = 5 * time.Second

// putBack returns messages taken and not sent to their queues, ready now.
func (p *Process) putBack(ctx context.Context, cid string, ms []model.Message) {
	if len(ms) == 0 {
		return
	}
	r, ok := p.queue.(returner)
	if !ok {
		return
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), putTimeout)
	defer cancel()
	if err := r.Return(cctx, ms...); err != nil {
		p.log.ForVendor(cid).Warnf("queue", "LOST: %d message(s) taken and not sent could not be put back on the queue: %v", len(ms), err)
	}
}

// heldMsgs are the messages of held sends.
func heldMsgs(hs []heldMsg) []model.Message {
	out := make([]model.Message, len(hs))
	for i, h := range hs {
		out[i] = h.msg
	}
	return out
}

// tryAgain counts one more try of a message the vendor did not take now and
// puts it back after its rule's wait, or refuses it when its rule's retries
// are used up (giveup.Deps.Again).
func (p *Process) tryAgain(ctx context.Context, v vendorConn, m model.Message) {
	p.refuser().Again(ctx, m)
}

// refuser refuses messages at the take, with this role's record, receipt and
// billing paths.
func (p *Process) refuser() giveup.Deps {
	d := giveup.Deps{Rec: p.rec(), Push: p.svc.Pusher(), Bill: p.bill, Policies: p.policies, Retries: &p.retries, Logf: p.log.Printf}
	if q, ok := p.queue.(enqueuer); ok {
		d.Requeue = q.Enqueue
	}
	return d
}

// take takes up to n of a vendor's messages, its rate split between its
// queues the vendor's way, and refuses at once those past their validity or
// out of tries: the rest are to be sent.
func (p *Process) take(ctx context.Context, v vendorConn, n int) ([]model.Message, error) {
	var msgs []model.Message
	var err error
	if st, ok := p.queue.(splitTaker); ok {
		msgs, err = st.ClaimSplit(ctx, v.cid, n, v.split)
	} else {
		msgs, err = p.queue.Claim(ctx, v.cid, n)
	}
	if len(msgs) == 0 {
		return nil, err
	}
	send, expired, exhausted := giveup.Sort(msgs, time.Now(), &p.retries)
	if len(expired)+len(exhausted) > 0 {
		d := p.refuser()
		for _, m := range expired {
			d.Expired(ctx, m)
		}
		for _, m := range exhausted {
			d.Exhausted(ctx, m)
		}
	}
	return send, err
}

// lateKeep is how long a send that timed out is kept for a late answer: one
// more response timeout. After it the message is tried again (tryAgain).
func lateKeep(respTimeout time.Duration) time.Duration { return respTimeout }
