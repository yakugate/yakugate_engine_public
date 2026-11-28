package pullvendor

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/yakugate/yakugate/internal/crypto"
	"github.com/yakugate/yakugate/internal/deployment"
	"github.com/yakugate/yakugate/internal/giveup"
	"github.com/yakugate/yakugate/internal/model"
	"github.com/yakugate/yakugate/internal/pulldialect"
	"github.com/yakugate/yakugate/internal/ratelimit"
)

// Taking what one fetch gives: up to n messages of the vendor's queue, those
// past their validity or out of tries refused, a long message's parts joined
// into ONE item, the text opened.

// partsWait is how long the parts of a long message wait on their queue for
// the rest of their parts (as http-vendor).
const partsWait = 5 * time.Second

// handed is one item a fetch gives: a message, or every part of a long
// message, and its text as the vendor gets it.
type handed struct {
	parts []model.Message // one for a whole message; a long message's parts in order
	text  string
}

// id is the item's id: the message's own id (its first part's), what its
// receipts name.
func (h handed) id() string { return h.parts[0].ID }

// packets is what the item costs of the vendor's rate: its SMS parts.
func (h handed) packets() int {
	n := 0
	for _, m := range h.parts {
		n += ratelimit.Packets(m.Segments, m.ConcatTotal)
	}
	return n
}

// item is the item as the dialect renders it.
func (h handed) item() pulldialect.Message {
	m := h.parts[0]
	parts := h.packets()
	if len(h.parts) > 1 && m.ConcatTotal > parts {
		parts = m.ConcatTotal
	}
	return pulldialect.Message{ID: m.ID, From: m.Sender, To: m.Destination, Text: h.text,
		Encoding: m.Encoding, Parts: parts, Priority: m.Priority, AccountID: m.AccountID,
		ValidUntil: m.ValidUntil, AcceptedAt: acceptedAt(m)}
}

// messages is every message of the items, in order.
func messagesOf(items []handed) []model.Message {
	var out []model.Message
	for _, h := range items {
		out = append(out, h.parts...)
	}
	return out
}

// acceptedAt is when the gateway accepted the message: the time in its id
// (a ULID made then), else when it was queued.
func acceptedAt(m model.Message) time.Time {
	if id, err := ulid.ParseStrict(m.ID); err == nil {
		return ulid.Time(id.Time()).UTC()
	}
	return m.CreatedAt
}

// take takes up to n of a vendor's messages, the vendor's queue split, and
// refuses at once those past their validity or out of tries (as http-vendor's
// take): the rest are to be handed out. err is the queue's: with nothing
// taken, the fetch is answered STORE_UNAVAILABLE.
func (p *Process) take(ctx context.Context, v pullVendor, n int) ([]model.Message, error) {
	if p.queue == nil || n <= 0 {
		return nil, nil
	}
	msgs, err := p.queue.ClaimSplit(ctx, v.cid, n, v.split)
	if err != nil {
		p.log.ForVendor(v.cid).Warnf("queue", "take: %v", err)
	}
	if len(msgs) == 0 {
		return nil, err
	}
	send, expired, exhausted := giveup.Sort(msgs, p.now(), &p.retries)
	if len(expired)+len(exhausted) > 0 {
		d := p.refuser()
		for _, m := range expired {
			d.Expired(ctx, m)
		}
		for _, m := range exhausted {
			d.Exhausted(ctx, m)
		}
	}
	id := deployment.ID()
	for i := range send {
		send[i].SentDeploymentID = id
	}
	return send, nil
}

// items turns the messages taken into the items to give: a whole message is
// one item; the parts of a long message are gathered (its other parts still
// queued are taken now too) and given as one item, or put back for partsWait
// when some are not there yet. A text that cannot be opened goes back as a
// try that failed (giveup.Again).
func (p *Process) items(ctx context.Context, v pullVendor, msgs []model.Message) []handed {
	var out []handed
	groups := map[string][]model.Message{}
	var order []string
	for _, m := range msgs {
		if m.ConcatTotal > 1 {
			k := concatKey(m)
			if _, seen := groups[k]; !seen {
				order = append(order, k)
			}
			groups[k] = append(groups[k], m)
			continue
		}
		text, err := p.plainBody(ctx, m.Body)
		if err != nil {
			p.log.ForVendor(v.cid).Warnf("decrypt", "decrypt %s: %v (tried again later)", m.ID, err)
			p.refuser().Again(ctx, m)
			continue
		}
		out = append(out, handed{parts: []model.Message{m}, text: text})
	}
	for _, k := range order {
		if h, ok := p.longMessage(ctx, v, groups[k]); ok {
			out = append(out, h)
		}
	}
	return out
}

// longMessage gathers one long message from the parts taken and those still
// queued, and joins its text.
func (p *Process) longMessage(ctx context.Context, v pullVendor, taken []model.Message) (handed, bool) {
	first := taken[0]
	more, err := p.queue.FetchConcatGroup(ctx, v.cid, first.AccountID, first.Sender, first.Destination,
		first.ConcatRef, first.ConcatTotal)
	parts := withParts(taken, more)
	d := p.refuser()
	if err != nil || len(parts) < first.ConcatTotal {
		if err != nil {
			p.log.ForVendor(v.cid).Warnf("concat", "concat fetch ref=%d: %v", first.ConcatRef, err)
		}
		for _, m := range parts {
			d.Later(ctx, m, partsWait)
		}
		return handed{}, false
	}
	// Each part is opened before they are joined: each is sealed by itself.
	var sb strings.Builder
	for _, m := range parts {
		plain, err := p.plainBody(ctx, m.Body)
		if err != nil {
			p.log.ForVendor(v.cid).Warnf("decrypt", "decrypt concat part %s: %v (the group is tried again later)", m.ID, err)
			for _, x := range parts {
				d.Again(ctx, x)
			}
			return handed{}, false
		}
		sb.WriteString(plain)
	}
	return handed{parts: parts, text: sb.String()}, true
}

// putBack puts messages taken and not given back on their queue, their
// attempt and round as they were (giveup.Later).
func (p *Process) putBack(ctx context.Context, msgs []model.Message) {
	d := p.refuser()
	for _, m := range msgs {
		d.Later(ctx, m, 0)
	}
}

// concatKey is one long message within a vendor queue.
func concatKey(m model.Message) string {
	return fmt.Sprintf("%d|%s|%s|%d|%d", m.AccountID, m.Sender, m.Destination, m.ConcatRef, m.ConcatTotal)
}

// withParts is the parts taken and fetched, once each, in part order.
func withParts(taken, more []model.Message) []model.Message {
	seen := map[string]bool{}
	var out []model.Message
	for _, m := range append(append([]model.Message{}, taken...), more...) {
		if !seen[m.ID] {
			seen[m.ID] = true
			out = append(out, m)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].ConcatSeq < out[j].ConcatSeq })
	return out
}

// plainBody is the text as the vendor must see it. An encrypted text with no
// way to open it is never given out (fail closed).
func (p *Process) plainBody(ctx context.Context, stored string) (string, error) {
	if p.cry == nil {
		if crypto.IsCiphertext(stored) {
			return "", errors.New("encrypted body, but encryption failed to start in this process")
		}
		return stored, nil
	}
	return p.cry.Decrypt(ctx, stored)
}
