package bulkprep

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/yakugate/yakugate/internal/bulk"
	"github.com/yakugate/yakugate/internal/dal"
	"github.com/yakugate/yakugate/internal/pipeline"
	"github.com/yakugate/yakugate/internal/refdata"
)

// How one campaign's batches go through (20 Nov 2026, Saleem: "why does
// processing take so long?" — about 940 rows a second, a query or two a row,
// one batch after another). Three parts, so that the slow part, judging each
// row (dry run, lookups, price), runs on several batches at once while what
// must stay in order stays in order:
//
//   - one reader takes the batches in file and line order, reads each row's
//     number and text, and finds its duplicates: a key already among the
//     campaign's rows is a duplicate now (one query a batch); a key that a
//     row read before it has, and that row not written yet, is "pending";
//   - YAKU_BULK_PREP_PARALLEL workers judge the other rows, each batch by
//     one worker in its rows' order, with a dry run of its own and the
//     batch's numbers read from our HLR data in one go;
//   - one writer takes the batches back in their order and does what it
//     always did: a pending row is a duplicate when the row before it was
//     kept (else judged there), paid lookups are charged in the rows' order
//     under the charge mark, seqs are given, and the batch is written with
//     its checkpoint in one transaction.
//
// So the first row of a key is the one kept, across files and groups and
// against rows prepared before; a stop (role, money, the job lost, the
// campaign moved on) is taken at a batch's end, or inside it for money, as
// before; and the reader is never more than parallel + 1 batches ahead.

// item is one uploaded row on its way through a batch.
type item struct {
	u   dal.BulkUpload
	src dal.BulkDrop // where it came from (its raw number): a drop of it is this with a reason
	err error        // it could not be read or judged: the batch stops there

	cells        []string
	number, text string
	key          dal.BulkKey

	// pending: a row read before it has its key and was not written when it
	// was read; the writer decides. counted: it holds a count in the run's
	// inflight keys.
	pending, counted bool

	// What it became: a drop (read: bad number, bad template, a duplicate
	// of a row written before; judged: refused by the dry run), or a row
	// ready to send and its paid lookup.
	drop *dal.BulkDrop
	row  *dal.BulkRow
	lk   *paidLookup
}

// work is one batch: its place in the order, its rows; or the end of the
// uploaded rows, or a fault reading them.
type work struct {
	n     int64
	items []item
	end   bool
	err   error
}

// looksUpData says the account's numbers are looked up in our HLR data (its
// HLR check is on and its order has the data step): only then is a batch's
// numbers read in one go.
func looksUpData(a *refdata.Account) bool {
	if a == nil || !a.HLRDBCheck {
		return false
	}
	order := a.HLROrder
	if order == nil {
		order = refdata.DefaultHLROrder
	}
	return slices.Contains(order, refdata.HLRStepData)
}

// loop prepares the campaign's uploaded rows after (file, line): true when
// every one is done (the caller finishes the campaign), false when it
// stopped (the role stops, a fault, money, the job lost, the campaign moved
// on).
func (r *run) loop(parent context.Context, file, line int64) bool {
	p := r.p
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	par := max(p.parallel, 1)
	slots := make(chan struct{}, par+1) // batches read and not yet written
	toJudge := make(chan *work, par)
	judged := make(chan *work, par+1)

	wg.Add(1)
	go func() { // the reader
		defer wg.Done()
		defer close(toJudge)
		f, l := file, line
		for n := int64(0); ; n++ {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			w := &work{n: n}
			ups, err := p.store.Uploads(ctx, r.c.ID, f, l, p.batch)
			switch {
			case err != nil:
				w.err = fmt.Errorf("uploads not read: %w", err)
			case len(ups) == 0:
				w.end = true
			default:
				if w.items, err = r.read(ctx, ups); err != nil {
					w.err = fmt.Errorf("duplicates not read: %w", err)
				}
				f, l = ups[len(ups)-1].FileID, ups[len(ups)-1].LineNo
			}
			select {
			case toJudge <- w:
			case <-ctx.Done():
				return
			}
			if w.err != nil || w.end {
				return
			}
		}
	}()
	for range par { // the workers
		wg.Add(1)
		go func() {
			defer wg.Done()
			for w := range toJudge {
				if w.err == nil && !w.end {
					r.judgeBatch(ctx, w)
				}
				select {
				case judged <- w:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	// The writer, here: the batches in their order.
	waiting := map[int64]*work{}
	lastProgress := time.Time{}
	for next := int64(0); ; next++ {
		w := waiting[next]
		for w == nil {
			select {
			case x := <-judged:
				waiting[x.n] = x
				w = waiting[next]
			case <-parent.Done():
				return false // stopping: the checkpoint is written
			}
		}
		delete(waiting, next)
		if parent.Err() != nil {
			return false
		}
		if w.err != nil {
			p.fault("campaign %d: %v", r.c.ID, w.err)
			return false
		}
		if w.end {
			return true
		}
		f, _, paused, err := r.write(ctx, w)
		if err != nil {
			p.fault("campaign %d: batch not written: %v", r.c.ID, err)
			return false
		}
		if f < 0 {
			p.log.Printf("campaign %d: the prepare job was taken by another gateway", r.c.ID)
			return false
		}
		r.written(w)
		<-slots
		if p.now().Sub(lastProgress) >= p.progEvery || paused {
			r.progress(parent)
			lastProgress = p.now()
		}
		if paused {
			r.pause(parent)
			return false
		}
		if cur, err := p.camps.Campaign(parent, r.c.ID); err != nil || cur.State != bulk.Preparing {
			// Cancelled, edited or failed elsewhere: stop here.
			p.store.Release(context.WithoutCancel(parent), r.c.ID, bulk.JobPrep, p.owner)
			return false
		}
	}
}

// read reads a batch's rows in order and finds their duplicates: a key the
// campaign's rows have already is a duplicate (one query); a key a row read
// before it has (in this batch, or in one not written yet) is pending. Every
// row not dropped counts its key as in flight until its batch is written.
func (r *run) read(ctx context.Context, ups []dal.BulkUpload) ([]item, error) {
	items := make([]item, 0, len(ups))
	for _, u := range ups {
		it := r.parse(ctx, u)
		items = append(items, it)
		if it.err != nil {
			break // the batch stops there (the writer says why)
		}
	}
	var ask []dal.BulkKey
	var asked []int
	here := map[dal.BulkKey]bool{}
	r.mu.Lock()
	for i := range items {
		it := &items[i]
		if it.err != nil || it.drop != nil {
			continue
		}
		if r.inflight[it.key] > 0 || here[it.key] {
			it.pending = true
		} else {
			ask = append(ask, it.key)
			asked = append(asked, i)
		}
		here[it.key] = true
	}
	r.mu.Unlock()
	// After the look at the keys in flight: a batch written since then is
	// in the database already (its keys leave the flight after its commit).
	seen, err := r.p.store.SeenMany(ctx, r.c.ID, ask)
	if err != nil {
		return nil, err
	}
	for _, i := range asked {
		if seen[items[i].key] {
			d := items[i].src
			d.Reason = bulk.DropDuplicate
			items[i].drop = &d
		}
	}
	r.mu.Lock()
	for i := range items {
		if it := &items[i]; it.err == nil && it.drop == nil {
			r.inflight[it.key]++
			it.counted = true
		}
	}
	r.mu.Unlock()
	return items, nil
}

// written takes a written batch's keys out of the flight.
func (r *run) written(w *work) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range w.items {
		if it := &w.items[i]; it.counted {
			if r.inflight[it.key]--; r.inflight[it.key] <= 0 {
				delete(r.inflight, it.key)
			}
			it.counted = false
		}
	}
}

// judgeBatch judges a batch's rows that are neither dropped nor pending, in
// their order, with a dry run of the batch's own (its round-robin among
// shared vendors starts with the batch) and the batch's numbers read from
// our HLR data in one go. A row that cannot be judged stops the batch there.
func (r *run) judgeBatch(ctx context.Context, w *work) {
	deps := r.p.deps
	if r.prefetch && deps.HLR != nil {
		var nums []string
		for _, it := range w.items {
			if it.err == nil && it.drop == nil && !it.pending {
				nums = append(nums, it.number)
			}
		}
		if a := deps.HLR.LookupMany(ctx, nums); a != nil {
			deps.HLR = deps.HLR.With(a)
		}
	}
	dry := pipeline.NewDryRun(deps, r.opts)
	for i := range w.items {
		it := &w.items[i]
		if it.err != nil {
			return
		}
		if it.drop != nil || it.pending {
			continue
		}
		if err := ctx.Err(); err != nil {
			it.err = err
			return
		}
		row, drop, lk, err := r.judge(ctx, dry, it)
		if err != nil {
			it.err = err
			return
		}
		it.row, it.drop, it.lk = row, drop, lk
	}
}
