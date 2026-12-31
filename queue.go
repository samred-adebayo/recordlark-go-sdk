package recordlark

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// This file holds the events that wait to be saved, and the one goroutine that
// hands them to the sender.

const (
	// defaultBatchSize is how many waiting events are sent without waiting any
	// longer, and the most one batch holds. maxBatchSize is the service's limit.
	defaultBatchSize = 100
	maxBatchSize     = 500

	// batchDelay is how long the oldest event waits for a batch to fill.
	batchDelay = time.Second

	// The wait after "try again" starts at firstRetryWait and doubles up to
	// maxRetryWait.
	firstRetryWait = time.Second
	maxRetryWait   = 30 * time.Second
)

// item is one event as it is handed to the sender.
type item struct {
	key    string
	action string
	// data is the event as JSON, redacted and checked.
	data []byte
}

// sendFunc is the sender. It is given at least one event and answers either
// "try again" for the whole batch, or one result for each event in order: nil
// for saved, a *RefusedError for refused, and any other error for dropped. An
// answer with another number of results counts as "try again". It does not
// change the batch.
//
// It must return soon after ctx ends, with "try again" for what it has not had
// confirmed. Its errors are logged, so they never hold anything of an event or
// the API key.
type sendFunc func(ctx context.Context, batch []item) (results []error, tryAgain bool)

// lostAtClose is the error for the n events that still waited when Close ended.
// A batch that was cut off may have arrived.
func lostAtClose(n int) error {
	return fmt.Errorf("recordlark: events not confirmed as saved when Close ended: %d", n)
}

type waitingEvent struct {
	item
	since time.Time
}

type queue struct {
	send      sendFunc
	onError   func(Failure)
	batchSize int
	max       int

	notSaved atomic.Int64

	// wake tells the goroutine to look at the queue again. closing is closed by
	// the first call of Close, and closeDone when that call has its result.
	wake      chan struct{}
	closing   chan struct{}
	closeDone chan struct{}

	// mu guards the fields below. It is never held while encoding, sending or
	// calling onError.
	mu      sync.Mutex
	waiting []waitingEvent // the oldest first, those with the sender included
	closed  bool
	// done is closed when the goroutine ends, and cancel ends the context of the
	// sender. Both are nil until the first event starts the goroutine.
	done   chan struct{}
	cancel context.CancelFunc
	// failed counts the events the sender refused or dropped.
	failed int
	// lost is the error for the events left when the goroutine ended.
	lost error

	// closeErr is what Close returns. It is set before closeDone is closed.
	closeErr error
}

func newQueue(send sendFunc, onError func(Failure), batchSize, maxWaiting int) *queue {
	return &queue{
		send:      send,
		onError:   onError,
		batchSize: batchSize,
		max:       maxWaiting,
		wake:      make(chan struct{}, 1),
		closing:   make(chan struct{}),
		closeDone: make(chan struct{}),
	}
}

// add puts one event at the end of the queue. A switched-off client keeps
// nothing.
func (q *queue) add(added item, off bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	switch {
	case q.closed:
		q.notSaved.Add(1)
		return ErrClosed
	case off:
		return nil
	case len(q.waiting) >= q.max:
		q.notSaved.Add(1)
		return ErrFull
	}
	q.waiting = append(q.waiting, waitingEvent{added, time.Now()})
	if q.done == nil {
		ctx, cancel := context.WithCancel(context.Background())
		q.done, q.cancel = make(chan struct{}), cancel
		go q.run(ctx)
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

// run sends batches until the queue is closed and empty, or ctx ends.
func (q *queue) run(ctx context.Context) {
	defer close(q.done)
	defer q.giveUp()

	closing := q.closing
	wait := firstRetryWait
	var batch []item
	for {
		if batch == nil {
			if batch = q.next(ctx); batch == nil {
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-closing:
			// Close starts the waits again, once.
			closing, wait = nil, firstRetryWait
		default:
		}

		results, tryAgain := q.send(ctx, batch)

		if tryAgain || len(results) != len(batch) {
			select {
			case <-time.After(wait):
				wait = min(2*wait, maxRetryWait)
			case <-closing:
				closing, wait = nil, firstRetryWait
			case <-ctx.Done():
				return
			}
			continue
		}
		wait = firstRetryWait
		q.settle(batch, results)
		batch = nil
	}
}

// next waits until a batch is due and returns it, leaving its events in the
// queue. It returns nil when there will be nothing more to send.
func (q *queue) next(ctx context.Context) []item {
	for {
		q.mu.Lock()
		if ctx.Err() != nil || (q.closed && len(q.waiting) == 0) {
			q.mu.Unlock()
			return nil
		}
		var due <-chan time.Time
		if len(q.waiting) > 0 {
			left := batchDelay - time.Since(q.waiting[0].since)
			if q.closed || len(q.waiting) >= q.batchSize || left <= 0 {
				batch := make([]item, min(len(q.waiting), q.batchSize))
				for i := range batch {
					batch[i] = q.waiting[i].item
				}
				q.mu.Unlock()
				return batch
			}
			due = time.After(left)
		}
		q.mu.Unlock()

		select {
		case <-q.wake:
		case <-due:
		case <-ctx.Done():
		}
	}
}

// remove takes the n oldest events out of the queue and frees their memory. The
// caller holds mu.
func (q *queue) remove(n int) {
	clear(q.waiting[:n])
	q.waiting = q.waiting[n:]
}

// settle removes a batch the sender has answered, then reports each event that
// was not saved.
func (q *queue) settle(batch []item, results []error) {
	var failures []Failure
	for i, err := range results {
		if err != nil {
			failures = append(failures, Failure{DedupeKey: batch[i].key, Action: batch[i].action, Err: err})
		}
	}

	q.mu.Lock()
	q.remove(len(batch))
	q.failed += len(failures)
	q.notSaved.Add(int64(len(failures)))
	q.mu.Unlock()

	for _, failure := range failures {
		q.onError(failure)
	}
}

// giveUp counts whatever is still waiting as lost and reports the number once.
func (q *queue) giveUp() {
	q.mu.Lock()
	n := len(q.waiting)
	if n == 0 {
		q.mu.Unlock()
		return
	}
	q.remove(n)
	q.notSaved.Add(int64(n))
	err := lostAtClose(n)
	q.lost = err
	q.mu.Unlock()

	q.onError(Failure{Err: err})
}

// close is Client.Close.
func (q *queue) close(ctx context.Context) error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		select {
		case <-q.closeDone:
			return q.closeErr
		default:
		}
		select {
		case <-q.closeDone:
			return q.closeErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	q.closed = true
	done, cancel := q.done, q.cancel
	// With a context that has ended, nothing more is handed over.
	if cancel != nil && ctx.Err() != nil {
		cancel()
	}
	close(q.closing)
	q.mu.Unlock()

	if done != nil {
		select {
		case q.wake <- struct{}{}:
		default:
		}
		select {
		case <-done:
		case <-ctx.Done():
			cancel()
			<-done
		}
		cancel()
	}

	q.mu.Lock()
	switch {
	case q.lost != nil:
		q.closeErr = q.lost
	case q.failed > 0:
		q.closeErr = fmt.Errorf("recordlark: events refused or dropped after they were accepted: %d", q.failed)
	}
	q.mu.Unlock()
	close(q.closeDone)
	return q.closeErr
}
