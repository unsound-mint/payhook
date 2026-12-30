package notifier

import (
	"math/rand/v2"
	"sync"
	"time"
)

const (
	// perMerchant bounds the callbacks one worker sends to one merchant at once.
	// Together with maxInFlight it takes about 25 hanging merchants, not one, to
	// occupy a whole worker.
	perMerchant = 10
	// minDefer and maxDefer bound how long a message waits in the broker when its
	// merchant has no free slot. maxDefer is also the longest a waiting message
	// can lag behind a merchant that has just recovered.
	minDefer = 20 * time.Millisecond
	maxDefer = time.Minute
	// laneSweepEvery is how often lanes of idle merchants are dropped.
	laneSweepEvery = time.Minute
)

// lanes gives every merchant its own limited number of callback slots, so a
// merchant whose server hangs can only hold up its own callbacks.
//
// When a merchant's slots are taken, acquire says how long to put the message
// back for. Coming back all at once would waste deliveries (only perMerchant of
// them would find a slot), so the waits are spaced at the rate the merchant is
// currently answering.
type lanes struct {
	mu        sync.Mutex
	now       func() time.Time
	m         map[string]*lane
	nextSweep time.Time
}

type lane struct {
	started []time.Time   // callbacks in progress, oldest first
	avg     time.Duration // moving average of callback durations
	horizon time.Time     // when the last deferred message comes back
}

func newLanes(now func() time.Time) *lanes {
	return &lanes{now: now, m: map[string]*lane{}}
}

// acquire takes a callback slot for the merchant. With ok, release must be
// called with the returned start time. Otherwise retryIn is how long to wait.
func (l *lanes) acquire(merchant string) (start time.Time, retryIn time.Duration, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now)
	ln := l.m[merchant]
	if ln == nil {
		ln = &lane{}
		l.m[merchant] = ln
	}
	if len(ln.started) < perMerchant {
		ln.started = append(ln.started, now)
		return now, 0, true
	}

	// The average lags when a merchant starts to hang: nothing finishes until the
	// timeout. The oldest callback in progress shows it sooner.
	took := max(ln.avg, now.Sub(ln.started[0]))
	if ln.horizon.Before(now) {
		ln.horizon = now
	}
	ln.horizon = ln.horizon.Add(took / perMerchant)
	retryIn = ln.horizon.Sub(now)
	if retryIn > maxDefer {
		ln.horizon = now.Add(maxDefer)
		// Spread a long backlog out instead of piling it up on one instant.
		retryIn = maxDefer/2 + rand.N(maxDefer/2) //nolint:gosec // jitter, not a secret
	}
	return time.Time{}, max(retryIn, minDefer), false
}

func (l *lanes) release(merchant string, start time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ln := l.m[merchant]
	for i, s := range ln.started {
		if s.Equal(start) {
			ln.started = append(ln.started[:i], ln.started[i+1:]...)
			break
		}
	}
	took := l.now().Sub(start)
	if ln.avg == 0 {
		ln.avg = took
	} else {
		ln.avg += (took - ln.avg) / 8
	}
}

func (l *lanes) sweep(now time.Time) {
	if now.Before(l.nextSweep) {
		return
	}
	l.nextSweep = now.Add(laneSweepEvery)
	for merchant, ln := range l.m {
		if len(ln.started) == 0 && ln.horizon.Before(now) {
			delete(l.m, merchant)
		}
	}
}
