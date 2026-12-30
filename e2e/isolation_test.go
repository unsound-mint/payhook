package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/unsound-mint/payhook/internal/notifier"
	"github.com/unsound-mint/payhook/internal/payment"
)

// merchantStub counts callbacks, in total and at the same time.
type merchantStub struct {
	*httptest.Server
	mu                 sync.Mutex
	calls, active, max int
}

func newMerchant(t *testing.T, answer func(w http.ResponseWriter, r *http.Request)) *merchantStub {
	m := &merchantStub{}
	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		m.mu.Lock()
		m.calls++
		m.active++
		m.max = max(m.max, m.active)
		m.mu.Unlock()
		answer(w, r)
		m.mu.Lock()
		m.active--
		m.mu.Unlock()
	}))
	t.Cleanup(m.Close)
	return m
}

func (m *merchantStub) counts() (calls, maxActive int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls, m.max
}

func hang(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

// paid stores n succeeded payments of a merchant with their outbox events and
// waits until the relay has published them.
func (e *env) paid(t *testing.T, merchant, url string, n int) {
	t.Helper()
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `
		WITH p AS (
			INSERT INTO payments (merchant_id, amount, currency, status, callback_url, idempotency_key, request_hash)
			SELECT $1, 100, 'KZT', 'succeeded', $2, i::text, '' FROM generate_series(1, $3) i
			RETURNING id
		)
		INSERT INTO outbox (aggregate_id, event_type, payload)
		SELECT id, $4, jsonb_build_object('type', $4::text, 'payment_id', id, 'status', 'succeeded', 'amount', 100, 'currency', 'KZT')
		FROM p`, merchant, url, n, payment.EventType(payment.StatusSucceeded)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "events published", func() bool {
		var left int
		err := e.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&left)
		return err == nil && left == 0
	})
}

func (e *env) count(t *testing.T, query string) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// One merchant's server hangs with many events queued before everyone else's.
func TestHangingMerchantDoesNotDelayOthers(t *testing.T) {
	t.Parallel()
	e := setupWithoutNotifier(t)
	bad := newMerchant(t, hang)
	good := newMerchant(t, func(http.ResponseWriter, *http.Request) {})
	e.paid(t, "bad", bad.URL, 300) // more than a worker handles at once
	e.paid(t, "good", good.URL, 10)

	start := time.Now()
	e.runNotifier(e.ctx, nil)
	// Below the 5s callback timeout: nothing waited for a hanging callback.
	waitFor(t, 3*time.Second, "healthy callbacks", func() bool { c, _ := good.counts(); return c == 10 })
	t.Logf("healthy callbacks done after %s", time.Since(start))
	if _, most := bad.counts(); most == 0 || most > 10 {
		t.Fatalf("%d callbacks at once to the hanging merchant, want 1 to 10", most)
	}
}

// Messages waiting for their next attempt count as unacked at the broker. More
// of them than its default limit (1000) must not stop delivery to others.
func TestManyFailedCallbacksDoNotBlockOthers(t *testing.T) {
	t.Parallel()
	e := setupWithoutNotifier(t)
	bad := newMerchant(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) })
	good := newMerchant(t, func(http.ResponseWriter, *http.Request) {})
	e.runNotifier(e.ctx, func(n *notifier.Notifier) { n.Backoff = []time.Duration{10 * time.Minute} })
	e.paid(t, "bad", bad.URL, 1100)
	waitFor(t, 60*time.Second, "failed attempts", func() bool {
		return e.count(t, `SELECT count(*) FROM delivery_attempts`) == 1100
	})
	e.paid(t, "good", good.URL, 1)
	waitFor(t, 5*time.Second, "healthy callback", func() bool { c, _ := good.counts(); return c == 1 })
}

// A burst for one merchant that is slow but works: the limit holds, and waiting
// for a slot costs neither an attempt nor a second callback.
func TestBurstForOneMerchant(t *testing.T) {
	t.Parallel()
	e := setupWithoutNotifier(t)
	m := newMerchant(t, func(http.ResponseWriter, *http.Request) { time.Sleep(50 * time.Millisecond) })
	e.paid(t, "slow", m.URL, 200)
	start := time.Now()
	e.runNotifier(e.ctx, nil)
	waitFor(t, 30*time.Second, "all callbacks recorded", func() bool {
		return e.count(t, `SELECT count(*) FROM processed_messages`) == 200
	})
	t.Logf("200 callbacks took %s", time.Since(start))
	if calls, most := m.counts(); calls != 200 || most > 10 {
		t.Fatalf("calls=%d, at once=%d; want 200 and at most 10", calls, most)
	}
	if n := e.count(t, `SELECT count(*) FROM delivery_attempts`); n != 0 {
		t.Fatalf("%d messages used up an attempt while waiting", n)
	}
}

// SIGTERM with many callbacks in progress and more events queued: Run waits for
// all of them, starts no new ones, and the next worker delivers the rest once.
func TestShutdownFinishesAllCallbacksInProgress(t *testing.T) {
	t.Parallel()
	e := setupWithoutNotifier(t)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	m := newMerchant(t, func(http.ResponseWriter, *http.Request) { <-release })
	t.Cleanup(unblock) // runs before m.Close
	e.paid(t, "m1", m.URL, 30)
	e.paid(t, "m2", m.URL, 30)

	ctx, stop := context.WithCancel(e.ctx)
	defer stop()
	done := e.runNotifier(ctx, nil)
	waitFor(t, 10*time.Second, "both merchants' slots taken", func() bool { c, _ := m.counts(); return c == 20 })
	stop()
	select {
	case <-done:
		t.Fatal("Run returned while callbacks were in progress")
	case <-time.After(300 * time.Millisecond):
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the callbacks finished")
	}
	calls, _ := m.counts()
	if n := e.count(t, `SELECT count(*) FROM processed_messages`); n != 20 || calls != 20 {
		t.Fatalf("processed=%d calls=%d at shutdown, want 20 and 20", n, calls)
	}

	e.runNotifier(e.ctx, nil)
	waitFor(t, 45*time.Second, "the rest", func() bool { return e.count(t, `SELECT count(*) FROM processed_messages`) == 60 })
	if calls, _ := m.counts(); calls != 60 {
		t.Fatalf("%d callbacks for 60 events", calls)
	}
}

// Events of one payment queued back to back reach the merchant in order, although
// a worker handles many messages at once.
func TestQueuedEventsOfOnePaymentStayInOrder(t *testing.T) {
	t.Parallel()
	e := setupWithoutNotifier(t)
	var mu sync.Mutex
	seen := map[string][]string{}
	m := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var ev payment.Event
		if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
			t.Errorf("callback body: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		seen[ev.PaymentID] = append(seen[ev.PaymentID], ev.Type)
	}))
	t.Cleanup(m.Close)
	const payments = 50
	for i := range payments {
		_, p := e.createPayment(t, "order", map[string]any{"merchant_id": fmt.Sprintf("m%d", i), "amount": 100, "currency": "KZT", "callback_url": m.URL})
		for _, typ := range []string{"payment.succeeded", "payment.refunded"} {
			e.webhook(t, map[string]string{"id": fmt.Sprintf("evt-%d-%s", i, typ), "type": typ, "payment_id": p["id"].(string)})
		}
	}
	waitFor(t, 10*time.Second, "events published", func() bool {
		return e.count(t, `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL`) == 2*payments
	})
	e.runNotifier(e.ctx, nil)
	waitFor(t, 15*time.Second, "callbacks", func() bool { return e.count(t, `SELECT count(*) FROM processed_messages`) == 2*payments })
	mu.Lock()
	defer mu.Unlock()
	for id, types := range seen {
		if len(types) != 2 || types[0] != "payment.succeeded" {
			t.Errorf("payment %s: callbacks %v", id, types)
		}
	}
}
