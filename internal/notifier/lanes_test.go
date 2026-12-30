package notifier

import (
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func fill(t *testing.T, l *lanes, merchant string) time.Time {
	t.Helper()
	var start time.Time
	for range perMerchant {
		s, _, ok := l.acquire(merchant)
		if !ok {
			t.Fatalf("%s: refused below the limit", merchant)
		}
		start = s
	}
	return start
}

func TestLanesLimitEachMerchantSeparately(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	l := newLanes(c.now)
	start := fill(t, l, "slow")
	if _, retryIn, ok := l.acquire("slow"); ok || retryIn <= 0 {
		t.Fatalf("over the limit: ok=%v retryIn=%v", ok, retryIn)
	}
	if _, _, ok := l.acquire("other"); !ok {
		t.Fatal("another merchant was refused")
	}
	l.release("slow", start)
	if _, _, ok := l.acquire("slow"); !ok {
		t.Fatal("refused although a slot was released")
	}
	if _, _, ok := l.acquire("slow"); ok {
		t.Fatal("one release freed more than one slot")
	}
}

// Deferred messages come back one after another at the merchant's pace, and
// never later than maxDefer.
func TestLanesSpaceDeferredMessages(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	l := newLanes(c.now)
	fill(t, l, "slow")
	c.advance(5 * time.Second) // every callback has been hanging for 5s
	for i := 1; i <= 10; i++ {
		want := time.Duration(i) * 5 * time.Second / perMerchant
		if _, retryIn, _ := l.acquire("slow"); retryIn != want {
			t.Fatalf("message %d comes back in %v, want %v", i, retryIn, want)
		}
	}
	for range 1000 {
		if _, retryIn, _ := l.acquire("slow"); retryIn < minDefer || retryIn > maxDefer {
			t.Fatalf("retryIn = %v, want within [%v, %v]", retryIn, minDefer, maxDefer)
		}
	}
}

func TestLanesForgetIdleMerchants(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	l := newLanes(c.now)
	busy, _, _ := l.acquire("busy")
	idle, _, _ := l.acquire("idle")
	l.release("idle", idle)
	c.advance(2 * laneSweepEvery)
	l.acquire("new")
	if l.m["idle"] != nil || l.m["busy"] == nil {
		t.Fatalf("after the sweep: idle kept=%v, busy kept=%v", l.m["idle"] != nil, l.m["busy"] != nil)
	}
	l.release("busy", busy)
}
