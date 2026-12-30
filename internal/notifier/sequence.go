package notifier

import "sync"

// sequence makes the messages of one payment run one after another, in the order
// they arrived, while those of other payments run in parallel. Without it a
// refund could overtake the success published just before it, and a redelivered
// copy could run next to the original and call the merchant twice.
type sequence struct {
	mu   sync.Mutex
	last map[string]chan struct{} // closed when the payment's latest message is done
}

func newSequence() *sequence { return &sequence{last: map[string]chan struct{}{}} }

// join queues a message behind the earlier ones with the same key. wait blocks
// until they are done; done must be called when the message itself is.
func (s *sequence) join(key string) (wait, done func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, mine := s.last[key], make(chan struct{})
	s.last[key] = mine
	wait = func() {
		if prev != nil {
			<-prev
		}
	}
	done = func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		close(mine)
		if s.last[key] == mine {
			delete(s.last, key)
		}
	}
	return wait, done
}
