package worker

import "sync"

// subscriptions is the set of symbols subscribed to on one connection.
type subscriptions struct {
	mu      sync.RWMutex
	symbols map[string]bool
}

func newSubscriptions() *subscriptions { return &subscriptions{symbols: map[string]bool{}} }

func (s *subscriptions) has(symbol string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.symbols[symbol]
}

// update makes the set equal to wanted and returns what changed.
func (s *subscriptions) update(wanted []string) (added, removed []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[string]bool, len(wanted))
	for _, symbol := range wanted {
		next[symbol] = true
		if !s.symbols[symbol] {
			added = append(added, symbol)
		}
	}
	for symbol := range s.symbols {
		if !next[symbol] {
			removed = append(removed, symbol)
		}
	}
	s.symbols = next
	return added, removed
}
