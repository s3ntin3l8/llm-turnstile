package proxy

import "sync"

// budget bounds the memory held by request bodies.
type budget struct {
	max int64

	mu   sync.Mutex
	used int64
}

// reserve takes n bytes, or nothing if they do not fit.
func (b *budget) reserve(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.max-b.used {
		return false
	}
	b.used += n
	return true
}

func (b *budget) release(n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= n
}

func (b *budget) held() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}
