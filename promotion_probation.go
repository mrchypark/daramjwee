package daramjwee

import (
	"container/list"
	"sync"
)

// promotionProbation implements 2-hit probation for lower-tier promotion.
// The first lower-tier hit for a key is served without promoting to the top
// tier, preventing one-hit wonders from polluting the hot tier. The second
// hit (and later hits) promote normally. The set is bounded by cap entries
// with FIFO eviction.
type promotionProbation struct {
	mu    sync.Mutex
	seen  map[string]*list.Element
	order *list.List
	cap   int
}

func newPromotionProbation(cap int) *promotionProbation {
	return &promotionProbation{
		seen:  make(map[string]*list.Element, cap),
		order: list.New(),
		cap:   cap,
	}
}

// observe records a lower-tier hit for key and reports whether promotion
// should proceed: true on the second and subsequent hits, false on the
// first hit.
func (p *promotionProbation) observe(key string) bool {
	if p == nil {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.seen[key]; ok {
		return true
	}
	if p.cap > 0 && p.order.Len() >= p.cap {
		if front := p.order.Front(); front != nil {
			p.order.Remove(front)
			if oldest, ok := front.Value.(string); ok {
				delete(p.seen, oldest)
			}
		}
	}
	elem := p.order.PushBack(key)
	p.seen[key] = elem
	return false
}

// forget removes a key from the probation set, resetting its promotion
// state. Called when a key is deleted.
func (p *promotionProbation) forget(key string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if elem, ok := p.seen[key]; ok {
		p.order.Remove(elem)
		delete(p.seen, key)
	}
}
