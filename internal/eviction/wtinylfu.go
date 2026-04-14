package eviction

import (
	"container/list"
	"sync/atomic"
)

const (
	cmDepth  = 4
	cmWidth  = 1 << 16
	cmWidthM = cmWidth - 1
)

type CountMinSketch struct {
	table [cmDepth][cmWidth]atomic.Uint32
	seed  [cmDepth]uint64
	size  uint64
}

func NewCountMinSketch() *CountMinSketch {
	s := &CountMinSketch{}
	seeds := [cmDepth]uint64{0xabc123, 0xdef456, 0x789abc, 0x321fed}
	copy(s.seed[:], seeds[:])
	return s
}

func (s *CountMinSketch) Increment(h uint64) {
	for i := range cmDepth {
		pos := (h ^ s.seed[i]) & cmWidthM
		slot := pos >> 3
		shift := (pos & 7) << 2
		for {
			old := s.table[i][slot].Load()
			if (old>>shift)&0xf == 0xf {
				break
			}
			if s.table[i][slot].CompareAndSwap(old, old+(1<<shift)) {
				break
			}
		}
	}
	if atomic.AddUint64(&s.size, 1)&(1<<15-1) == 0 {
		s.reset()
	}
}

func (s *CountMinSketch) Estimate(h uint64) int {
	min := 15
	for i := range cmDepth {
		pos := (h ^ s.seed[i]) & cmWidthM
		slot := pos >> 3
		shift := (pos & 7) << 2
		if v := int((s.table[i][slot].Load() >> shift) & 0xf); v < min {
			min = v
		}
	}
	return min
}

func (s *CountMinSketch) reset() {
	for i := range cmDepth {
		for j := range s.table[i] {
			for {
				old := s.table[i][j].Load()
				if s.table[i][j].CompareAndSwap(old, (old>>1)&0x77777777) {
					break
				}
			}
		}
	}
	atomic.StoreUint64(&s.size, atomic.LoadUint64(&s.size)>>1)
}

type segment int8

const (
	segWindow segment = iota
	segProbation
	segProtected
)

type policyEntry struct {
	key  string
	hash uint64
	seg  segment
}

type WTinyLFU struct {
	sketch    *CountMinSketch
	windowCap int
	mainCap   int
	protCap   int
	window    *list.List
	probation *list.List
	protected *list.List
	items     map[string]*list.Element
}

func NewWTinyLFU(cap int) *WTinyLFU {
	if cap < 1 {
		cap = 1
	}
	windowCap := max(1, cap/100)
	mainCap := cap - windowCap
	protCap := mainCap * 8 / 10
	return &WTinyLFU{
		sketch:    NewCountMinSketch(),
		windowCap: windowCap,
		mainCap:   mainCap,
		protCap:   protCap,
		window:    list.New(),
		probation: list.New(),
		protected: list.New(),
		items:     make(map[string]*list.Element, cap),
	}
}

func (w *WTinyLFU) Add(key string, hash uint64) string {
	w.sketch.Increment(hash)

	if el, ok := w.items[key]; ok {
		w.promote(key, el)
		return ""
	}

	e := &policyEntry{key: key, hash: hash, seg: segWindow}
	el := w.window.PushFront(e)
	w.items[key] = el

	if w.window.Len() <= w.windowCap {
		return ""
	}

	back := w.window.Back()
	cand := back.Value.(*policyEntry)
	w.window.Remove(back)
	delete(w.items, cand.key)

	return w.admitToMain(cand.key, cand.hash)
}

func (w *WTinyLFU) admitToMain(candKey string, candHash uint64) string {
	if w.probation.Len()+w.protected.Len() < w.mainCap {
		e := &policyEntry{key: candKey, hash: candHash, seg: segProbation}
		el := w.probation.PushFront(e)
		w.items[candKey] = el
		return ""
	}

	victim := w.probation.Back()
	if victim == nil {
		return candKey
	}
	ve := victim.Value.(*policyEntry)

	if w.sketch.Estimate(candHash) > w.sketch.Estimate(ve.hash) {
		w.probation.Remove(victim)
		delete(w.items, ve.key)
		e := &policyEntry{key: candKey, hash: candHash, seg: segProbation}
		el := w.probation.PushFront(e)
		w.items[candKey] = el
		return ve.key
	}

	return candKey
}

func (w *WTinyLFU) Access(key string, hash uint64) {
	w.sketch.Increment(hash)
	el, ok := w.items[key]
	if !ok {
		return
	}
	w.promote(key, el)
}

func (w *WTinyLFU) promote(key string, el *list.Element) {
	e := el.Value.(*policyEntry)
	switch e.seg {
	case segWindow:
		w.window.MoveToFront(el)
	case segProtected:
		w.protected.MoveToFront(el)
	case segProbation:
		w.probation.Remove(el)
		e.seg = segProtected
		newEl := w.protected.PushFront(e)
		w.items[key] = newEl
		if w.protected.Len() > w.protCap {
			tail := w.protected.Back()
			te := tail.Value.(*policyEntry)
			w.protected.Remove(tail)
			te.seg = segProbation
			newTailEl := w.probation.PushFront(te)
			w.items[te.key] = newTailEl
		}
	}
}

func (w *WTinyLFU) Remove(key string) {
	el, ok := w.items[key]
	if !ok {
		return
	}
	e := el.Value.(*policyEntry)
	switch e.seg {
	case segWindow:
		w.window.Remove(el)
	case segProbation:
		w.probation.Remove(el)
	case segProtected:
		w.protected.Remove(el)
	}
	delete(w.items, key)
}

func (w *WTinyLFU) Evict() string {
	if w.probation.Len() > 0 {
		el := w.probation.Back()
		e := el.Value.(*policyEntry)
		w.probation.Remove(el)
		delete(w.items, e.key)
		return e.key
	}
	if w.window.Len() > 0 {
		el := w.window.Back()
		e := el.Value.(*policyEntry)
		w.window.Remove(el)
		delete(w.items, e.key)
		return e.key
	}
	if w.protected.Len() > 0 {
		el := w.protected.Back()
		e := el.Value.(*policyEntry)
		w.protected.Remove(el)
		delete(w.items, e.key)
		return e.key
	}
	return ""
}

func (w *WTinyLFU) Len() int {
	return len(w.items)
}
