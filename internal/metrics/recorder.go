package metrics

import "sync/atomic"

type counter interface{ Inc() }

type noopCounter struct{}

func (noopCounter) Inc() {}

type Snapshot struct {
	Hits      uint64
	Misses    uint64
	Evictions uint64
	Sets      uint64
	Deletes   uint64
}

type Recorder struct {
	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
	sets      atomic.Uint64
	deletes   atomic.Uint64

	cHit   counter
	cMiss  counter
	cEvict counter
	cSet   counter
	cDel   counter
}

func newRecorder() *Recorder {
	return &Recorder{
		cHit:   noopCounter{},
		cMiss:  noopCounter{},
		cEvict: noopCounter{},
		cSet:   noopCounter{},
		cDel:   noopCounter{},
	}
}

func (r *Recorder) RecordHit() {
	r.hits.Add(1)
	r.cHit.Inc()
}

func (r *Recorder) RecordMiss() {
	r.misses.Add(1)
	r.cMiss.Inc()
}

func (r *Recorder) RecordEviction() {
	r.evictions.Add(1)
	r.cEvict.Inc()
}

func (r *Recorder) RecordSet() {
	r.sets.Add(1)
	r.cSet.Inc()
}

func (r *Recorder) RecordDelete() {
	r.deletes.Add(1)
	r.cDel.Inc()
}

func (r *Recorder) Snapshot() Snapshot {
	return Snapshot{
		Hits:      r.hits.Load(),
		Misses:    r.misses.Load(),
		Evictions: r.evictions.Load(),
		Sets:      r.sets.Load(),
		Deletes:   r.deletes.Load(),
	}
}
