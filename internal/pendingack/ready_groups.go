package pendingack

import (
	"github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"
	"time"
)

type recordKey struct {
	source   api.InstallationID
	delivery int
}
type mutationScope struct {
	keys   []recordKey
	global bool
}

func scopeOf(r Record) mutationScope {
	return mutationScope{keys: []recordKey{{r.InstallationID, r.DeliveryID}}}
}
func (a mutationScope) conflicts(b mutationScope) bool {
	if a.global || b.global {
		return true
	}
	for _, x := range a.keys {
		for _, y := range b.keys {
			if x == y {
				return true
			}
		}
	}
	return false
}
func (op beginSink) scope() mutationScope    { return scopeOf(op.Record) }
func (op completeSink) scope() mutationScope { return scopeOf(op.Record) }
func (op putPending) scope() mutationScope   { return scopeOf(op.Record) }
func (op deleteSink) scope() mutationScope   { return scopeOf(op.Record) }
func (op markAttempt) scope() mutationScope  { return scopeOf(op.Record) }
func (op updateToken) scope() mutationScope  { return scopeOf(op.Record) }
func (op retireOld) scope() mutationScope    { return mutationScope{global: true} }
func (op deleteAcknowledged) scope() mutationScope {
	s := mutationScope{}
	for _, r := range op.items {
		s.keys = append(s.keys, recordKey{r.InstallationID, r.DeliveryID})
	}
	return s
}

// A ready item may pass other stages only when it is independent of every
// earlier deferred item and every member already collected. Installation
// retirement is an ordering barrier; existing ACK batches remain indivisible.
func compatible(r writeRequest, batch, earlier []writeRequest) bool {
	if r.op.stage() != batch[0].op.stage() {
		return false
	}
	scope := r.op.scope()
	for _, other := range batch {
		if scope.conflicts(other.op.scope()) {
			return false
		}
	}
	for _, other := range earlier {
		if scope.conflicts(other.op.scope()) {
			return false
		}
	}
	return true
}
func (w *groupWriter) collect(batch, pending []writeRequest) ([]writeRequest, []writeRequest) {
	first := batch[0]
	if first.op.stage() == StageDelete || first.op.scope().global {
		return batch, pending
	}
	kept := make([]writeRequest, 0, len(pending))
	for _, r := range pending {
		if len(batch) < w.options.BatchSize && compatible(r, batch, kept) {
			batch = append(batch, r)
		} else {
			kept = append(kept, r)
		}
	}
	pending = kept
	remaining := time.Until(first.arrived.Add(w.options.MaxWait))
	if first.op.stage() == StageMaintenance || remaining < 0 {
		remaining = 0
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	accept := func(r writeRequest) {
		if compatible(r, batch, pending) {
			batch = append(batch, r)
		} else {
			pending = append(pending, r)
		}
	}
	for len(batch) < w.options.BatchSize && len(pending) < QueueLimit {
		select {
		case r, ok := <-w.queue:
			if !ok {
				return batch, pending
			}
			accept(r)
		default:
			if remaining <= 0 {
				return batch, pending
			}
			select {
			case r, ok := <-w.queue:
				if !ok {
					return batch, pending
				}
				accept(r)
			case <-timer.C:
				return batch, pending
			}
		}
	}
	return batch, pending
}
