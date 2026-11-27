package fundingbook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

// Byte limits complement row capacity: large depth captures must not occupy
// the entire shared 512 MiB listener container while MySQL is unavailable.
const MaxQueuedSnapshotBytes = 8 << 20
const MaxSnapshotBytes = 1 << 20

type Sink interface {
	Write(context.Context, Snapshot) error
}

// Writer has exactly one synchronous sink call at a time, never a goroutine per
// retry. Custom sinks must honor context/finite I/O deadlines like MySQLSink.
type Writer struct {
	mu                                          sync.Mutex
	sink                                        Sink
	config                                      Config
	queue                                       []Snapshot
	queueBytes                                  int
	sizes                                       map[string]int
	pending                                     map[string]time.Time
	notify                                      chan struct{}
	inFlight                                    *Snapshot
	inFlightStarted, lastSuccess, lastPersisted *time.Time
	dropped, failures, written                  uint64
	lastError                                   any
	accepting                                   bool
}

func NewWriter(c Config, sink Sink) (*Writer, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if sink == nil {
		return nil, errors.New("snapshot sink required")
	}
	return &Writer{config: c, sink: sink, pending: make(map[string]time.Time), sizes: make(map[string]int), notify: make(chan struct{}, 1), accepting: true}, nil
}
func detach(s Snapshot) (Snapshot, int, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return Snapshot{}, 0, errors.New("invalid_snapshot")
	}
	if len(raw) > MaxSnapshotBytes {
		return Snapshot{}, len(raw), nil
	}
	var result Snapshot
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err = d.Decode(&result); err != nil {
		return Snapshot{}, 0, errors.New("invalid_snapshot")
	}
	// Reserve room for the drop counter updated under the admission lock.
	return result, len(raw) + 32, nil
}
func (w *Writer) Offer(s Snapshot) (bool, error) {
	detached, size, err := detach(s)
	if err != nil {
		return false, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.accepting || size > MaxSnapshotBytes {
		w.dropped++
		return false, nil
	}
	if _, exists := w.pending[s.SnapshotID]; exists {
		return false, nil
	}
	for len(w.queue) >= w.config.WriterCapacity || w.queueBytes+size > MaxQueuedSnapshotBytes {
		old := w.queue[0]
		w.queue[0] = Snapshot{}
		w.queue = w.queue[1:]
		delete(w.pending, old.SnapshotID)
		w.queueBytes -= w.sizes[old.SnapshotID]
		delete(w.sizes, old.SnapshotID)
		w.dropped++
	}
	detached.DroppedCount = w.dropped
	w.queue = append(w.queue, detached)
	w.sizes[detached.SnapshotID] = size
	w.queueBytes += size
	w.pending[detached.SnapshotID] = detached.CapturedAt
	select {
	case w.notify <- struct{}{}:
	default:
	}
	return true, nil
}
func (w *Writer) Dropped() uint64 { w.mu.Lock(); defer w.mu.Unlock(); return w.dropped }
func (w *Writer) next(ctx context.Context, now func() time.Time) (Snapshot, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		w.mu.Lock()
		if len(w.queue) > 0 {
			s := w.queue[0]
			w.queueBytes -= w.sizes[s.SnapshotID]
			delete(w.sizes, s.SnapshotID)
			w.queue[0] = Snapshot{}
			w.queue = w.queue[1:]
			started := utc(now())
			w.inFlight = &s
			w.inFlightStarted = &started
			w.mu.Unlock()
			return s, nil
		}
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return Snapshot{}, ctx.Err()
		case <-w.notify:
		}
	}
}
func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func (w *Writer) writeNext(ctx context.Context, now func() time.Time) error {
	s, err := w.next(ctx, now)
	if err != nil {
		return err
	}
	succeeded := false
	defer func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.pending, s.SnapshotID)
		w.inFlight = nil
		w.inFlightStarted = nil
		if !succeeded {
			w.dropped++
		}
	}()
	for attempt := 0; attempt < w.config.WriteAttempts; attempt++ {
		writeCtx, cancel := context.WithTimeout(ctx, w.config.WriteTimeout)
		err = w.sink.Write(writeCtx, s)
		cancel()
		w.mu.Lock()
		if err == nil {
			completed := utc(now())
			w.written++
			w.lastSuccess = &completed
			captured := s.CapturedAt
			w.lastPersisted = &captured
			w.lastError = nil
			succeeded = true
			w.mu.Unlock()
			return nil
		}
		w.failures++
		w.lastError = "snapshot_write_failed"
		w.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt+1 < w.config.WriteAttempts && !wait(ctx, w.config.RetryDelay*time.Duration(1<<attempt)) {
			return ctx.Err()
		}
	}
	return nil // Exhaustion is accounted loss; feed and sampler continue independently.
}
func (w *Writer) Run(ctx context.Context, now func() time.Time) error {
	for {
		if err := w.writeNext(ctx, now); err != nil {
			return err
		}
	}
}
func (w *Writer) DiscardPending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := len(w.queue)
	for _, s := range w.queue {
		delete(w.pending, s.SnapshotID)
	}
	w.queue = nil
	w.sizes = make(map[string]int)
	w.queueBytes = 0
	w.dropped += uint64(n)
	return n
}
func (w *Writer) idle() bool { w.mu.Lock(); defer w.mu.Unlock(); return len(w.pending) == 0 }
func age(now time.Time, t *time.Time) any {
	if t == nil {
		return nil
	}
	s := now.Sub(*t).Seconds()
	if s < 0 {
		s = 0
	}
	return s
}
func (w *Writer) health(now time.Time) (map[string]any, bool, *time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var oldest *time.Time
	regression := false
	for _, t := range []*time.Time{w.inFlightStarted, w.lastSuccess, w.lastPersisted} {
		if t != nil && now.Before(*t) {
			regression = true
		}
	}
	for _, t := range w.pending {
		v := t
		if oldest == nil || v.Before(*oldest) {
			oldest = &v
		}
		if now.Before(v) {
			regression = true
		}
	}
	h := map[string]any{"queue_size": len(w.queue), "queue_capacity": w.config.WriterCapacity, "queue_bytes": w.queueBytes, "queue_byte_capacity": MaxQueuedSnapshotBytes, "in_flight": w.inFlight != nil, "in_flight_age_seconds": age(now, w.inFlightStarted), "dropped_count": w.dropped, "write_failures": w.failures, "written_count": w.written, "last_error": w.lastError, "oldest_pending_age_seconds": age(now, oldest), "last_persisted_captured_at": iso(w.lastPersisted), "last_success_at": iso(w.lastSuccess)}
	return h, regression, copyTime(w.lastPersisted)
}
func (w *Writer) Health(now time.Time) map[string]any { h, _, _ := w.health(now); return h }

func (w *Writer) closeAdmission() { w.mu.Lock(); defer w.mu.Unlock(); w.accepting = false }
