package fundingbook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeSink struct {
	mu         sync.Mutex
	failures   int
	calls      []string
	rows       []Snapshot
	entered    chan struct{}
	release    chan struct{}
	panicWrite bool
}

func (f *fakeSink) Write(ctx context.Context, s Snapshot) error {
	f.mu.Lock()
	f.calls = append(f.calls, s.SnapshotID)
	fail := f.failures > 0
	if fail {
		f.failures--
	}
	panicWrite := f.panicWrite
	f.mu.Unlock()
	if panicWrite {
		panic("secret_sink_failure")
	}
	if f.entered != nil {
		select {
		case f.entered <- struct{}{}:
		default:
		}
	}
	if f.release != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.release:
		}
	}
	if fail {
		return errors.New("secret_database_url_must_not_appear")
	}
	f.mu.Lock()
	f.rows = append(f.rows, s)
	f.mu.Unlock()
	return nil
}
func writerFor(t *testing.T, sink Sink, capacity int) *Writer {
	t.Helper()
	c := DefaultConfig()
	c.WriterCapacity = capacity
	c.RetryDelay = 0
	w, err := NewWriter(c, sink)
	if err != nil {
		t.Fatal(err)
	}
	return w
}
func offer(t *testing.T, w *Writer, s Snapshot) {
	t.Helper()
	ok, err := w.Offer(s)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
}
func writeOne(t *testing.T, w *Writer) {
	t.Helper()
	if err := w.writeNext(context.Background(), func() time.Time { return testNow }); err != nil {
		t.Fatal(err)
	}
}
func TestBoundedQueueAndDetachedSnapshot(t *testing.T) {
	sink := &fakeSink{}
	w := writerFor(t, sink, 2)
	rows := []Snapshot{snapshot(t, ready(t), 0), snapshot(t, ready(t), 1), snapshot(t, ready(t), 2)}
	for _, s := range rows {
		offer(t, w, s)
	}
	equal(t, w.Health(testNow)["queue_size"], 2)
	equal(t, w.Dropped(), 1)
	rows[2].Features["book_features"] = "mutated"
	writeOne(t, w)
	writeOne(t, w)
	equal(t, sink.calls, []string{rows[1].SnapshotID, rows[2].SnapshotID})
	equal(t, sink.rows[1].DroppedCount, 1)
	if _, ok := sink.rows[1].Features["book_features"].(map[string]any); !ok {
		t.Fatal("queue aliased caller")
	}
	if !w.idle() {
		t.Fatal("pending identities leaked")
	}
}
func TestRetryIdentityDedupeAndExhaustion(t *testing.T) {
	sink := &fakeSink{failures: 2}
	w := writerFor(t, sink, 2)
	row := snapshot(t, ready(t), 0)
	offer(t, w, row)
	ok, err := w.Offer(row)
	if ok || err != nil {
		t.Fatal(ok, err)
	}
	writeOne(t, w)
	equal(t, sink.calls, []string{row.SnapshotID, row.SnapshotID, row.SnapshotID})
	equal(t, w.Health(testNow)["written_count"], 1)
	equal(t, w.Health(testNow)["write_failures"], 2)
	sink = &fakeSink{failures: 10}
	w = writerFor(t, sink, 2)
	offer(t, w, row)
	writeOne(t, w)
	equal(t, len(sink.calls), 3)
	equal(t, w.Dropped(), 1)
	equal(t, w.Health(testNow)["last_error"], "snapshot_write_failed")
	raw, _ := json.Marshal(w.Health(testNow))
	if strings.Contains(string(raw), "secret") {
		t.Fatal("leaked sink error")
	}
}
func TestBlockedSinkKeepsOneInFlightAndBoundedQueue(t *testing.T) {
	sink := &fakeSink{entered: make(chan struct{}, 1), release: make(chan struct{})}
	w := writerFor(t, sink, 2)
	offer(t, w, snapshot(t, ready(t), 0))
	done := make(chan error, 1)
	go func() { done <- w.writeNext(context.Background(), func() time.Time { return testNow }) }()
	<-sink.entered
	for i := 0; i < 20; i++ {
		offer(t, w, snapshot(t, ready(t), i))
	}
	equal(t, w.Health(testNow)["queue_size"], 2)
	equal(t, w.Dropped(), 18)
	w.mu.Lock()
	equal(t, len(w.pending), 3)
	w.mu.Unlock()
	sink.mu.Lock()
	equal(t, len(sink.calls), 1)
	sink.mu.Unlock()
	close(sink.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	equal(t, w.DiscardPending(), 2)
	if !w.idle() {
		t.Fatal("pending snapshots remain")
	}
}
func TestWriterCancellationLossAndAdmissionClose(t *testing.T) {
	sink := &fakeSink{entered: make(chan struct{}, 1), release: make(chan struct{})}
	w := writerFor(t, sink, 2)
	offer(t, w, snapshot(t, ready(t), 0))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.writeNext(ctx, time.Now) }()
	<-sink.entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	equal(t, w.Dropped(), 1)
	w.closeAdmission()
	ok, err := w.Offer(snapshot(t, ready(t), 0))
	if ok || err != nil {
		t.Fatal(ok, err)
	}
	equal(t, w.Dropped(), 2)
	if !w.idle() {
		t.Fatal("late admission")
	}
}

type fakeSocket struct {
	mu         sync.Mutex
	frames     [][]byte
	sent       []map[string]any
	deadline   time.Time
	limit      int64
	closed     chan struct{}
	once       sync.Once
	onEnd      func()
	failAtEnd  bool
	panicRead  bool
	panicClose bool
}

func newSocket(frames ...string) *fakeSocket {
	f := &fakeSocket{closed: make(chan struct{})}
	for _, s := range frames {
		f.frames = append(f.frames, []byte(s))
	}
	return f
}
func (f *fakeSocket) WriteJSON(v any) error {
	raw, _ := json.Marshal(v)
	var m map[string]any
	json.Unmarshal(raw, &m)
	f.mu.Lock()
	f.sent = append(f.sent, m)
	f.mu.Unlock()
	return nil
}
func (f *fakeSocket) SetReadDeadline(t time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deadline = t
	return nil
}
func (f *fakeSocket) SetWriteDeadline(time.Time) error { return nil }
func (f *fakeSocket) SetReadLimit(n int64)             { f.mu.Lock(); defer f.mu.Unlock(); f.limit = n }
func (f *fakeSocket) Close() error {
	f.once.Do(func() { close(f.closed) })
	if f.panicClose {
		panic("broken socket close")
	}
	return nil
}
func (f *fakeSocket) ReadMessage() (int, []byte, error) {
	if f.panicRead {
		panic("secret_transport_failure")
	}
	f.mu.Lock()
	if len(f.frames) > 0 {
		raw := f.frames[0]
		f.frames = f.frames[1:]
		f.mu.Unlock()
		return 1, raw, nil
	}
	deadline := f.deadline
	onEnd := f.onEnd
	fail := f.failAtEnd
	f.mu.Unlock()
	if onEnd != nil {
		onEnd()
	}
	if fail {
		return 0, nil, errors.New("fake_closed")
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-f.closed:
		return 0, nil, errors.New("closed")
	case <-timer.C:
		return 0, nil, errors.New("timeout")
	}
}
func sessionFrames(amount int) []string {
	return []string{`{"event":"info","version":2}`, `{"event":"conf","flags":65536,"status":"OK"}`, `{"event":"subscribed","channel":"book","symbol":"fUSD","prec":"P0","freq":"F0","len":"100","chanId":42}`, fmt.Sprintf(`[42,[[0.0002,2,1,%d]],1]`, amount), `[42,"hb",2]`}
}
func serviceFor(t *testing.T, sink Sink) *Service {
	t.Helper()
	c := DefaultConfig()
	c.RetryDelay = 0
	s, err := New(c, sink)
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return testNow }
	return s
}
func TestTransportConfAcknowledgmentBeforeSubscribe(t *testing.T) {
	s := serviceFor(t, &fakeSink{})
	conn := newSocket(sessionFrames(10)...)
	conn.failAtEnd = true
	if err := s.receive(context.Background(), conn); err == nil {
		t.Fatal("expected fake close")
	}
	equal(t, conn.sent[0], map[string]any{"event": "conf", "flags": 65536})
	equal(t, conn.sent[1]["channel"], "book")
	equal(t, conn.sent[1]["symbol"], "fUSD")
	equal(t, conn.limit, 1048576)
	equal(t, side(t, s.book, "offer")["total_amount"], "10")
	s = serviceFor(t, &fakeSink{})
	conn = newSocket(`{"event":"conf","flags":0,"status":"OK"}`)
	if err := s.receive(context.Background(), conn); err == nil {
		t.Fatal("wrong acknowledgment accepted")
	}
	equal(t, len(conn.sent), 1)
}
func TestInitialSnapshotDeadlineDoesNotMoveForHeartbeat(t *testing.T) {
	s := serviceFor(t, &fakeSink{})
	s.config.InitialSnapshotTimeout = time.Second
	frames := sessionFrames(10)[:3]
	frames = append(frames, `[42,"hb",0]`)
	conn := newSocket(frames...)
	start := time.Now()
	if err := s.receive(context.Background(), conn); err == nil {
		t.Fatal("silent feed accepted")
	}
	if elapsed := time.Since(start); elapsed < 900*time.Millisecond || elapsed > 2*time.Second {
		t.Fatal(elapsed)
	}
	equal(t, snapshot(t, s.book, 0).Status, "unknown")
	equal(t, snapshot(t, s.book, 0).Features["book_features"], nil)
}
func TestFeedGapClearsFeatures(t *testing.T) {
	s := serviceFor(t, &fakeSink{})
	frames := append(sessionFrames(10), `[42,"hb",4]`)
	conn := newSocket(frames...)
	if err := s.receive(context.Background(), conn); err == nil {
		t.Fatal("gap accepted")
	}
	equal(t, snapshot(t, s.book, 0).Status, "gap")
	equal(t, snapshot(t, s.book, 0).Features["book_features"], nil)
}
func TestReconnectReplacesBookIdentityAndDepth(t *testing.T) {
	s := serviceFor(t, &fakeSink{})
	s.config.ReconnectBase = time.Millisecond
	s.config.ReconnectMax = time.Millisecond
	s.jitter = func() float64 { return 0 }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var captures, ids []string
	index := 0
	s.connect = func(context.Context) (socket, error) {
		index++
		conn := newSocket(sessionFrames(index * 10)...)
		conn.failAtEnd = true
		conn.onEnd = func() {
			captures = append(captures, side(t, s.book, "offer")["total_amount"].(string))
			ids = append(ids, *s.book.connectionID)
			if index == 2 {
				cancel()
			}
		}
		return conn, nil
	}
	s.feedLoop(ctx)
	equal(t, captures, []string{"10", "20"})
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatal(ids)
	}
	equal(t, snapshot(t, s.book, 0).Status, "disconnected")
}
func TestSamplerMinuteDedupeNoBackfillAndPipelineLag(t *testing.T) {
	sink := &fakeSink{}
	s := serviceFor(t, sink)
	s.book = ready(t)
	now := testNow
	s.now = func() time.Time { return now }
	ok, err := s.sampleNow()
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	now = now.Add(20 * time.Second)
	ok, _ = s.sampleNow()
	if ok {
		t.Fatal("same minute twice")
	}
	now = now.Add(160 * time.Second)
	ok, _ = s.sampleNow()
	if !ok {
		t.Fatal("missing current sample")
	}
	equal(t, s.missed, 2)
	equal(t, s.writer.Health(now)["queue_size"], 2)
	equal(t, s.Health()["status"], "unhealthy")
	s.writer.DiscardPending()
	old := snapshot(t, ready(t), 0)
	old.CapturedAt = now.Add(-time.Hour)
	offer(t, s.writer, old)
	if err := s.writer.writeNext(context.Background(), s.now); err != nil {
		t.Fatal(err)
	}
	equal(t, s.Health()["pipeline_lag_seconds"], 3600)
	equal(t, s.Health()["status"], "unhealthy")
	now = testNow
	s.lastSampleAt = &now
	s.lastBucket = &now
	offer(t, s.writer, snapshot(t, s.book, 0))
	writeOne(t, s.writer)
	equal(t, s.Health()["status"], "healthy")
	future := now.Add(time.Minute)
	s.lastSampleAt = &future
	equal(t, s.Health()["clock_regression"], true)
	equal(t, s.Health()["status"], "unhealthy")
}
func TestShutdownJoinsReaderAndDrainsWriter(t *testing.T) {
	sink := &fakeSink{}
	s := serviceFor(t, sink)
	conn := newSocket()
	entered := make(chan struct{})
	var once sync.Once
	conn.onEnd = func() { once.Do(func() { close(entered) }) }
	s.connect = func(context.Context) (socket, error) { return conn, nil }
	offer(t, s.writer, snapshot(t, ready(t), 0))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	<-entered
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish")
	}
	select {
	case <-conn.closed:
	default:
		t.Fatal("socket leaked")
	}
	equal(t, s.writer.Health(testNow)["written_count"], 1)
	equal(t, s.writer.Health(testNow)["in_flight"], false)
	equal(t, s.writer.Health(testNow)["queue_size"], 0)
	equal(t, snapshot(t, s.book, 0).Status, "disconnected")
}
func TestShutdownCancelsBlockedWriterAndNoLateAdmission(t *testing.T) {
	sink := &fakeSink{entered: make(chan struct{}, 1), release: make(chan struct{})}
	s := serviceFor(t, sink)
	s.config.ShutdownDrain = 0
	s.connect = func(context.Context) (socket, error) { return newSocket(), nil }
	offer(t, s.writer, snapshot(t, ready(t), 0))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	<-sink.entered
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation failed")
	}
	equal(t, s.writer.Dropped(), 1)
	equal(t, s.writer.Health(testNow)["in_flight"], false)
	ok, err := s.sampleNow()
	if ok || err != nil {
		t.Fatal("sample admitted after stop", ok, err)
	}
	if !s.writer.idle() {
		t.Fatal("orphan pending capture")
	}
}
func TestWorkerPanicsAreContainedAndSocketCloses(t *testing.T) {
	for _, which := range []string{"feed", "writer"} {
		t.Run(which, func(t *testing.T) {
			sink := &fakeSink{panicWrite: which == "writer"}
			s := serviceFor(t, sink)
			s.config.ShutdownDrain = 0
			conn := newSocket()
			conn.panicRead = which == "feed"
			conn.panicClose = true
			connected := false
			s.connect = func(context.Context) (socket, error) { connected = true; return conn, nil }
			if which == "writer" {
				offer(t, s.writer, snapshot(t, ready(t), 0))
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := s.Run(ctx); err == nil {
				t.Fatal("panic not surfaced as module failure")
			}
			if connected {
				select {
				case <-conn.closed:
				default:
					t.Fatal("panic leaked connection")
				}
			}
			equal(t, s.Health()["task_failure"], "collector_task_stopped")
			raw, _ := json.Marshal(s.Health())
			if strings.Contains(string(raw), "secret") {
				t.Fatal("raw panic leaked")
			}
		})
	}
}

// feedLoopReasonAfterFirstSession runs one session built from frames, then
// returns the book's quality reason as seen when the loop dials again.
func feedLoopReasonAfterFirstSession(t *testing.T, frames []string) (any, any) {
	t.Helper()
	s := serviceFor(t, &fakeSink{})
	s.config.ReconnectBase = time.Millisecond
	s.config.ReconnectMax = time.Millisecond
	s.jitter = func() float64 { return 0 }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var status, reason any
	calls := 0
	s.connect = func(context.Context) (socket, error) {
		calls++
		if calls == 2 {
			captured := snapshot(t, s.book, 0)
			status = captured.Status
			reason = captured.Features["quality"].(map[string]any)["reason"]
			cancel()
			return nil, errors.New("dial_stopped")
		}
		conn := newSocket(frames...)
		conn.failAtEnd = true
		return conn, nil
	}
	s.feedLoop(ctx)
	return status, reason
}
func TestFeedLoopDisconnectReasonPerCase(t *testing.T) {
	status, reason := feedLoopReasonAfterFirstSession(t, append(sessionFrames(10), `[42,"hb",4]`))
	equal(t, status, "gap")
	equal(t, reason, "sequence_gap_or_reordering")

	status, reason = feedLoopReasonAfterFirstSession(t, sessionFrames(10))
	equal(t, status, "disconnected")
	equal(t, reason, "transport_failure_or_timeout")
}
