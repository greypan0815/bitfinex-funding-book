package fundingbook

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type socket interface {
	WriteJSON(any) error
	ReadMessage() (int, []byte, error)
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
	SetReadLimit(int64)
	Close() error
}
type connector func(context.Context) (socket, error)

func publicConnector(ctx context.Context) (socket, error) {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second, Proxy: http.ProxyFromEnvironment, NetDialContext: (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext}
	conn, response, err := dialer.DialContext(ctx, PublicURL, nil)
	if response != nil && response.Body != nil {
		response.Body.Close()
	}
	return conn, err
}

type Service struct {
	mu                                  sync.Mutex
	config                              Config
	book                                *Book
	writer                              *Writer
	connect                             connector
	now                                 func() time.Time
	jitter                              func() float64
	startedAt, lastSampleAt, lastBucket *time.Time
	reconnects, missed                  uint64
	failure                             any
	running                             bool
}

func New(c Config, sink Sink) (*Service, error) {
	book, err := NewBook(c)
	if err != nil {
		return nil, err
	}
	writer, err := NewWriter(c, sink)
	if err != nil {
		return nil, err
	}
	return &Service{config: c, book: book, writer: writer, connect: publicConnector, now: time.Now, jitter: rand.Float64}, nil
}

// Capture returns a detached snapshot of the current book without persisting it.
// Callers must independently evaluate source/pipeline health (see Health).
func (s *Service) Capture() (Snapshot, error) {
	return s.book.Snapshot(s.now(), false, s.writer.Dropped())
}
func (s *Service) receive(ctx context.Context, conn socket) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.book.Connect(); err != nil {
		return err
	}
	conn.SetReadLimit(s.config.MaxFrameBytes)
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			closeSocket(conn)
		case <-done:
		}
	}()
	send := func(v any) error {
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		return conn.WriteJSON(v)
	}
	if err := send(map[string]any{"event": "conf", "flags": SequenceFlag}); err != nil {
		return err
	}
	snapshotDeadline := time.Now().Add(s.config.InitialSnapshotTimeout)
	lastProgress := time.Now()
	for {
		initialized, previous := s.book.progress()
		deadline := snapshotDeadline
		if initialized {
			deadline = lastProgress.Add(s.config.StaleAfter)
		}
		if !time.Now().Before(deadline) {
			s.book.Disconnect("feed_timeout")
			return errors.New("feed_timeout")
		}
		if err := conn.SetReadDeadline(deadline); err != nil {
			return err
		}
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		action, err := s.book.Feed(raw, s.now())
		if err != nil {
			return err
		}
		_, sequence := s.book.progress()
		if sequence != nil && (previous == nil || *sequence != *previous) {
			lastProgress = time.Now()
		}
		if action == "subscribe" {
			if err := send(s.book.Subscription()); err != nil {
				return err
			}
		}
	}
}
func (s *Service) feedLoop(ctx context.Context) error {
	attempts := 0
	for ctx.Err() == nil {
		started := time.Now()
		conn, err := s.connect(ctx)
		if err == nil {
			err = func() error { defer closeSocket(conn); return s.receive(ctx, conn) }()
		}
		// Each case sets its reason exactly once. A resync has already put the
		// book in the "gap" state with its own reason, which Disconnect keeps
		// while it clears the levels; any other failure is a transport failure.
		var resync *ResyncError
		reason := "transport_failure_or_timeout"
		if errors.As(err, &resync) {
			reason = resync.Reason
		}
		s.book.Disconnect(reason)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.mu.Lock()
		s.reconnects++
		s.mu.Unlock()
		if time.Since(started) >= 5*time.Minute {
			attempts = 0
		}
		exponent := attempts
		if exponent > 10 {
			exponent = 10
		}
		delay := s.config.ReconnectBase * time.Duration(1<<exponent)
		if delay > s.config.ReconnectMax {
			delay = s.config.ReconnectMax
		}
		delay = time.Duration(float64(delay) * (1 + 0.25*s.jitter()))
		if delay > s.config.ReconnectMax {
			delay = s.config.ReconnectMax
		}
		attempts++
		if !wait(ctx, delay) {
			return ctx.Err()
		}
	}
	return ctx.Err()
}
func (s *Service) sampleNow() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := utc(s.now())
	bucket := now.Truncate(time.Minute)
	if s.lastBucket != nil {
		if !bucket.After(*s.lastBucket) {
			return false, nil
		}
		gap := int64(bucket.Sub(*s.lastBucket)/time.Minute) - 1
		if gap > 0 {
			s.missed += uint64(gap)
		}
	}
	snapshot, err := s.book.Snapshot(now, true, s.writer.Dropped())
	if err != nil {
		return false, err
	}
	quality := snapshot.Features["quality"].(map[string]any)
	quality["missed_sampling_intervals"] = s.missed
	quality["writer_at_capture"] = s.writer.Health(now)
	offered, err := s.writer.Offer(snapshot)
	if err != nil {
		return false, err
	}
	s.lastBucket = &bucket
	s.lastSampleAt = &now
	return offered, nil
}
func (s *Service) samplerLoop(ctx context.Context) error {
	for ctx.Err() == nil {
		now := s.now().UTC()
		delay := now.Truncate(time.Minute).Add(time.Minute).Sub(now)
		if !wait(ctx, delay) {
			return ctx.Err()
		}
		if _, err := s.sampleNow(); err != nil {
			return err
		}
	}
	return ctx.Err()
}
func (s *Service) Health() map[string]any {
	now := utc(s.now())
	s.mu.Lock()
	defer s.mu.Unlock()
	writer, regression, reference := s.writer.health(now)
	feed, reason := s.book.Status(now)
	for _, t := range []*time.Time{s.startedAt, s.lastSampleAt} {
		if t != nil && now.Before(*t) {
			regression = true
		}
	}
	lag := age(now, reference)
	stale := regression || reference == nil
	if value, ok := lag.(float64); ok && value > s.config.PipelineLag.Seconds() {
		stale = true
	}
	for _, key := range []string{"in_flight_age_seconds", "oldest_pending_age_seconds"} {
		if value, ok := writer[key].(float64); ok && value > s.config.PipelineLag.Seconds() {
			stale = true
		}
	}
	status := "unhealthy"
	if feed == "healthy" && !stale && writer["last_error"] == nil && s.failure == nil {
		status = "healthy"
	}
	return map[string]any{"status": status, "feed_status": feed, "feed_reason": reason, "pipeline_lag_seconds": lag, "clock_regression": regression, "reconnects": s.reconnects, "missed_sampling_intervals": s.missed, "last_sample_at": iso(s.lastSampleAt), "task_failure": s.failure, "writer": writer}
}

// Run is self-contained: transport and sink failures are contained here and do
// not panic or exit the host process. Shutdown drains the writer for a finite
// window.
func (s *Service) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return errors.New("book_service_already_started")
	}
	s.running = true
	started := utc(s.now())
	s.startedAt = &started
	s.mu.Unlock()
	feedCtx, stopFeed := context.WithCancel(ctx)
	writerCtx, stopWriter := context.WithCancel(context.Background())
	defer stopFeed()
	defer stopWriter()
	type outcome struct {
		name string
		err  error
	}
	results := make(chan outcome, 3)
	start := func(name string, run func() error) <-chan struct{} {
		done := make(chan struct{})
		go func() {
			var err error
			defer close(done)
			defer func() {
				if recover() != nil {
					err = errors.New("book_task_panicked")
				}
				results <- outcome{name, err}
			}()
			err = run()
		}()
		return done
	}
	feedDone := start("feed", func() error { return s.feedLoop(feedCtx) })
	samplerDone := start("sampler", func() error { return s.samplerLoop(feedCtx) })
	writerDone := start("writer", func() error { return s.writer.Run(writerCtx, s.now) })
	var result error
	select {
	case <-ctx.Done():
	case <-results:
		if ctx.Err() == nil {
			result = errors.New("collector_task_stopped")
		}
	}
	stopFeed()
	// Join producers before closing queue admission. The additional two-second
	// cancellation bound protects the host from a broken injected transport.
	producerDeadline := time.Now().Add(2 * time.Second)
	feedJoined := joinUntil(feedDone, producerDeadline)
	samplerJoined := joinUntil(samplerDone, producerDeadline)
	if !feedJoined || !samplerJoined {
		result = errors.New("collector_shutdown_timeout")
	}
	s.writer.closeAdmission()
	s.book.Disconnect("collector_stopped")
	deadline := time.Now().Add(s.config.ShutdownDrain)
	for !s.writer.idle() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	stopWriter()
	if !joinUntil(writerDone, time.Now().Add(2*time.Second)) {
		result = errors.New("collector_shutdown_timeout")
	}
	s.writer.DiscardPending()
	if result != nil {
		s.mu.Lock()
		s.failure = result.Error()
		s.mu.Unlock()
	}
	// An injected sink that ignores context can retain at most one writer. The
	// MySQL sink has independent finite driver/query deadlines.
	return result
}

func joinUntil(done <-chan struct{}, deadline time.Time) bool {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// Also used by the cancellation goroutine: a faulty custom Close implementation
// cannot panic across the goroutine boundary and terminate the host process.
func closeSocket(conn socket) { defer func() { _ = recover() }(); _ = conn.Close() }
