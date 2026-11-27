package fundingbook

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"strconv"
	"sync"
	"time"
)

// Snapshot is a detached immutable capture when accepted by Writer. Decimal
// feature values are JSON strings. Times are UTC with DATETIME(6) precision.
type Snapshot struct {
	SnapshotID    string         `json:"snapshot_id"`
	Symbol        string         `json:"symbol"`
	CapturedAt    time.Time      `json:"captured_at"`
	ObservedAt    *time.Time     `json:"observed_at"`
	ConnectionID  *string        `json:"connection_id"`
	LastSequence  *int64         `json:"last_sequence"`
	Status        string         `json:"status"`
	SchemaVersion int            `json:"schema_version"`
	Features      map[string]any `json:"features"`
	DroppedCount  uint64         `json:"dropped_count"`
	ExpiresAt     time.Time      `json:"expires_at"`
}

type levelKey struct {
	side, rate string
	period     int64
}
type level struct {
	side          string
	rate, amount  *big.Rat
	period, count int64
}

func (l level) key() levelKey { return levelKey{l.side, decimalText(l.rate), l.period} }

type Book struct {
	mu                                               sync.RWMutex
	config                                           Config
	connectionID                                     *string
	channelID                                        int64
	observedAt, lastBookUpdateAt, snapshotReceivedAt *time.Time
	lastSequence                                     *int64
	lastDigest                                       [32]byte
	levels                                           map[levelKey]level
	totalCount                                       int64
	state, reason                                    string
	configured                                       bool
	duplicates, resyncs                              uint64
}

type ResyncError struct{ Reason string }

func (e *ResyncError) Error() string { return e.Reason }
func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", errors.New("snapshot_identity_unavailable")
	}
	b[6] = (b[6] & 15) | 64
	b[8] = (b[8] & 63) | 128
	s := hex.EncodeToString(b[:])
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:], nil
}
func utc(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }
func copyTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}
func iso(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format("2006-01-02T15:04:05.999999-07:00")
}
func NewBook(c Config) (*Book, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	c.DailyBPSBuckets = append([]string(nil), c.DailyBPSBuckets...)
	return &Book{config: c, state: "unknown", reason: "not_connected", levels: make(map[levelKey]level)}, nil
}
func (b *Book) Connect() error {
	id, err := newID()
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.connectionID = &id
	b.channelID = 0
	b.observedAt = nil
	b.lastBookUpdateAt = nil
	b.snapshotReceivedAt = nil
	b.lastSequence = nil
	b.lastDigest = [32]byte{}
	b.levels = make(map[levelKey]level)
	b.totalCount = 0
	b.configured = false
	b.state = "unknown"
	b.reason = "awaiting_snapshot"
	return nil
}
func (b *Book) Disconnect(reason string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.levels = make(map[levelKey]level)
	b.totalCount = 0
	if b.state != "gap" && b.state != "disconnected" {
		b.state = "disconnected"
		b.reason = reason
	}
}
func (b *Book) resync(reason string) error {
	b.levels = make(map[levelKey]level)
	b.totalCount = 0
	b.state = "gap"
	b.reason = reason
	b.resyncs++
	return &ResyncError{reason}
}
func (b *Book) initialized() bool { return b.snapshotReceivedAt != nil && b.state == "healthy" }
func (b *Book) Initialized() bool { b.mu.RLock(); defer b.mu.RUnlock(); return b.initialized() }
func (b *Book) Subscription() map[string]any {
	return map[string]any{"event": "subscribe", "channel": "book", "symbol": b.config.Symbol, "prec": "P0", "freq": "F0", "len": strconv.Itoa(b.config.Depth)}
}
func integer(v any, min int64) (int64, error) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, errors.New("integer required")
	}
	i, err := strconv.ParseInt(string(n), 10, 64)
	if err != nil || i < min {
		return 0, errors.New("invalid integer")
	}
	return i, nil
}
func numeric(v any) (*big.Rat, error) {
	n, ok := v.(json.Number)
	if !ok {
		return nil, errors.New("number required")
	}
	return parseDecimal(string(n))
}

// Feed accepts only a single public subscription on this connection. Sequence is
// the last frame field, so provider-compatible extension fields remain allowed.
func (b *Book) Feed(raw []byte, receivedAt time.Time) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.connectionID == nil || b.state == "gap" || b.state == "disconnected" {
		return "", b.resync("frame_without_connection")
	}
	if int64(len(raw)) > b.config.MaxFrameBytes {
		return "", b.resync("frame_too_large")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var frame any
	if err := decoder.Decode(&frame); err != nil {
		return "", b.resync("invalid_frame")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return "", b.resync("invalid_frame")
	}
	if event, ok := frame.(map[string]any); ok {
		return b.event(event)
	}
	arr, ok := frame.([]any)
	if !ok {
		return "", b.resync("invalid_frame")
	}
	return "", b.data(arr, utc(receivedAt))
}
func (b *Book) event(f map[string]any) (string, error) {
	switch f["event"] {
	case "info":
		if v, ok := f["version"]; ok {
			i, err := integer(v, 0)
			if err != nil || i != 2 {
				return "", b.resync("unsupported_protocol")
			}
		}
		if p, ok := f["platform"]; ok {
			m, valid := p.(map[string]any)
			if !valid {
				return "", b.resync("invalid_frame")
			}
			if s, exists := m["status"]; exists {
				v, err := integer(s, 0)
				if err != nil || v != 1 {
					return "", b.resync("provider_restart_or_maintenance")
				}
			}
		}
		if c, ok := f["code"]; ok {
			v, err := integer(c, 0)
			if err != nil {
				return "", b.resync("invalid_frame")
			}
			if v == 20051 || v == 20060 || v == 20061 {
				return "", b.resync("provider_restart_or_maintenance")
			}
		}
	case "conf":
		flags, err := integer(f["flags"], 0)
		if b.configured || f["status"] != "OK" || err != nil || flags != SequenceFlag {
			return "", b.resync("sequence_configuration_rejected")
		}
		b.configured = true
		return "subscribe", nil
	case "subscribed":
		depth := ""
		switch v := f["len"].(type) {
		case string:
			depth = v
		case json.Number:
			depth = string(v)
		}
		if !b.configured || b.channelID != 0 || f["channel"] != "book" || f["symbol"] != b.config.Symbol || f["prec"] != "P0" || f["freq"] != "F0" || depth != strconv.Itoa(b.config.Depth) {
			return "", b.resync("subscription_mismatch")
		}
		id, err := integer(f["chanId"], 1)
		if err != nil {
			return "", b.resync("invalid_frame")
		}
		b.channelID = id
	case "error", "unsubscribed":
		return "", b.resync("provider_subscription_error")
	}
	return "", nil
}
func (b *Book) data(f []any, now time.Time) error {
	if len(f) < 3 || b.channelID == 0 {
		return b.resync("missing_subscription_or_sequence")
	}
	channel, err := integer(f[0], 1)
	if err != nil || channel != b.channelID {
		return b.resync("unexpected_channel")
	}
	sequence, err := integer(f[len(f)-1], 0)
	if err != nil {
		return b.resync("invalid_frame")
	}
	canonical, err := json.Marshal(f)
	if err != nil {
		return b.resync("invalid_frame")
	}
	digest := sha256.Sum256(canonical)
	if b.lastSequence != nil {
		if sequence == *b.lastSequence {
			if digest != b.lastDigest {
				return b.resync("conflicting_duplicate")
			}
			b.duplicates++
			return nil
		}
		if *b.lastSequence == int64(^uint64(0)>>1) || sequence != *b.lastSequence+1 {
			return b.resync("sequence_gap_or_reordering")
		}
	}
	if b.observedAt != nil && now.Before(*b.observedAt) {
		return b.resync("local_clock_regression")
	}
	if heartbeat, ok := f[1].(string); ok && heartbeat == "hb" {
		// Pre-snapshot heartbeats establish sequence only; they never initialize a book.
	} else {
		payload, ok := f[1].([]any)
		if !ok {
			return b.resync("unsupported_channel_payload")
		}
		if !b.initialized() {
			if len(payload) > b.config.MaxLevels {
				return b.resync("level_capacity_exceeded")
			}
			next := make(map[levelKey]level, len(payload))
			var totalCount int64
			for _, row := range payload {
				l, err := parseLevel(row)
				if err != nil {
					return b.resync("invalid_snapshot_level")
				}
				if _, exists := next[l.key()]; exists || l.count == 0 {
					return b.resync("invalid_snapshot_level")
				}
				if l.count > int64(^uint64(0)>>1)-totalCount {
					return b.resync("order_count_capacity_exceeded")
				}
				totalCount += l.count
				next[l.key()] = l
			}
			b.levels = next
			b.totalCount = totalCount
			b.snapshotReceivedAt = copyTime(&now)
			b.state = "healthy"
			b.reason = "continuous_sequence"
		} else {
			l, err := parseLevel(payload)
			if err != nil {
				return b.resync("invalid_frame")
			}
			oldCount := b.levels[l.key()].count
			remaining := b.totalCount - oldCount
			if l.count > int64(^uint64(0)>>1)-remaining {
				return b.resync("order_count_capacity_exceeded")
			}
			b.totalCount = remaining + l.count
			if l.count == 0 {
				delete(b.levels, l.key())
			} else {
				if _, exists := b.levels[l.key()]; !exists && len(b.levels) >= b.config.MaxLevels {
					return b.resync("level_capacity_exceeded")
				}
				b.levels[l.key()] = l
			}
		}
		b.lastBookUpdateAt = copyTime(&now)
	}
	b.lastSequence = &sequence
	b.lastDigest = digest
	b.observedAt = copyTime(&now)
	return nil
}
func parseLevel(v any) (level, error) {
	bad := errors.New("invalid funding level")
	row, ok := v.([]any)
	if !ok || len(row) < 4 {
		return level{}, bad
	}
	rate, err := numeric(row[0])
	if err != nil || rate.Sign() < 0 {
		return level{}, bad
	}
	period, err := integer(row[1], 1)
	if err != nil || period > 365 {
		return level{}, bad
	}
	count, err := integer(row[2], 0)
	if err != nil {
		return level{}, bad
	}
	amount, err := numeric(row[3])
	if err != nil || amount.Sign() == 0 || (count == 0 && abs(amount).Cmp(big.NewRat(1, 1)) != 0) {
		return level{}, bad
	}
	side := "offer"
	if amount.Sign() < 0 {
		side = "bid"
	}
	return level{side, rate, abs(amount), period, count}, nil
}
func (b *Book) status(now time.Time) string {
	if b.state != "healthy" {
		return b.state
	}
	if b.observedAt == nil || now.Before(*b.observedAt) {
		return "unknown"
	}
	if now.Sub(*b.observedAt) > b.config.StaleAfter {
		return "stale"
	}
	return "healthy"
}
func (b *Book) Status(now time.Time) (string, string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.status(now), b.reason
}
func (b *Book) progress() (bool, *int64) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.lastSequence == nil {
		return b.initialized(), nil
	}
	v := *b.lastSequence
	return b.initialized(), &v
}
func (b *Book) Snapshot(now time.Time, periodic bool, dropped uint64) (Snapshot, error) {
	id, err := newID()
	if err != nil {
		return Snapshot{}, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	now = utc(now)
	status := b.status(now)
	reason := b.reason
	if status == "stale" {
		reason = "feed_age_exceeded"
	}
	if status == "unknown" {
		reason = "no_current_snapshot"
	}
	var age any
	if b.observedAt != nil {
		seconds := now.Sub(*b.observedAt).Seconds()
		if seconds < 0 {
			seconds = 0
		}
		age = seconds
	}
	var features any
	if status == "healthy" {
		features = b.features()
	}
	kind := "ad_hoc"
	var bucket any
	if periodic {
		kind = "periodic"
		t := now.Truncate(time.Minute)
		bucket = iso(&t)
	}
	result := Snapshot{SnapshotID: id, Symbol: b.config.Symbol, CapturedAt: now, ObservedAt: copyTime(b.observedAt), Status: status, SchemaVersion: SchemaVersion, DroppedCount: dropped, ExpiresAt: now.AddDate(0, 0, b.config.RetentionDays), Features: map[string]any{
		"provenance":  map[string]any{"provider": "bitfinex", "channel": "book", "precision": "P0", "frequency": "F0", "requested_depth": b.config.Depth, "limited_depth": true, "rate_unit": "daily_fraction", "amount_unit": b.config.Symbol[1:], "bps_unit": "daily_rate_basis_points", "sequence_flag": SequenceFlag, "timestamp_source": "collector_receipt_utc", "raw_event_retained": false},
		"quality":     map[string]any{"reason": reason, "age_seconds": age, "last_book_update_at": iso(b.lastBookUpdateAt), "snapshot_received_at": iso(b.snapshotReceivedAt), "duplicate_frames": b.duplicates, "resync_count": b.resyncs, "stale_after_seconds": b.config.StaleAfter.Seconds()},
		"sample_kind": kind, "sample_bucket_at": bucket, "retention_days": b.config.RetentionDays, "book_features": features,
		"unavailable_sources": map[string]any{"frr": "not_collected", "public_trades": "not_joined", "statistics_15m": "not_joined", "volatility": "not_computed"},
	}}
	if b.connectionID != nil {
		v := *b.connectionID
		result.ConnectionID = &v
	}
	if b.lastSequence != nil {
		v := *b.lastSequence
		result.LastSequence = &v
	}
	return result, nil
}
