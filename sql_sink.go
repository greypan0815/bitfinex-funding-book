package fundingbook

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"reflect"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const snapshotColumns = `snapshot_id, symbol, captured_at, observed_at, connection_id,
last_sequence, status, schema_version, features, dropped_count, expires_at`

const insertSnapshotSQL = `INSERT INTO funding_book_snapshots (` + snapshotColumns + `)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

const selectSnapshotSQL = `SELECT ` + snapshotColumns + ` FROM funding_book_snapshots WHERE snapshot_id = ?`

const purgeSnapshotsSQL = `DELETE FROM funding_book_snapshots WHERE expires_at <= ?
ORDER BY expires_at, snapshot_id LIMIT ?`

// ErrSnapshotIdentityConflict means the UUID already belongs to a different
// immutable capture. Retrying that capture must never update the existing row.
var ErrSnapshotIdentityConflict = errors.New("snapshot_identity_conflict")

// MySQLSink owns an isolated, bounded pool. Construction is lazy: it neither
// connects to MySQL nor creates schema. Create the table yourself (see schema.sql).
type MySQLSink struct {
	db      *sql.DB
	timeout time.Duration
}

func NewMySQLSink(dsn string, timeout time.Duration) (*MySQLSink, error) {
	config, err := snapshotMySQLConfig(dsn, timeout)
	if err != nil {
		return nil, err
	}
	connector, err := mysql.NewConnector(config)
	if err != nil {
		// DSNs may contain credentials; configuration failures are deliberately
		// reported without driver diagnostics or the original connection string.
		return nil, errors.New("invalid snapshot MySQL configuration")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(time.Minute)
	db.SetConnMaxLifetime(5 * time.Minute)
	return &MySQLSink{db: db, timeout: timeout}, nil
}

func snapshotMySQLConfig(dsn string, timeout time.Duration) (*mysql.Config, error) {
	if timeout <= 0 || timeout > time.Minute {
		return nil, errors.New("snapshot MySQL timeout must be positive and at most one minute")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.DBName == "" {
		return nil, errors.New("invalid snapshot MySQL DSN")
	}
	// Never inherit unbounded I/O or local-time timestamp semantics from the
	// DSN, which may be shared with another consumer. The query deadline also bounds waiting for the pool.
	config.Timeout, config.ReadTimeout, config.WriteTimeout = timeout, timeout, timeout
	config.ParseTime, config.Loc = true, time.UTC
	config.MultiStatements, config.InterpolateParams = false, false
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	// Each snapshot is a standalone commit, regardless of a DSN or server
	// default intended for another consumer's explicit transactions.
	for key := range config.Params {
		if strings.EqualFold(key, "autocommit") {
			delete(config.Params, key)
		}
	}
	config.Params["autocommit"] = "1"
	return config, nil
}

func (s *MySQLSink) Close() error { return s.db.Close() }

// Write accepts only an exact retry on duplicate primary key. No INSERT IGNORE
// or upsert is used: unrelated constraint failures remain failures.
func (s *MySQLSink) Write(ctx context.Context, snapshot Snapshot) error {
	want, err := snapshotDBRecord(snapshot)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err = s.db.ExecContext(ctx, insertSnapshotSQL,
		want.id, want.symbol, want.captured, want.observed, want.connection,
		want.sequence, want.status, want.version, want.features, want.dropped, want.expires)
	if err == nil {
		return nil
	}
	var duplicate *mysql.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		return err
	}
	var existing snapshotRecord
	readErr := s.db.QueryRowContext(ctx, selectSnapshotSQL, want.id).Scan(
		&existing.id, &existing.symbol, &existing.captured, &existing.observed,
		&existing.connection, &existing.sequence, &existing.status, &existing.version,
		&existing.features, &existing.dropped, &existing.expires)
	if errors.Is(readErr, sql.ErrNoRows) {
		return err
	}
	if readErr != nil {
		return readErr
	}
	equal, compareErr := sameSnapshotRecord(want, existing)
	if compareErr != nil {
		return compareErr
	}
	if !equal {
		return ErrSnapshotIdentityConflict
	}
	return nil
}

// PurgeExpired is explicit maintenance only, never called by construction or
// Write. The indexed expiry order and hard limit bound each delete statement.
func (s *MySQLSink) PurgeExpired(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if limit < 1 || limit > 10000 || !validSnapshotTime(cutoff) {
		return 0, errors.New("invalid snapshot retention bounds")
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	result, err := s.db.ExecContext(ctx, purgeSnapshotsSQL, snapshotDBTime(cutoff), limit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

type snapshotRecord struct {
	id, symbol, status string
	captured, expires  time.Time
	observed           sql.NullTime
	connection         sql.NullString
	sequence           sql.NullInt64
	version            int64
	features           []byte
	dropped            int64
}

func snapshotDBTime(value time.Time) time.Time { return value.UTC().Truncate(time.Microsecond) }

func validSnapshotTime(value time.Time) bool {
	year := value.UTC().Year()
	return year >= 1000 && year <= 9999
}

func snapshotDBRecord(snapshot Snapshot) (snapshotRecord, error) {
	// Bound every variable-width/signed column before insert so permissive DB
	// SQL modes cannot silently truncate the immutable capture being retried.
	if snapshot.SnapshotID == "" || len(snapshot.SnapshotID) > 36 ||
		snapshot.Symbol == "" || len(snapshot.Symbol) > 10 ||
		snapshot.Status == "" || len(snapshot.Status) > 16 ||
		snapshot.SchemaVersion < 1 || snapshot.SchemaVersion > math.MaxInt16 ||
		snapshot.DroppedCount > math.MaxInt64 || snapshot.Features == nil ||
		!validSnapshotTime(snapshot.CapturedAt) || !validSnapshotTime(snapshot.ExpiresAt) {
		return snapshotRecord{}, errors.New("invalid snapshot database values")
	}
	row := snapshotRecord{
		id: snapshot.SnapshotID, symbol: snapshot.Symbol, status: snapshot.Status,
		captured: snapshotDBTime(snapshot.CapturedAt), expires: snapshotDBTime(snapshot.ExpiresAt),
		version: int64(snapshot.SchemaVersion), dropped: int64(snapshot.DroppedCount),
	}
	if snapshot.ObservedAt != nil {
		if !validSnapshotTime(*snapshot.ObservedAt) {
			return snapshotRecord{}, errors.New("invalid snapshot observed time")
		}
		row.observed = sql.NullTime{Time: snapshotDBTime(*snapshot.ObservedAt), Valid: true}
	}
	if snapshot.ConnectionID != nil {
		if len(*snapshot.ConnectionID) > 36 {
			return snapshotRecord{}, errors.New("invalid snapshot connection identifier")
		}
		row.connection = sql.NullString{String: *snapshot.ConnectionID, Valid: true}
	}
	if snapshot.LastSequence != nil {
		row.sequence = sql.NullInt64{Int64: *snapshot.LastSequence, Valid: true}
	}
	features, err := json.Marshal(snapshot.Features)
	if err != nil {
		return snapshotRecord{}, errors.New("invalid snapshot features JSON")
	}
	row.features = features
	return row, nil
}

func sameSnapshotRecord(a, b snapshotRecord) (bool, error) {
	if a.id != b.id || a.symbol != b.symbol || a.status != b.status ||
		a.version != b.version || a.dropped != b.dropped ||
		a.connection != b.connection || a.sequence != b.sequence ||
		!a.captured.Equal(b.captured) || !a.expires.Equal(b.expires) ||
		a.observed.Valid != b.observed.Valid ||
		(a.observed.Valid && !a.observed.Time.Equal(b.observed.Time)) {
		return false, nil
	}
	left, err := canonicalSnapshotJSON(a.features)
	if err != nil {
		return false, err
	}
	right, err := canonicalSnapshotJSON(b.features)
	if err != nil {
		return false, err
	}
	return reflect.DeepEqual(left, right), nil
}

func canonicalSnapshotJSON(raw []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	// Preserve integers above 2^53. Decoding through float64 could incorrectly
	// accept a different stored payload as an idempotent retry.
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, errors.New("invalid persisted snapshot features JSON")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, errors.New("invalid persisted snapshot features JSON")
	}
	return normalizeSnapshotJSON(value), nil
}

type snapshotJSONNumber string

func normalizeSnapshotJSON(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, item := range v {
			v[key] = normalizeSnapshotJSON(item)
		}
	case []any:
		for index, item := range v {
			v[index] = normalizeSnapshotJSON(item)
		}
	case json.Number:
		// Canonical significant digits/exponent avoids both float rounding and
		// allocating enormous powers for adversarial but syntactically valid JSON.
		text := string(v)
		negative := strings.HasPrefix(text, "-")
		text = strings.TrimPrefix(text, "-")
		exponent := new(big.Int)
		if index := strings.IndexAny(text, "eE"); index >= 0 {
			exponent.SetString(text[index+1:], 10)
			text = text[:index]
		}
		if index := strings.IndexByte(text, '.'); index >= 0 {
			exponent.Sub(exponent, big.NewInt(int64(len(text)-index-1)))
			text = text[:index] + text[index+1:]
		}
		text = strings.TrimLeft(text, "0")
		if text == "" {
			return snapshotJSONNumber("0")
		}
		digits := strings.TrimRight(text, "0")
		exponent.Add(exponent, big.NewInt(int64(len(text)-len(digits))))
		if negative {
			digits = "-" + digits
		}
		return snapshotJSONNumber(fmt.Sprintf("%se%s", digits, exponent.String()))
	}
	return value
}

// StorageUsage reads only this sink's snapshot table using its same one-slot pool.
// Standalone capture checks it before admission; no schema creation is performed.
func (s *MySQLSink) StorageUsage(ctx context.Context) (rows, bytes int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err = s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM funding_book_snapshots").Scan(&rows); err != nil {
		return
	}
	err = s.db.QueryRowContext(ctx, "SELECT DATA_LENGTH+INDEX_LENGTH FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='funding_book_snapshots'").Scan(&bytes)
	return
}
