package fundingbook

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// fixturePassword is a made-up value used only to check that configuration
// errors never echo the password part of a DSN.
const fixturePassword = "fixture-not-a-password"

func TestMySQLSinkConfigurationIsFiniteIsolatedAndLazy(t *testing.T) {
	const dsn = "user:" + fixturePassword + "@tcp(127.0.0.1:1)/market?timeout=0s&readTimeout=0s&writeTimeout=0s&parseTime=false&loc=Local&multiStatements=true&interpolateParams=true&autocommit=0"
	timeout := 7 * time.Second
	config, err := snapshotMySQLConfig(dsn, timeout)
	if err != nil {
		t.Fatal(err)
	}
	if config.Timeout != timeout || config.ReadTimeout != timeout || config.WriteTimeout != timeout ||
		!config.ParseTime || config.Loc != time.UTC || config.MultiStatements || config.InterpolateParams || config.Params["autocommit"] != "1" {
		t.Fatal("sink must override unsafe inherited connection settings")
	}
	sink, err := NewMySQLSink(dsn, timeout)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	stats := sink.db.Stats()
	if stats.MaxOpenConnections != 1 || stats.OpenConnections != 0 || sink.timeout != timeout {
		t.Fatalf("expected a lazy, isolated one-connection pool: %+v", stats)
	}
	for _, invalid := range []time.Duration{-1, 0, time.Minute + 1} {
		if _, err := NewMySQLSink(dsn, invalid); err == nil {
			t.Fatalf("accepted invalid timeout %v", invalid)
		}
	}
	for _, invalid := range []string{"user:" + fixturePassword + "@tcp(bad)/market?timeout=bad", "user:" + fixturePassword + "@tcp(localhost)/"} {
		if _, err := NewMySQLSink(invalid, timeout); err == nil || strings.Contains(err.Error(), fixturePassword) {
			t.Fatal("configuration failures must be rejected without exposing credentials")
		}
	}
}

func TestMySQLSinkWriteUsesAllBoundParametersAndUTC(t *testing.T) {
	snapshot := sqlSnapshotFixture()
	script := &snapshotSQLScript{t: t, steps: []snapshotSQLStep{{query: insertSnapshotSQL, affected: 1,
		check: func(ctx context.Context, args []driver.NamedValue) {
			assertSnapshotDeadline(t, ctx, time.Second)
			if len(args) != 11 {
				t.Fatalf("insert arguments = %d, want 11", len(args))
			}
			if args[0].Value != snapshot.SnapshotID || args[1].Value != "fUSD" ||
				args[4].Value != *snapshot.ConnectionID || args[5].Value != *snapshot.LastSequence ||
				args[6].Value != "healthy" || args[7].Value != int64(1) || args[9].Value != int64(3) {
				t.Fatalf("unexpected immutable arguments: %#v", args)
			}
			for _, index := range []int{2, 3, 10} {
				value, ok := args[index].Value.(time.Time)
				if !ok || value.Location() != time.UTC || value.Nanosecond()%1000 != 0 {
					t.Fatalf("argument %d not DATETIME(6) UTC: %v", index, args[index].Value)
				}
			}
			if !args[2].Value.(time.Time).Equal(snapshot.CapturedAt.Truncate(time.Microsecond)) {
				t.Fatal("timestamp instant changed during normalization")
			}
			expected, _ := json.Marshal(snapshot.Features)
			if !reflect.DeepEqual(args[8].Value, expected) {
				t.Fatal("features not serialized as their detached JSON value")
			}
		}}}}
	sink := newScriptedSnapshotSink(t, script)
	if err := sink.Write(context.Background(), snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.CapturedAt.Location() == time.UTC || snapshot.CapturedAt.Nanosecond()%1000 == 0 {
		t.Fatal("Write unexpectedly changed the caller's snapshot")
	}
}

func TestMySQLSinkExactDuplicateAcceptsCanonicalJSON(t *testing.T) {
	snapshot := sqlSnapshotFixture()
	row := sqlSnapshotValues(t, snapshot)
	row[8] = []byte(` {"nested":{"values":[null,true,"1"],"label":"0.001","value":1e0},"count":9007199254740993.0} `)
	var insertDeadline time.Time
	script := &snapshotSQLScript{t: t, steps: []snapshotSQLStep{
		{query: insertSnapshotSQL, err: duplicateSnapshotError(), check: func(ctx context.Context, _ []driver.NamedValue) {
			insertDeadline, _ = ctx.Deadline()
		}},
		{query: selectSnapshotSQL, rows: [][]driver.Value{row}, check: func(ctx context.Context, args []driver.NamedValue) {
			deadline, _ := ctx.Deadline()
			if deadline != insertDeadline || len(args) != 1 || args[0].Value != snapshot.SnapshotID {
				t.Fatal("duplicate verification must use the exact UUID and original total deadline")
			}
		}},
	}}
	sink := newScriptedSnapshotSink(t, script)
	if err := sink.Write(context.Background(), snapshot); err != nil {
		t.Fatalf("identical immutable retry failed: %v", err)
	}
}

func TestMySQLSinkDuplicateChecksEveryImmutableColumn(t *testing.T) {
	snapshot := sqlSnapshotFixture()
	cases := []struct {
		name  string
		index int
		value driver.Value
	}{
		{"snapshot_id", 0, "different-uuid"},
		{"symbol", 1, "fUST"},
		{"captured_at", 2, snapshotDBTime(snapshot.CapturedAt).Add(time.Microsecond)},
		{"observed_at", 3, snapshotDBTime(*snapshot.ObservedAt).Add(time.Microsecond)},
		{"observed_at_null", 3, nil},
		{"connection_id", 4, "different-connection"},
		{"connection_id_null", 4, nil},
		{"last_sequence", 5, int64(1001)},
		{"last_sequence_null", 5, nil},
		{"status", 6, "stale"},
		{"schema_version", 7, int64(2)},
		{"features", 8, []byte(`{"count":9007199254740992,"nested":{"value":1,"label":"0.001","values":[null,true,"1"]}}`)},
		{"dropped_count", 9, int64(4)},
		{"expires_at", 10, snapshotDBTime(snapshot.ExpiresAt).Add(time.Microsecond)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := sqlSnapshotValues(t, snapshot)
			row[tc.index] = tc.value
			script := &snapshotSQLScript{t: t, steps: []snapshotSQLStep{
				{query: insertSnapshotSQL, err: duplicateSnapshotError()},
				{query: selectSnapshotSQL, rows: [][]driver.Value{row}},
			}}
			sink := newScriptedSnapshotSink(t, script)
			if err := sink.Write(context.Background(), snapshot); !errors.Is(err, ErrSnapshotIdentityConflict) {
				t.Fatalf("changed %s should conflict, got %v", tc.name, err)
			}
		})
	}
}

func TestMySQLSinkDuplicateNullableFields(t *testing.T) {
	snapshot := sqlSnapshotFixture()
	snapshot.ObservedAt, snapshot.ConnectionID, snapshot.LastSequence = nil, nil, nil
	script := &snapshotSQLScript{t: t, steps: []snapshotSQLStep{
		{query: insertSnapshotSQL, err: duplicateSnapshotError(), check: func(_ context.Context, args []driver.NamedValue) {
			for _, index := range []int{3, 4, 5} {
				if args[index].Value != nil {
					t.Fatalf("nullable argument %d = %v", index, args[index].Value)
				}
			}
		}},
		{query: selectSnapshotSQL, rows: [][]driver.Value{sqlSnapshotValues(t, snapshot)}},
	}}
	if err := newScriptedSnapshotSink(t, script).Write(context.Background(), snapshot); err != nil {
		t.Fatal(err)
	}
}

func TestMySQLSinkDoesNotHideOtherIntegrityOrVerificationErrors(t *testing.T) {
	other := &mysql.MySQLError{Number: 1406, Message: "data too long"}
	selectFailure := errors.New("read failure")
	for _, tc := range []struct {
		name  string
		steps []snapshotSQLStep
		want  error
	}{
		{"nonduplicate", []snapshotSQLStep{{query: insertSnapshotSQL, err: other}}, other},
		{"duplicate_without_row", []snapshotSQLStep{{query: insertSnapshotSQL, err: duplicateSnapshotError()}, {query: selectSnapshotSQL}}, nil},
		{"verification_failure", []snapshotSQLStep{{query: insertSnapshotSQL, err: duplicateSnapshotError()}, {query: selectSnapshotSQL, err: selectFailure}}, selectFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &snapshotSQLScript{t: t, steps: tc.steps}
			err := newScriptedSnapshotSink(t, script).Write(context.Background(), sqlSnapshotFixture())
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if tc.want == nil {
				var duplicate *mysql.MySQLError
				if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
					t.Fatalf("unrelated duplicate must retain its error, got %v", err)
				}
			}
		})
	}
}

func TestMySQLSinkWriteAndPurgeRespectDeadlines(t *testing.T) {
	for _, purge := range []bool{false, true} {
		query := insertSnapshotSQL
		if purge {
			query = purgeSnapshotsSQL
		}
		script := &snapshotSQLScript{t: t, steps: []snapshotSQLStep{{query: query, waitForDeadline: true}}}
		sink := newScriptedSnapshotSink(t, script)
		sink.timeout = 15 * time.Millisecond
		started := time.Now()
		var err error
		if purge {
			_, err = sink.PurgeExpired(context.Background(), sqlSnapshotFixture().CapturedAt, 5)
		} else {
			err = sink.Write(context.Background(), sqlSnapshotFixture())
		}
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > time.Second {
			t.Fatalf("operation not bounded by query deadline: %v", err)
		}
	}
}

func TestMySQLSinkPurgeIsBoundedExplicitAndOnlyTargetsSnapshots(t *testing.T) {
	cutoff := sqlSnapshotFixture().CapturedAt
	script := &snapshotSQLScript{t: t, steps: []snapshotSQLStep{{query: purgeSnapshotsSQL, affected: 7,
		check: func(ctx context.Context, args []driver.NamedValue) {
			assertSnapshotDeadline(t, ctx, time.Second)
			if len(args) != 2 || args[0].Value != snapshotDBTime(cutoff) || args[1].Value != int64(42) {
				t.Fatalf("unexpected bounded delete arguments: %#v", args)
			}
		}}}}
	sink := newScriptedSnapshotSink(t, script)
	for _, limit := range []int{-1, 0, 10001} {
		if _, err := sink.PurgeExpired(context.Background(), cutoff, limit); err == nil {
			t.Fatalf("accepted invalid retention limit %d", limit)
		}
	}
	if _, err := sink.PurgeExpired(context.Background(), time.Time{}, 1); err == nil {
		t.Fatal("accepted invalid cutoff")
	}
	count, err := sink.PurgeExpired(context.Background(), cutoff, 42)
	if err != nil || count != 7 {
		t.Fatalf("purged %d rows, error %v", count, err)
	}
}

func TestMySQLSinkRejectsUnrepresentableValuesBeforeDatabaseUse(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Snapshot)
	}{
		{"missing_id", func(s *Snapshot) { s.SnapshotID = "" }},
		{"long_symbol", func(s *Snapshot) { s.Symbol = strings.Repeat("X", 11) }},
		{"long_status", func(s *Snapshot) { s.Status = strings.Repeat("X", 17) }},
		{"long_connection", func(s *Snapshot) { v := strings.Repeat("X", 37); s.ConnectionID = &v }},
		{"version_overflow", func(s *Snapshot) { s.SchemaVersion = math.MaxInt16 + 1 }},
		{"count_overflow", func(s *Snapshot) { s.DroppedCount = math.MaxInt64 + 1 }},
		{"zero_capture", func(s *Snapshot) { s.CapturedAt = time.Time{} }},
		{"zero_observed", func(s *Snapshot) { v := time.Time{}; s.ObservedAt = &v }},
		{"nil_features", func(s *Snapshot) { s.Features = nil }},
		{"nonfinite_features", func(s *Snapshot) { s.Features = map[string]any{"value": math.NaN()} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := sqlSnapshotFixture()
			tc.mutate(&snapshot)
			script := &snapshotSQLScript{t: t}
			if err := newScriptedSnapshotSink(t, script).Write(context.Background(), snapshot); err == nil {
				t.Fatal("invalid snapshot reached the database")
			}
		})
	}
}

func TestCanonicalSnapshotJSONPreservesExactValues(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		equal       bool
	}{
		{`{"a":1.00,"b":[-0,2e-2]}`, `{"b":[0.0,0.02000],"a":1e0}`, true},
		{`{"n":9007199254740992}`, `{"n":9007199254740993}`, false},
		{`{"n":1}`, `{"n":"1"}`, false},
		{`[1,2]`, `[2,1]`, false},
		{`{"n":null}`, `{}`, false},
		{`{"n":1e10000000000}`, `{"n":10e9999999999}`, true},
		{`{"n":-12.50e-10}`, `{"n":-125e-11}`, true},
	} {
		left, err := canonicalSnapshotJSON([]byte(tc.left))
		if err != nil {
			t.Fatal(err)
		}
		right, err := canonicalSnapshotJSON([]byte(tc.right))
		if err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(left, right) != tc.equal {
			t.Fatalf("JSON comparison %s and %s, want equal=%v", tc.left, tc.right, tc.equal)
		}
	}
	for _, invalid := range []string{``, `{"bad":NaN}`, `{} {}`, `{"unclosed":`} {
		if _, err := canonicalSnapshotJSON([]byte(invalid)); err == nil {
			t.Fatalf("accepted invalid JSON %q", invalid)
		}
	}
}

func sqlSnapshotFixture() Snapshot {
	captured := time.Date(2026, 10, 5, 12, 34, 56, 123456789, time.FixedZone("UTC+8", 8*60*60))
	observed := captured.Add(-time.Second)
	connection := "9d2f35bb-bd8e-47c4-b7f4-7a5780df7a83"
	sequence := int64(1000)
	return Snapshot{
		SnapshotID: "64299e2a-897e-4d73-bc29-116cac842c4e", Symbol: "fUSD",
		CapturedAt: captured, ObservedAt: &observed, ConnectionID: &connection, LastSequence: &sequence,
		Status: "healthy", SchemaVersion: 1, DroppedCount: 3, ExpiresAt: captured.Add(90 * 24 * time.Hour),
		Features: map[string]any{"count": json.Number("9007199254740993"),
			"nested": map[string]any{"value": 1.0, "label": "0.001", "values": []any{nil, true, "1"}}},
	}
}

func sqlSnapshotValues(t *testing.T, snapshot Snapshot) []driver.Value {
	t.Helper()
	row, err := snapshotDBRecord(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	observed, _ := row.observed.Value()
	connection, _ := row.connection.Value()
	sequence, _ := row.sequence.Value()
	return []driver.Value{row.id, row.symbol, row.captured, observed, connection,
		sequence, row.status, row.version, row.features, row.dropped, row.expires}
}

func duplicateSnapshotError() error {
	return &mysql.MySQLError{Number: 1062, Message: "duplicate key"}
}

func assertSnapshotDeadline(t *testing.T, ctx context.Context, timeout time.Duration) {
	t.Helper()
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > timeout {
		t.Fatal("query has no finite bounded deadline")
	}
}

type snapshotSQLStep struct {
	query           string
	err             error
	rows            [][]driver.Value
	affected        int64
	waitForDeadline bool
	check           func(context.Context, []driver.NamedValue)
}

type snapshotSQLScript struct {
	t     *testing.T
	steps []snapshotSQLStep
	index int
}

func newScriptedSnapshotSink(t *testing.T, script *snapshotSQLScript) *MySQLSink {
	t.Helper()
	db := sql.OpenDB(snapshotSQLConnector{script: script})
	db.SetMaxOpenConns(1)
	sink := &MySQLSink{db: db, timeout: time.Second}
	t.Cleanup(func() {
		if err := sink.Close(); err != nil {
			t.Error(err)
		}
		if script.index != len(script.steps) {
			t.Errorf("SQL calls = %d, want %d", script.index, len(script.steps))
		}
	})
	return sink
}

func (s *snapshotSQLScript) next(ctx context.Context, query string, args []driver.NamedValue) snapshotSQLStep {
	s.t.Helper()
	if s.index >= len(s.steps) {
		s.t.Fatalf("unexpected SQL: %s", query)
	}
	step := s.steps[s.index]
	s.index++
	if query != step.query {
		s.t.Fatalf("SQL = %q, want %q", query, step.query)
	}
	if step.check != nil {
		step.check(ctx, args)
	}
	if step.waitForDeadline {
		<-ctx.Done()
		step.err = ctx.Err()
	}
	return step
}

type snapshotSQLConnector struct{ script *snapshotSQLScript }

func (c snapshotSQLConnector) Connect(context.Context) (driver.Conn, error) {
	return &snapshotSQLConn{script: c.script}, nil
}
func (c snapshotSQLConnector) Driver() driver.Driver { return snapshotSQLDriver{} }

type snapshotSQLDriver struct{}

func (snapshotSQLDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("test driver must use connector")
}

type snapshotSQLConn struct{ script *snapshotSQLScript }

func (*snapshotSQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (*snapshotSQLConn) Close() error              { return nil }
func (*snapshotSQLConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected transaction") }
func (c *snapshotSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	step := c.script.next(ctx, query, args)
	if step.err != nil {
		return nil, step.err
	}
	return driver.RowsAffected(step.affected), nil
}
func (c *snapshotSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	step := c.script.next(ctx, query, args)
	if step.err != nil {
		return nil, step.err
	}
	return &snapshotSQLRows{rows: step.rows}, nil
}

type snapshotSQLRows struct {
	rows  [][]driver.Value
	index int
}

func (*snapshotSQLRows) Columns() []string {
	return []string{"snapshot_id", "symbol", "captured_at", "observed_at", "connection_id",
		"last_sequence", "status", "schema_version", "features", "dropped_count", "expires_at"}
}
func (*snapshotSQLRows) Close() error { return nil }
func (r *snapshotSQLRows) Next(dest []driver.Value) error {
	if r.index >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.index])
	r.index++
	return nil
}
