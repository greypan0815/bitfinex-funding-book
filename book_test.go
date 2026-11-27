package fundingbook

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"
)

var testNow = time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)

func feed(t *testing.T, b *Book, raw string, seconds int) {
	t.Helper()
	if _, err := b.Feed([]byte(raw), testNow.Add(time.Duration(seconds)*time.Second)); err != nil {
		t.Fatal(err)
	}
}
func subscribed(t *testing.T, c Config) *Book {
	t.Helper()
	b, err := NewBook(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.Connect(); err != nil {
		t.Fatal(err)
	}
	feed(t, b, `{"event":"info","version":2,"platform":{"status":1}}`, 0)
	action, err := b.Feed([]byte(`{"event":"conf","flags":65536,"status":"OK"}`), testNow)
	if err != nil || action != "subscribe" {
		t.Fatal(action, err)
	}
	feed(t, b, fmt.Sprintf(`{"event":"subscribed","channel":"book","symbol":%q,"prec":"P0","freq":"F0","len":%q,"chanId":42}`, c.Symbol, fmt.Sprint(c.Depth)), 0)
	return b
}
func ready(t *testing.T) *Book {
	t.Helper()
	b := subscribed(t, DefaultConfig())
	feed(t, b, `[42,[[0.0002,2,2,100],[0.0003,7,1,300],[0.0001,2,1,-50],[0.0002,30,1,200]],1]`, 0)
	return b
}
func snapshot(t *testing.T, b *Book, seconds int) Snapshot {
	t.Helper()
	s, err := b.Snapshot(testNow.Add(time.Duration(seconds)*time.Second), false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func features(t *testing.T, b *Book) map[string]any {
	t.Helper()
	return snapshot(t, b, 0).Features["book_features"].(map[string]any)
}
func side(t *testing.T, b *Book, name string) map[string]any {
	t.Helper()
	return features(t, b)[name].(map[string]any)
}
func equal(t *testing.T, got, want any) {
	t.Helper()
	a, _ := json.Marshal(got)
	b, _ := json.Marshal(want)
	if string(a) != string(b) {
		t.Fatalf("got %s want %s", a, b)
	}
}
func invalid(t *testing.T, b *Book, raw string) {
	t.Helper()
	if _, err := b.Feed([]byte(raw), testNow); err == nil {
		t.Fatalf("accepted %s", raw)
	}
	s := snapshot(t, b, 0)
	equal(t, s.Status, "gap")
	equal(t, s.Features["book_features"], nil)
}
func TestSnapshotFeatures(t *testing.T) {
	b := ready(t)
	offer := side(t, b, "offer")
	bid := side(t, b, "bid")
	equal(t, offer["total_amount"], "600")
	equal(t, bid["total_amount"], "50")
	equal(t, offer["best_rate"], "0.0002")
	equal(t, offer["best_period"], 2)
	equal(t, bid["best_rate"], "0.0001")
	equal(t, offer["amount_weighted_rate_quantiles"], map[string]any{"0.25": "0.0002", "0.5": "0.0002", "0.75": "0.0003"})
	depths := offer["depth_within_best_daily_bps"].(map[string]any)
	equal(t, depths["0.1"], "300")
	equal(t, depths["1"], "600")
	equal(t, features(t, b)["spread_daily_rate"], "0.0001")
}
func TestAbsoluteReplacementAndDeleteIdentity(t *testing.T) {
	b := ready(t)
	feed(t, b, `[42,[0.0002,2,3,120],2]`, 0)
	feed(t, b, `[42,[0.0002,2,3,120],3]`, 0)
	equal(t, side(t, b, "offer")["total_amount"], "620")
	feed(t, b, `[42,[0.0002,2,1,-70],4]`, 0)
	feed(t, b, `[42,[0.0002,2,0,1],5]`, 0)
	equal(t, side(t, b, "offer")["total_amount"], "500")
	equal(t, side(t, b, "bid")["total_amount"], "120")
	feed(t, b, `[42,[0.0002,2,0,-1],6]`, 0)
	feed(t, b, `[42,[0.0002,2,0,-1],7]`, 0)
	equal(t, side(t, b, "bid")["total_amount"], "50")
}
func TestEmptySnapshotAndSequenceSeeds(t *testing.T) {
	for _, seed := range []int{0, 1, 37} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			b := subscribed(t, DefaultConfig())
			equal(t, snapshot(t, b, 0).Features["book_features"], nil)
			feed(t, b, fmt.Sprintf(`[42,[],%d]`, seed), 0)
			equal(t, snapshot(t, b, 0).Status, "healthy")
			equal(t, side(t, b, "offer")["total_amount"], "0")
			equal(t, side(t, b, "offer")["best_rate"], nil)
			equal(t, features(t, b)["imbalance_bid_minus_offer"], nil)
		})
	}
}
func TestHeartbeatFreshnessAndReplay(t *testing.T) {
	b := ready(t)
	feed(t, b, `[42,"hb",2]`, 10)
	feed(t, b, `[42,"hb",2]`, 40)
	s := snapshot(t, b, 56)
	equal(t, s.Status, "stale")
	equal(t, s.Features["book_features"], nil)
	equal(t, b.duplicates, 1)
	equal(t, b.observedAt, testNow.Add(10*time.Second))
	b = ready(t)
	feed(t, b, `[42,"hb",2]`, 40)
	s = snapshot(t, b, 70)
	equal(t, s.Status, "healthy")
	q := s.Features["quality"].(map[string]any)
	equal(t, q["age_seconds"], 30)
	equal(t, q["last_book_update_at"], "2026-10-05T12:00:00+00:00")
}
func TestGapConflictReorderAndWrongChannel(t *testing.T) {
	for _, raw := range []string{`[42,"hb",3]`, `[42,"hb",0]`, `[42,"hb",1]`, `[42,"hb"]`, `[43,"hb",2]`, `[42,"hb",true]`, `[42,"hb",-1]`, `[42,"hb",2.0]`} {
		t.Run(raw, func(t *testing.T) { invalid(t, ready(t), raw) })
	}
}
func TestReconnectRequiresSnapshot(t *testing.T) {
	b := ready(t)
	old := *b.connectionID
	b.Disconnect("connection_closed")
	equal(t, snapshot(t, b, 0).Status, "disconnected")
	if err := b.Connect(); err != nil {
		t.Fatal(err)
	}
	if *b.connectionID == old {
		t.Fatal("reused connection identity")
	}
	equal(t, snapshot(t, b, 0).Features["book_features"], nil)
	invalid(t, b, `[42,[0.0002,2,1,10],1]`)
}
func TestBadRowsAndBulkFailClosed(t *testing.T) {
	for _, row := range []string{`[0.0002,2,0,9]`, `[0.0002,2,1,0]`, `[-0.1,2,1,1]`, `[0.0002,0,1,1]`, `[0.0002,2.1,1,1]`, `[0.0002,2,-1,1]`, `[true,2,1,1]`, `["0.1",2,1,1]`, `[[0.0002,2,1,1]]`, `[0.1,366,1,1]`} {
		t.Run(row, func(t *testing.T) { invalid(t, ready(t), `[42,`+row+`,2]`) })
	}
	invalid(t, subscribed(t, DefaultConfig()), `[42,[0.1,2,1,1],1]`)
}
func TestMalformedAndOversizedFrames(t *testing.T) {
	for _, raw := range []string{`[42,[NaN,2,1,3],2]`, `{`, `[42,[1e999999999,2,1,3],2]`, `"x"`, `[42,"hb",2] true`, `[42,[1e-25,2,1,3],2]`} {
		t.Run(raw, func(t *testing.T) { invalid(t, ready(t), raw) })
	}
	invalid(t, ready(t), strings.Repeat(" ", 1048577))
}
func TestRestartAndConfigurationFailures(t *testing.T) {
	for _, raw := range []string{`{"event":"info","code":20051}`, `{"event":"info","code":20060}`, `{"event":"info","code":20061}`, `{"event":"info","version":3}`, `{"event":"info","platform":{"status":0}}`, `{"event":"error","code":10300}`, `{"event":"conf","flags":0,"status":"OK"}`, `{"event":"unsubscribed"}`, `{"event":"subscribed","channel":"trades","symbol":"fUSD","chanId":42}`} {
		t.Run(raw, func(t *testing.T) { invalid(t, ready(t), raw) })
	}
}
func TestCapacityAtomicityAndDuplicateSnapshotLevel(t *testing.T) {
	c := DefaultConfig()
	c.MaxLevels = 2
	invalid(t, subscribed(t, c), `[42,[[0.1,2,1,1],[0.2,2,1,1],[0.3,2,1,1]],1]`)
	b := subscribed(t, c)
	feed(t, b, `[42,[[0.1,2,1,1],[0.2,2,1,1]],1]`, 0)
	invalid(t, b, `[42,[0.3,2,1,1],2]`)
	invalid(t, subscribed(t, c), `[42,[[0.1,2,1,1],[0.1,2,1,2]],1]`)
}
func TestExtensionsClockAndDetachedCapture(t *testing.T) {
	b := subscribed(t, DefaultConfig())
	feed(t, b, `[42,[[0.0002,2,1,20,"extra"]],"extension",1]`, 0)
	equal(t, side(t, b, "offer")["total_amount"], "20")
	equal(t, snapshot(t, b, -1).Status, "unknown")
	if _, err := b.Feed([]byte(`[42,"hb",2]`), testNow.Add(-time.Second)); err == nil {
		t.Fatal("clock regression accepted")
	}
	b = ready(t)
	first := snapshot(t, b, 0)
	second := snapshot(t, b, 0)
	if first.SnapshotID == second.SnapshotID {
		t.Fatal("capture reused identity")
	}
	equal(t, first.ExpiresAt, testNow.AddDate(0, 0, 365))
	feed(t, b, `[42,[0.0002,2,1,500],2]`, 0)
	equal(t, first.Features["book_features"].(map[string]any)["offer"].(map[string]any)["total_amount"], "600")
}
func TestExactDecimalPrecisionAndZeroRate(t *testing.T) {
	b := subscribed(t, DefaultConfig())
	feed(t, b, `[42,[[0.000000000123456789,2,1,100.123456789],[0,7,1,1]],1]`, 0)
	curve := side(t, b, "offer")["rate_period_curve"].([]map[string]any)
	equal(t, curve[1]["daily_rate"], "0.000000000123456789")
	equal(t, curve[1]["amount"], "100.123456789")
	if _, ok := curve[0]["route"]; ok {
		t.Fatal("FRR route fabricated")
	}
	b = subscribed(t, DefaultConfig())
	feed(t, b, `[42,[[0.0002,2,1,999999999999999999.999999999999999999999999],[0.0002,7,1,0.000000000000000000000001]],1]`, 0)
	equal(t, side(t, b, "offer")["total_amount"], "1000000000000000000")
	curve = side(t, b, "offer")["rate_period_curve"].([]map[string]any)
	equal(t, curve[0]["amount"], "999999999999999999.999999999999999999999999")
}
func TestDecimalRoundingAndBoundedCountSums(t *testing.T) {
	equal(t, decimalText(big.NewRat(1, 3)), "0."+strings.Repeat("3", 96))
	equal(t, decimalText(big.NewRat(2, 3)), "0."+strings.Repeat("6", 95)+"7")
	for _, s := range []string{"0", "1", "0.000001", "-123.456", "1e-24", "1e18"} {
		v, err := parseDecimal(s)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := new(big.Rat).SetString(decimalText(v))
		if !ok || got.Cmp(v) != 0 {
			t.Fatal(s, decimalText(v))
		}
	}
	b := subscribed(t, DefaultConfig())
	invalid(t, b, `[42,[[0.1,2,9223372036854775807,1],[0.2,2,9223372036854775807,1]],1]`)
}
func TestConfigBounds(t *testing.T) {
	for _, modify := range []func(*Config){func(c *Config) { c.Symbol = "tBTCUSD" }, func(c *Config) { c.Depth = 900 }, func(c *Config) { c.RetentionDays = 0 }, func(c *Config) { c.StaleAfter = 0 }, func(c *Config) { c.DailyBPSBuckets = []string{"1", "1"} }, func(c *Config) { c.WriterCapacity = 0 }, func(c *Config) { c.WriteAttempts = 100 }, func(c *Config) { c.RetryDelay = -1 }, func(c *Config) { c.MaxLevels = 9000 }} {
		c := DefaultConfig()
		modify(&c)
		if err := c.Validate(); err == nil {
			t.Fatal("bad config accepted")
		}
	}
}

func TestCountCapacityDeltaReplacementAndDelete(t *testing.T) {
	b := subscribed(t, DefaultConfig())
	feed(t, b, `[42,[[0.1,2,9223372036854775807,1]],1]`, 0)
	invalid(t, b, `[42,[0.2,2,1,1],2]`)
	b = subscribed(t, DefaultConfig())
	feed(t, b, `[42,[[0.1,2,9223372036854775807,1]],1]`, 0)
	feed(t, b, `[42,[0.1,2,1,1],2]`, 0)
	feed(t, b, `[42,[0.2,2,9223372036854775806,1],3]`, 0)
	equal(t, b.totalCount, int64(9223372036854775807))
	feed(t, b, `[42,[0.2,2,0,1],4]`, 0)
	feed(t, b, `[42,[0.3,2,9223372036854775806,1],5]`, 0)
	equal(t, b.totalCount, int64(9223372036854775807))
}
