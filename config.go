// Package fundingbook records bounded, public-only aggregate funding depth.
// It has independent transport and persistence, but shares process failure and
// memory limits with whatever program embeds it. Do not use it to gate order
// execution: a missing or stale snapshot is reported, never papered over.
package fundingbook

import (
	"errors"
	"regexp"
	"time"
)

const SequenceFlag = 65536
const PublicURL = "wss://api-pub.bitfinex.com/ws/2"
const SchemaVersion = 1

// Config bounds both memory and retry work. Use DefaultConfig before overrides.
type Config struct {
	Symbol                 string
	Depth                  int
	MaxLevels              int
	MaxFrameBytes          int64
	StaleAfter             time.Duration
	RetentionDays          int
	DailyBPSBuckets        []string
	InitialSnapshotTimeout time.Duration
	ReconnectBase          time.Duration
	ReconnectMax           time.Duration
	ShutdownDrain          time.Duration
	PipelineLag            time.Duration
	WriterCapacity         int
	WriteAttempts          int
	RetryDelay             time.Duration
	WriteTimeout           time.Duration
}

func DefaultConfig() Config {
	return Config{Symbol: "fUSD", Depth: 100, MaxLevels: 4096, MaxFrameBytes: 1048576,
		StaleAfter: 45 * time.Second, RetentionDays: 365, DailyBPSBuckets: []string{"0.1", "0.5", "1"},
		InitialSnapshotTimeout: 30 * time.Second, ReconnectBase: 30 * time.Second, ReconnectMax: 120 * time.Second,
		ShutdownDrain: 10 * time.Second, PipelineLag: 120 * time.Second, WriterCapacity: 120,
		WriteAttempts: 3, RetryDelay: time.Second, WriteTimeout: 10 * time.Second}
}

func (c Config) Validate() error {
	if !regexp.MustCompile(`^f[A-Z0-9]{2,9}$`).MatchString(c.Symbol) || (c.Depth != 1 && c.Depth != 25 && c.Depth != 100 && c.Depth != 250) {
		return errors.New("invalid funding symbol or depth")
	}
	if c.MaxLevels < 2 || c.MaxLevels > 8192 || c.MaxFrameBytes < 256 || c.MaxFrameBytes > 4194304 {
		return errors.New("invalid book memory bounds")
	}
	if c.StaleAfter < time.Second || c.StaleAfter > 300*time.Second || c.RetentionDays < 1 || c.RetentionDays > 3650 {
		return errors.New("invalid freshness or retention bounds")
	}
	if c.InitialSnapshotTimeout < time.Second || c.InitialSnapshotTimeout > 120*time.Second || c.ReconnectBase < time.Second || c.ReconnectMax < c.ReconnectBase || c.ReconnectMax > 600*time.Second {
		return errors.New("invalid connection bounds")
	}
	if c.ShutdownDrain < 0 || c.ShutdownDrain > 60*time.Second || c.PipelineLag < 60*time.Second || c.PipelineLag > 600*time.Second {
		return errors.New("invalid runtime bounds")
	}
	if c.WriterCapacity < 1 || c.WriterCapacity > 1440 || c.WriteAttempts < 1 || c.WriteAttempts > 5 || c.RetryDelay < 0 || c.RetryDelay > 60*time.Second || c.WriteTimeout < time.Second || c.WriteTimeout > 60*time.Second {
		return errors.New("invalid writer bounds")
	}
	if len(c.DailyBPSBuckets) < 1 || len(c.DailyBPSBuckets) > 20 {
		return errors.New("invalid bps buckets")
	}
	previous := zero()
	for _, s := range c.DailyBPSBuckets {
		v, err := parseDecimal(s)
		if err != nil || v.Sign() <= 0 || v.Cmp(previous) <= 0 {
			return errors.New("invalid bps buckets")
		}
		previous = v
	}
	return nil
}
