package storage

import "time"

type FsyncPolicy int

const (
	FsyncNever FsyncPolicy = iota
	FsyncAlways
	FsyncInterval
)

type Config struct {
	DataDir string

	MaxSegmentBytes int64
	MaxSegmentAge   time.Duration

	IndexIntervalMessages uint64
	IndexIntervalBytes    int64

	RetentionMaxAge   time.Duration
	RetentionMaxBytes int64

	FsyncPolicy   FsyncPolicy
	FsyncInterval time.Duration

	EnableRecordChecksums bool
}

func (c Config) withDefaults() Config {
	if c.MaxSegmentBytes == 0 {
		c.MaxSegmentBytes = 128 * 1024 * 1024
	}
	if c.IndexIntervalMessages == 0 {
		c.IndexIntervalMessages = 1000
	}
	if c.IndexIntervalBytes == 0 {
		c.IndexIntervalBytes = 1024 * 1024
	}
	if c.FsyncPolicy == FsyncInterval && c.FsyncInterval == 0 {
		c.FsyncInterval = 200 * time.Millisecond
	}
	return c
}
