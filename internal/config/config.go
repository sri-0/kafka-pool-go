package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type Config struct {
	UnixSocketPath            string
	TCPAddress                string
	MetricsAddress            string
	WALPath                   string
	ProducerCount             int
	MaxBatchBytes             int64
	MaxRecordBytes            int64
	MaxRecordsPerBatch        int
	PerClientInFlightBytes    int64
	MemoryQueueSoftLimitBytes int64
	MemoryQueueHardLimitBytes int64
	MaxWALBytes               int64
	WALDiskSoftPercent        int
	WALDiskHardPercent        int
	AckTimeout                time.Duration
	WALFsyncLinger            time.Duration
}

func Default() Config {
	const mib = int64(1024 * 1024)
	const gib = int64(1024 * 1024 * 1024)

	return Config{
		UnixSocketPath:            "/var/run/kafka-bus/kafka-bus.sock",
		TCPAddress:                "127.0.0.1:0",
		MetricsAddress:            "127.0.0.1:9090",
		WALPath:                   "/var/lib/kafka-bus/wal",
		ProducerCount:             1,
		MaxBatchBytes:             4 * mib,
		MaxRecordBytes:            1 * mib,
		MaxRecordsPerBatch:        1000,
		PerClientInFlightBytes:    16 * mib,
		MemoryQueueSoftLimitBytes: 512 * mib,
		MemoryQueueHardLimitBytes: 768 * mib,
		MaxWALBytes:               100 * gib,
		WALDiskSoftPercent:        50,
		WALDiskHardPercent:        80,
		AckTimeout:                30 * time.Second,
		WALFsyncLinger:            5 * time.Millisecond,
	}
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.UnixSocketPath) == "" {
		return errors.New("unix socket path is required")
	}
	if strings.TrimSpace(c.WALPath) == "" {
		return errors.New("wal path is required")
	}
	if c.ProducerCount < 1 {
		return fmt.Errorf("producer count must be at least 1, got %d", c.ProducerCount)
	}
	if c.MaxRecordsPerBatch < 1 {
		return fmt.Errorf("max records per batch must be at least 1, got %d", c.MaxRecordsPerBatch)
	}
	if c.MaxBatchBytes <= 0 {
		return fmt.Errorf("max batch bytes must be positive, got %d", c.MaxBatchBytes)
	}
	if c.MaxRecordBytes <= 0 || c.MaxRecordBytes > c.MaxBatchBytes {
		return fmt.Errorf("record bytes limit must be positive and not exceed max batch bytes: record bytes=%d batch bytes=%d", c.MaxRecordBytes, c.MaxBatchBytes)
	}
	if c.PerClientInFlightBytes <= 0 {
		return fmt.Errorf("per-client in-flight bytes must be positive, got %d", c.PerClientInFlightBytes)
	}
	if c.MemoryQueueSoftLimitBytes <= 0 || c.MemoryQueueHardLimitBytes <= c.MemoryQueueSoftLimitBytes {
		return fmt.Errorf("memory queue hard limit must be greater than soft limit: soft=%d hard=%d", c.MemoryQueueSoftLimitBytes, c.MemoryQueueHardLimitBytes)
	}
	if c.MaxWALBytes <= 0 {
		return fmt.Errorf("max WAL bytes must be positive, got %d", c.MaxWALBytes)
	}
	if c.WALDiskSoftPercent <= 0 || c.WALDiskHardPercent <= c.WALDiskSoftPercent || c.WALDiskHardPercent > 95 {
		return fmt.Errorf("wal disk thresholds must satisfy 0 < soft < hard <= 95: soft=%d hard=%d", c.WALDiskSoftPercent, c.WALDiskHardPercent)
	}
	if c.AckTimeout <= 0 {
		return fmt.Errorf("ack timeout must be positive, got %s", c.AckTimeout)
	}
	if c.WALFsyncLinger < 0 {
		return fmt.Errorf("wal fsync linger cannot be negative, got %s", c.WALFsyncLinger)
	}

	return nil
}
