package config

import (
	"strings"
	"testing"
	"time"
)

func TestDefaultConfigMatchesArchitecture(t *testing.T) {
	cfg := Default()

	if cfg.UnixSocketPath != "/var/run/kafka-bus/kafka-bus.sock" {
		t.Fatalf("UnixSocketPath = %q", cfg.UnixSocketPath)
	}
	if cfg.WALPath != "/var/lib/kafka-bus/wal" {
		t.Fatalf("WALPath = %q", cfg.WALPath)
	}
	if cfg.ProducerCount != 1 {
		t.Fatalf("ProducerCount = %d", cfg.ProducerCount)
	}
	if cfg.MaxRecordsPerBatch != 1000 {
		t.Fatalf("MaxRecordsPerBatch = %d", cfg.MaxRecordsPerBatch)
	}
	if cfg.MaxBatchBytes != 4*1024*1024 {
		t.Fatalf("MaxBatchBytes = %d", cfg.MaxBatchBytes)
	}
	if cfg.MaxRecordBytes != 1*1024*1024 {
		t.Fatalf("MaxRecordBytes = %d", cfg.MaxRecordBytes)
	}
	if cfg.MemoryQueueSoftLimitBytes >= cfg.MemoryQueueHardLimitBytes {
		t.Fatalf("memory soft limit %d must be below hard limit %d", cfg.MemoryQueueSoftLimitBytes, cfg.MemoryQueueHardLimitBytes)
	}
	if cfg.WALDiskSoftPercent != 50 || cfg.WALDiskHardPercent != 80 {
		t.Fatalf("WAL disk thresholds = %d/%d", cfg.WALDiskSoftPercent, cfg.WALDiskHardPercent)
	}
	if cfg.AckTimeout != 30*time.Second {
		t.Fatalf("AckTimeout = %s", cfg.AckTimeout)
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should validate: %v", err)
	}
}

func TestConfigValidationRejectsUnsafeSettings(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Config)
		message string
	}{
		{
			name: "empty WAL path",
			mutate: func(c *Config) {
				c.WALPath = ""
			},
			message: "wal path",
		},
		{
			name: "no producers",
			mutate: func(c *Config) {
				c.ProducerCount = 0
			},
			message: "producer count",
		},
		{
			name: "record limit above batch limit",
			mutate: func(c *Config) {
				c.MaxRecordBytes = c.MaxBatchBytes + 1
			},
			message: "record bytes",
		},
		{
			name: "memory hard below soft",
			mutate: func(c *Config) {
				c.MemoryQueueHardLimitBytes = c.MemoryQueueSoftLimitBytes - 1
			},
			message: "memory queue",
		},
		{
			name: "disk hard below soft",
			mutate: func(c *Config) {
				c.WALDiskHardPercent = c.WALDiskSoftPercent
			},
			message: "wal disk",
		},
		{
			name: "disk hard leaves no safety margin",
			mutate: func(c *Config) {
				c.WALDiskHardPercent = 99
			},
			message: "wal disk",
		},
		{
			name: "non-positive ack timeout",
			mutate: func(c *Config) {
				c.AckTimeout = 0
			},
			message: "ack timeout",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Default()
			tt.mutate(&cfg)

			err := cfg.Validate()
			if err == nil {
				t.Fatal("Validate() succeeded, want error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), tt.message) {
				t.Fatalf("Validate() error = %q, want to contain %q", err.Error(), tt.message)
			}
		})
	}
}
