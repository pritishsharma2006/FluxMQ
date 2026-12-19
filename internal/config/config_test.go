package config

import (
	"flag"
	"io"
	"math"
	"strings"
	"testing"
	"time"
)

func parse(args ...string) (Config, error) {
	fs := flag.NewFlagSet("fluxmq", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfg := RegisterFlags(fs)
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	return *cfg, cfg.Validate()
}

func TestAdminListen(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:9000", "[::1]:9001"} {
		if c, err := parse("-admin-listen", addr); err != nil || c.AdminAddr != addr {
			t.Fatal(addr, err)
		}
	}
	for _, addr := range []string{"localhost:9000", "0.0.0.0:8080", "[::]:8080", "192.0.2.1:9000", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:7101", "bad"} {
		if _, err := parse("-admin-listen", addr); err == nil {
			t.Fatal("accepted", addr)
		}
	}
}

func TestDefaults(t *testing.T) {
	got, err := parse()
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		Mode: "standalone", SnapshotThreshold: 8192, TrailingLogs: 256, SnapshotInterval: 2 * time.Minute,
		BrokerID: "broker-1", ListenAddr: "127.0.0.1:7101", DataDir: "data",
		MaxRetainedBytes: 64 << 20, SegmentSize: 4194304, MaxMessageSize: 1048576, MaxKeySize: 65536,
		MaxRequestSize: 2097152, MaxResponseSize: 4194304, MaxConnections: 128,
		MaxOffsetEntries: 4096, MaxTopics: 128, MaxTotalPartitions: 256,
		FrameBudget: 64 << 20, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestCustomConfig(t *testing.T) {
	got, err := parse("-broker-id=node-2", "-listen=[::1]:7102", "-data-dir", `C:\FluxMQ Data\node-2`,
		"-max-retained-bytes=99", "-segment-size=8192", "-max-message-size=1024", "-max-key-size=128",
		"-max-request-size=2048", "-max-response-size=4096", "-max-connections=8",
		"-frame-budget=8192", "-read-timeout=2s", "-write-timeout=1s", "-max-offset-entries=7", "-max-topics=2", "-max-total-partitions=3")
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		Mode: "standalone", SnapshotThreshold: 8192, TrailingLogs: 256, SnapshotInterval: 2 * time.Minute,
		BrokerID: "node-2", ListenAddr: "[::1]:7102", DataDir: `C:\FluxMQ Data\node-2`,
		MaxRetainedBytes: 99, SegmentSize: 8192, MaxMessageSize: 1024, MaxKeySize: 128,
		MaxRequestSize: 2048, MaxResponseSize: 4096, MaxConnections: 8,
		MaxOffsetEntries: 7, MaxTopics: 2, MaxTotalPartitions: 3,
		FrameBudget: 8192, ReadTimeout: 2 * time.Second, WriteTimeout: time.Second,
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestRecordPayloadLimit(t *testing.T) {
	cfg, err := parse()
	if err != nil {
		t.Fatal(err)
	}
	// Even the largest case fits the segment and both frame limits.
	cfg.SegmentSize = math.MaxUint32 + 16
	cfg.MaxRequestSize = math.MaxUint32
	cfg.MaxResponseSize = math.MaxUint32
	cfg.MaxMessageSize = math.MaxUint32 - 30 - cfg.MaxKeySize
	if err := cfg.Validate(); err != nil {
		t.Fatalf("exact record limit rejected: %v", err)
	}
	for _, excess := range []int64{1, 12} {
		over := cfg
		over.MaxKeySize += excess
		if err := over.Validate(); err == nil || !strings.Contains(err.Error(), "max-key-size plus max-message-size") {
			t.Fatalf("excess %d: expected combined size error, got %v", excess, err)
		}
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, tt := range []struct {
		arg   string
		field string
	}{
		{"-max-retained-bytes=0", "max-retained-bytes"},
		{"-broker-id=", "broker-id"},
		{"-broker-id=node 1", "broker-id"},
		{"-data-dir=  ", "data-dir"},
		{"-data-dir=bad\x00path", "data-dir"},
		{"-data-dir", "data-dir"},
		{"-listen=", "listen"},
		{"-listen=:7101", "listen"},
		{"-listen=127.0.0.1", "listen"},
		{"-listen=999.1.1.1:7101", "listen"},
		{"-listen=::1:7101", "listen"},
		{"-listen=localhost:tcp", "listen"},
		{"-listen=localhost:0", "listen"},
		{"-listen=localhost:65536", "listen"},
		{"-max-connections=0", "max-connections"},
		{"-max-offset-entries=0", "max-offset-entries"}, {"-max-offset-entries=65536", "max-offset-entries"},
		{"-max-topics=0", "max-topics"},
		{"-max-topics=65536", "max-topics"},
		{"-max-total-partitions=0", "max-total-partitions"},
		{"-max-total-partitions=-1", "max-total-partitions"},
		{"-frame-budget=33", "frame-budget"},
		{"-read-timeout=0", "read-timeout"},
		{"-write-timeout=-1s", "write-timeout"},
		{"-max-connections=-1", "max-connections"},
		{"-max-connections=many", "max-connections"},
		{"-segment-size=0", "segment-size"},
		{"-max-message-size=-1", "max-message-size"},
		{"-max-key-size=0", "max-key-size"},
		{"-max-request-size=0", "max-request-size"},
		{"-max-response-size=-1", "max-response-size"},
		{"-max-message-size=9223372036854775807", "max-message-size"},
		{"-max-response-size=4294967296", "max-response-size"},
		// The default maximum key and value together occupy 1,114,112 bytes.
		{"-segment-size=1114112", "segment-size"},
		{"-max-request-size=1114112", "max-request-size"},
		{"-max-response-size=1114112", "max-response-size"},
	} {
		t.Run(tt.arg, func(t *testing.T) {
			_, err := parse(tt.arg)
			if err == nil || !strings.Contains(err.Error(), tt.field) {
				t.Fatalf("want error mentioning %q, got %v", tt.field, err)
			}
		})
	}
}
