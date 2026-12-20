// Package config defines the broker's command-line settings.
package config

import (
	"flag"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode"
)

type Config struct {
	Mode, RaftBind, RaftMembers     string
	Bootstrap                       bool
	SnapshotThreshold, TrailingLogs uint64
	SnapshotInterval                time.Duration
	BrokerID                        string
	ListenAddr                      string
	AdminAddr                       string
	DataDir                         string
	MaxRetainedBytes                int64
	SegmentSize                     int64
	MaxMessageSize                  int64
	MaxKeySize                      int64
	MaxRequestSize                  int64
	MaxResponseSize                 int64
	MaxConnections                  int
	MaxTopics                       int
	MaxOffsetEntries                int
	MaxTotalPartitions              int
	FrameBudget                     int64
	ReadTimeout                     time.Duration
	WriteTimeout                    time.Duration
}

// RegisterFlags binds settings to fs. Call Validate after parsing.
func RegisterFlags(fs *flag.FlagSet) *Config {
	c := new(Config)
	fs.StringVar(&c.Mode, "mode", "standalone", "standalone or experimental raft")
	fs.StringVar(&c.RaftMembers, "raft-members", "", "three comma-separated id=IP:port voters")
	fs.StringVar(&c.RaftBind, "raft-bind", "", "Raft address (defaults to local voter address)")
	fs.Uint64Var(&c.SnapshotThreshold, "snapshot-threshold", 8192, "Raft log entries between snapshot checks")
	fs.Uint64Var(&c.TrailingLogs, "trailing-logs", 256, "recent log entries retained after local snapshot")
	fs.DurationVar(&c.SnapshotInterval, "snapshot-interval", 2*time.Minute, "minimum Raft snapshot check interval")
	fs.BoolVar(&c.Bootstrap, "bootstrap", false, "initialize a fresh cluster on the lowest voter ID")
	fs.StringVar(&c.BrokerID, "broker-id", "broker-1", "unique broker identifier")
	fs.StringVar(&c.ListenAddr, "listen", "127.0.0.1:7101", "TCP address (IP or localhost and port)")
	fs.StringVar(&c.AdminAddr, "admin-listen", "", "optional HTTP health and metrics address (loopback IP:port)")
	fs.StringVar(&c.DataDir, "data-dir", "data", "broker data directory")
	fs.Int64Var(&c.MaxRetainedBytes, "max-retained-bytes", 64<<20, "logical retained key and value bytes across all topics")
	fs.Int64Var(&c.SegmentSize, "segment-size", 4<<20, "log segment size in bytes")
	fs.Int64Var(&c.MaxMessageSize, "max-message-size", 1<<20, "maximum message value in bytes")
	fs.Int64Var(&c.MaxKeySize, "max-key-size", 64<<10, "maximum message key in bytes")
	fs.Int64Var(&c.MaxRequestSize, "max-request-size", 2<<20, "maximum request frame in bytes")
	fs.Int64Var(&c.MaxResponseSize, "max-response-size", 4<<20, "maximum response frame in bytes")
	fs.IntVar(&c.MaxConnections, "max-connections", 128, "maximum concurrent TCP connections")
	fs.IntVar(&c.MaxOffsetEntries, "max-offset-entries", 4096, "maximum committed consumer offsets")
	fs.IntVar(&c.MaxTopics, "max-topics", 128, "maximum published topics")
	fs.IntVar(&c.MaxTotalPartitions, "max-total-partitions", 256, "maximum published partitions across all topics")
	fs.Int64Var(&c.FrameBudget, "frame-budget", 64<<20, "aggregate frame buffer budget in bytes")
	fs.DurationVar(&c.ReadTimeout, "read-timeout", 10*time.Second, "deadline for one complete request including idle time")
	fs.DurationVar(&c.WriteTimeout, "write-timeout", 10*time.Second, "deadline for one complete response write")
	return c
}

func (c Config) Validate() error {
	if c.BrokerID == "" || strings.IndexFunc(c.BrokerID, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return fmt.Errorf("broker-id must be nonempty and contain no whitespace or control characters")
	}
	if strings.TrimSpace(c.DataDir) == "" || strings.ContainsRune(c.DataDir, 0) {
		return fmt.Errorf("data-dir must be a nonempty path without null bytes")
	}
	host, port, err := net.SplitHostPort(c.ListenAddr)
	if err != nil {
		return fmt.Errorf("invalid listen address: %w", err)
	}
	if net.ParseIP(host) == nil && !strings.EqualFold(host, "localhost") {
		return fmt.Errorf("listen host %q must be an IP address or localhost", host)
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return fmt.Errorf("listen port %q must be between 1 and 65535", port)
	}
	if c.AdminAddr != "" {
		host, port, err := net.SplitHostPort(c.AdminAddr)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || !net.ParseIP(host).IsLoopback() || parseErr != nil || n == 0 {
			return fmt.Errorf("admin-listen requires a loopback IP and port between 1 and 65535")
		}
		if c.AdminAddr == c.ListenAddr {
			return fmt.Errorf("admin-listen must differ from listen")
		}
	}
	switch c.Mode {
	case "standalone":
		if c.Bootstrap || c.RaftBind != "" || c.RaftMembers != "" {
			return fmt.Errorf("Raft flags require -mode raft")
		}
	case "raft":
		if c.SnapshotThreshold < 2 || c.SnapshotThreshold > 1<<30 || c.TrailingLogs < 1 || c.TrailingLogs >= c.SnapshotThreshold || c.SnapshotInterval < time.Second || c.SnapshotInterval > 24*time.Hour {
			return fmt.Errorf("require 1 <= trailing-logs < snapshot-threshold <= 1073741824 and snapshot-interval between 1s and 24h")
		}
		if _, err := c.Voters(); err != nil {
			return err
		}
	default:
		return fmt.Errorf("invalid mode %q", c.Mode)
	}
	if c.MaxRetainedBytes <= 0 {
		return fmt.Errorf("max-retained-bytes must be positive")
	}
	if c.MaxConnections <= 0 {
		return fmt.Errorf("max-connections must be positive")
	}
	if c.MaxOffsetEntries < 1 || c.MaxOffsetEntries > math.MaxUint16 {
		return fmt.Errorf("max-offset-entries must be between 1 and 65535")
	}
	if c.MaxTopics < 1 || c.MaxTopics > math.MaxUint16 {
		return fmt.Errorf("max-topics must be between 1 and 65535")
	}
	if c.MaxTotalPartitions < 1 {
		return fmt.Errorf("max-total-partitions must be positive")
	}
	if c.ReadTimeout <= 0 {
		return fmt.Errorf("read-timeout must be positive")
	}
	if c.WriteTimeout <= 0 {
		return fmt.Errorf("write-timeout must be positive")
	}
	// Bound lengths before summing them so oversized inputs cannot wrap.
	for _, limit := range []struct {
		name string
		size int64
	}{
		{"max-message-size", c.MaxMessageSize},
		{"max-key-size", c.MaxKeySize},
		{"max-request-size", c.MaxRequestSize},
		{"max-response-size", c.MaxResponseSize},
	} {
		if limit.size <= 0 || limit.size > math.MaxUint32 {
			return fmt.Errorf("%s must be between 1 and %d bytes", limit.name, int64(math.MaxUint32))
		}
	}
	// Check fixed headers here. Topic names and operation metadata also consume frame space.
	const (
		recordHeader   = 34
		requestHeader  = 16
		responseHeader = 18
	)
	payload := c.MaxKeySize + c.MaxMessageSize
	// The uint32 record length excludes its own four bytes.
	const maxPayload int64 = math.MaxUint32 - (recordHeader - 4)
	if c.FrameBudget < requestHeader+responseHeader {
		return fmt.Errorf("frame-budget must fit at least one request and response header")
	}
	if payload > maxPayload {
		return fmt.Errorf("max-key-size plus max-message-size must not exceed %d bytes", maxPayload)
	}
	if c.SegmentSize < payload+recordHeader {
		return fmt.Errorf("segment-size must be at least %d bytes for one keyed record", payload+recordHeader)
	}
	if c.MaxRequestSize < payload+requestHeader {
		return fmt.Errorf("max-request-size must be at least %d bytes for a keyed message and request header", payload+requestHeader)
	}
	if c.MaxResponseSize < payload+responseHeader {
		return fmt.Errorf("max-response-size must be at least %d bytes for a keyed message and response header", payload+responseHeader)
	}
	return nil
}
