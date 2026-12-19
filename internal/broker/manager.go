// Package broker organizes partition logs into persistent named topics.
package broker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

var (
	ErrInvalidName        = errors.New("invalid topic name")
	ErrInvalidCount       = errors.New("invalid partition count")
	ErrTopicExists        = errors.New("topic already exists")
	ErrResourceLimit      = errors.New("broker resource limit reached")
	ErrTopicNotFound      = errors.New("topic not found")
	ErrInvalidPartitionID = errors.New("invalid partition ID")
)

type managedTopic struct {
	info  Topic
	parts []*storage.Partition
}

// TopicManager requires exclusive ownership of its data directory. The lock
// order is manager, partition, segment. A nil topics map means closed.
type TopicManager struct {
	operations                    [protocol.OpGetCommittedOffset + 1]operationCounts
	prepare                       func(context.Context) error
	retained, capacity            uint64
	stopped                       chan struct{}
	executor                      Executor
	failed                        atomic.Pointer[failure]
	publish                       func(string, string) error
	mu                            sync.RWMutex
	root                          string
	offsets                       *offsetStore
	codec                         storage.Codec
	segmentSize                   int64
	topics                        map[string]managedTopic
	maxTopics, maxTotalPartitions int
	published, totalPartitions    int
	maxResponse                   int64
	fetchSlots                    chan struct{}
}

// OpenTopicManager validates every published layout before opening logs.
// Unpublished staging directories are preserved for manual inspection.
func OpenTopicManager(cfg config.Config) (*TopicManager, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Mode != "standalone" {
		return nil, errors.New("standalone manager disabled in raft mode")
	}
	if _, err := config.ClaimDirectory(cfg.DataDir, "standalone"); err != nil {
		return nil, err
	}
	return openManager(cfg, nil)
}

// OpenMaterialized creates a new catalog under a freshly claimed generation.
// Existing derived state is never a replay target.
func OpenMaterialized(cfg config.Config, executor DistributedExecutor) (*TopicManager, error) {
	if cfg.Mode != "raft" || executor == nil {
		return nil, errors.New("distributed executor required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	fresh, err := config.ClaimDirectory(cfg.DataDir, "derived-v1")
	if err != nil {
		return nil, err
	}
	if !fresh {
		return nil, errors.New("refusing to reuse a materialized generation")
	}
	return openManager(cfg, executor)
}

func openManager(cfg config.Config, executor DistributedExecutor) (*TopicManager, error) {
	root, err := filepath.Abs(filepath.Join(cfg.DataDir, "topics"))
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("expected topics directory at %s", root)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var catalog []Topic
	total := 0
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() {
			return nil, fmt.Errorf("unexpected topic entry %q", name)
		}
		if stagingName.MatchString(name) {
			continue
		}
		if err := validateName(name); err != nil {
			return nil, err
		}
		t, err := inspectTopic(filepath.Join(root, name), name)
		if err != nil {
			return nil, fmt.Errorf("topic %q: %w", name, err)
		}
		if len(catalog) >= cfg.MaxTopics || t.PartitionCount > cfg.MaxTotalPartitions-total {
			return nil, fmt.Errorf("%w: published catalog exceeds configured topic or partition limit", ErrResourceLimit)
		}
		total += t.PartitionCount
		catalog = append(catalog, t)
	}
	m := &TopicManager{
		publish:  os.Rename,
		root:     root,
		capacity: uint64(cfg.MaxRetainedBytes), stopped: make(chan struct{}),
		segmentSize:        cfg.SegmentSize,
		codec:              storage.Codec{MaxKeySize: uint32(cfg.MaxKeySize), MaxValueSize: uint32(cfg.MaxMessageSize)},
		topics:             make(map[string]managedTopic),
		maxTopics:          cfg.MaxTopics,
		maxTotalPartitions: cfg.MaxTotalPartitions,
		published:          len(catalog),
		totalPartitions:    total,
		maxResponse:        cfg.MaxResponseSize,
		fetchSlots:         make(chan struct{}, 8),
	}
	for _, t := range catalog {
		if err := m.load(t); err != nil {
			return nil, errors.Join(err, m.Close())
		}
	}
	m.offsets, err = openOffsets(filepath.Dir(root), cfg.MaxOffsetEntries, m)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open consumer offsets: %w", err), m.Close())
	}
	if executor == nil {
		m.executor = &localExecutor{machine: m, gate: make(chan struct{}, 1)}
	} else {
		m.executor = executor
		m.prepare = executor.Prepare
	}
	return m, nil
}

func closeParts(parts []*storage.Partition) error {
	var result error
	for _, p := range parts {
		if err := p.Close(); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

// load publishes the in-memory entry only after all partitions have opened.
func (m *TopicManager) load(t Topic) error {
	var parts []*storage.Partition
	for id := 0; id < t.PartitionCount; id++ {
		p, err := storage.OpenPartition(filepath.Join(m.root, t.Name, partitionDir(id)), m.codec, m.segmentSize)
		if err != nil {
			return errors.Join(fmt.Errorf("open %s partition %d: %w", t.Name, id, err), closeParts(parts))
		}
		parts = append(parts, p)
		if p.RecoveredBytes() > math.MaxUint64-m.retained {
			return errors.Join(errors.New("retained payload count overflow"), closeParts(parts))
		}
		m.retained += p.RecoveredBytes()
	}
	m.topics[t.Name] = managedTopic{info: t, parts: parts}
	return nil
}

// Create submits a standalone topic creation.
func (m *TopicManager) Create(name string, count int) error {
	if err := (Topic{Version: metadataVersion, Name: name, PartitionCount: count}).validate(); err != nil {
		return err
	}
	_, err := m.submit(context.Background(), command.CreateTopic{Name: name, Partitions: uint16(count)})
	return err
}

// create initializes and closes the staged partitions before publication.
// A failed or interrupted stage stays outside the published namespace.
// Rename provides a publication point under exclusive directory ownership,
// without guaranteeing directory-entry durability across power loss.
func (m *TopicManager) create(name string, count int) error {
	t := Topic{Version: metadataVersion, Name: name, PartitionCount: count}
	dest := filepath.Join(m.root, name)
	if _, err := os.Lstat(dest); err == nil {
		return fmt.Errorf("unregistered destination %s: %w", name, ErrTopicExists)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	stage, err := os.MkdirTemp(m.root, ".creating-")
	if err != nil {
		return err
	}
	for id := 0; id < count; id++ {
		p, err := storage.OpenPartition(filepath.Join(stage, partitionDir(id)), m.codec, m.segmentSize)
		if err != nil {
			return fmt.Errorf("initialize %s partition %d: %w", name, id, err)
		}
		if err := p.Close(); err != nil {
			return err
		}
	}
	if err := writeMetadata(stage, t); err != nil {
		return err
	}
	if err := m.publish(stage, dest); err != nil {
		return err
	}
	// Charge publication even if reopening fails. The directory is authoritative.
	m.published++
	m.totalPartitions += count
	// Reopen at final paths so rotation and indexing use the published directory.
	if err := m.load(t); err != nil {
		return fmt.Errorf("topic %q published but unavailable; reopen manager: %w", name, err)
	}
	return nil
}

func (m *TopicManager) lookup(name string) (managedTopic, error) {
	if err := m.health(); err != nil {
		return managedTopic{}, err
	}
	if err := validateName(name); err != nil {
		return managedTopic{}, err
	}
	t, ok := m.topics[name]
	if !ok {
		return managedTopic{}, fmt.Errorf("%w: %s", ErrTopicNotFound, name)
	}
	return t, nil
}

// Lookup returns a copy of the published metadata.
func (m *TopicManager) Lookup(name string) (Topic, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, err := m.lookup(name)
	return t.info, err
}

// List returns independent metadata copies ordered by name.
func (m *TopicManager) List() ([]Topic, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.health(); err != nil {
		return nil, err
	}
	result := make([]Topic, 0, len(m.topics))
	for _, t := range m.topics {
		result = append(result, t.info)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

// Caller holds the manager lock through the full storage operation.
func (m *TopicManager) partition(name string, id int) (*storage.Partition, error) {
	t, err := m.lookup(name)
	if err != nil {
		return nil, err
	}
	if id < 0 || id >= len(t.parts) {
		return nil, fmt.Errorf("%w: %s/%d", ErrInvalidPartitionID, name, id)
	}
	return t.parts[id], nil
}

// Close closes all owned partitions. Subsequent manager calls return os.ErrClosed.
func (m *TopicManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.topics == nil {
		return os.ErrClosed
	}
	var result error
	for _, t := range m.topics {
		if err := closeParts(t.parts); err != nil {
			result = errors.Join(result, err)
		}
	}
	m.topics = nil
	m.offsets = nil
	return result
}
