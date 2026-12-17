// Package broker organizes partition logs into persistent named topics.
package broker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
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
		root:               root,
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
	}
	m.topics[t.Name] = managedTopic{info: t, parts: parts}
	return nil
}

// Create initializes and closes the staged partitions before publication.
// A failed or interrupted stage stays outside the published namespace.
// Rename provides a publication point under exclusive directory ownership,
// without guaranteeing directory-entry durability across power loss.
func (m *TopicManager) Create(name string, count int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.topics == nil {
		return os.ErrClosed
	}
	t := Topic{Version: metadataVersion, Name: name, PartitionCount: count}
	if err := t.validate(); err != nil {
		return err
	}
	if _, ok := m.topics[name]; ok {
		return fmt.Errorf("%w: %s", ErrTopicExists, name)
	}
	if m.published >= m.maxTopics || count > m.maxTotalPartitions-m.totalPartitions {
		return ErrResourceLimit
	}
	dest := filepath.Join(m.root, name)
	if _, err := os.Lstat(dest); err == nil {
		return fmt.Errorf("%w: %s", ErrTopicExists, name)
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
	if err := os.Rename(stage, dest); err != nil {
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
	if m.topics == nil {
		return managedTopic{}, os.ErrClosed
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
	if m.topics == nil {
		return nil, os.ErrClosed
	}
	result := make([]Topic, 0, len(m.topics))
	for _, t := range m.topics {
		result = append(result, t.info)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

// Partition borrows a manager-owned handle. Callers may inspect Recovery
// and IndexError directly and must never close the handle themselves.
// Manager closure can race a borrowed operation, which may return os.ErrClosed.
func (m *TopicManager) Partition(name string, id int) (*storage.Partition, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.partition(name, id)
}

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
