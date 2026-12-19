package broker

import (
	"sync/atomic"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

type operationCounts struct{ success, failure atomic.Uint64 }

type Counts struct {
	Success uint64 `json:"success"`
	Failure uint64 `json:"failure"`
}

type Metrics struct {
	Topics        int               `json:"topics"`
	Partitions    int               `json:"partitions"`
	RetainedBytes uint64            `json:"retained_bytes"`
	OffsetEntries int               `json:"offset_entries"`
	Operations    map[string]Counts `json:"operations"`
}

// Metrics samples local accounting without opening files or submitting fences.
// Client counters belong to the manager and survive generation replacement.
func (m *TopicManager) Metrics() Metrics {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := Metrics{Topics: m.published, Partitions: m.totalPartitions, RetainedBytes: m.retained, Operations: make(map[string]Counts)}
	if m.offsets != nil {
		out.OffsetEntries = len(m.offsets.entries)
	}
	for op, name := range [...]string{
		protocol.OpProduce: "produce", protocol.OpFetch: "fetch",
		protocol.OpCreateTopic: "create_topic", protocol.OpListTopics: "list_topics",
		protocol.OpCommitOffset: "commit_offset", protocol.OpGetCommittedOffset: "get_committed_offset",
	} {
		if name != "" {
			c := &m.operations[op]
			out.Operations[name] = Counts{c.success.Load(), c.failure.Load()}
		}
	}
	return out
}
