package replication

import (
	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
)

type Observation struct {
	Role                         string `json:"role"`
	Leader                       string `json:"leader_id"`
	Term                         uint64 `json:"term"`
	Commit                       uint64 `json:"commit_index"`
	Applied                      uint64 `json:"applied_index"`
	Fenced                       bool   `json:"fenced"`
	Recovering, Failed, Stopping bool   `json:"-"`
}

// Observe is advisory. It never submits a read fence or alters admission.
// Use the FSM's completed command index, since Raft can enqueue work ahead
// of application and does not dispatch its no-op entries to the FSM.
func (n *Node) Observe() Observation {
	r := n.raft()
	state, err := n.Status()
	role := r.State()
	_, id := r.LeaderWithID()
	o := Observation{Role: role.String(), Leader: string(id), Term: r.CurrentTerm(), Commit: r.CommitIndex(), Applied: state.Index,
		Failed: err != nil || n.manager.Failure() != nil}
	o.Recovering = n.restoring.Load() || role == raft.Shutdown || r.AppliedIndex() < o.Commit
	o.Fenced = role == raft.Leader && o.Term != 0 && n.readyTerm.Load() == o.Term
	select {
	case <-n.stopping:
		o.Stopping = true
	default:
	}
	return o
}

func (n *Node) Metrics() broker.Metrics { return n.manager.Metrics() }
