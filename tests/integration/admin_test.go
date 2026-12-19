package integration

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/admin"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

func TestAdminLeadership(t *testing.T) {
	cfg := tc.Configs(t)
	var nodes [3]*replication.Node
	var web [3]*httptest.Server
	probe := func(i int, path string, code int) admin.Report {
		t.Helper()
		s := web[i]
		req, err := s.Client().Get(s.URL + path)
		tc.Check(t, err)
		defer req.Body.Close()
		var r admin.Report
		tc.Check(t, json.NewDecoder(req.Body).Decode(&r))
		if req.StatusCode != code || r.ID != cfg[i].BrokerID || r.Mode != "raft" || r.Raft == nil {
			t.Fatal(i, path, req.StatusCode, r)
		}
		return r
	}
	for _, i := range []int{1, 2, 0} {
		n, err := replication.Open(cfg[i])
		tc.Check(t, err)
		t.Cleanup(func() {
			if err := n.Close(); err != nil && !errors.Is(err, broker.ErrStopped) {
				t.Error(err)
			}
		})
		nodes[i] = n
		h := admin.New(cfg[i])
		h.Replicated(n)
		web[i] = httptest.NewServer(h)
		t.Cleanup(web[i].Close)
		if i == 1 {
			if r := probe(i, "/ready", 503); r.State != "unavailable" || r.Ready || r.Raft.Leader != "" {
				t.Fatal(r)
			}
		}
	}
	leader := tc.Leader(t, nodes, 0, 1, 2)
	if r := probe(leader, "/ready", 503); r.Ready || r.Raft.Fenced {
		t.Fatal("unfenced leader ready", r)
	}
	cli := tc.Dial(t, cfg[leader])
	tc.Check(t, cli.CreateTopic(t.Context(), "orders", 1))
	_, err := cli.Produce(t.Context(), "orders", 0, nil, []byte("abc"))
	tc.Check(t, err)
	before := nodes[leader].LastIndex()
	tc.Until(t, "applied produce", func() bool {
		for _, n := range nodes {
			if tc.Healthy(t, n) != before {
				return false
			}
		}
		return true
	})
	term := probe(leader, "/ready", 200).Raft.Term
	for i := range nodes {
		code, role, success := 503, "Follower", uint64(0)
		if i == leader {
			code, role, success = 200, "Leader", 1
		}
		r := probe(i, "/ready", code)
		if r.Ready != (i == leader) || r.State != "active" || r.Raft.Role != role || r.Raft.Leader != cfg[leader].BrokerID || term == 0 || r.Raft.Term != term {
			t.Fatal(i, r, r.Raft)
		}
		r = probe(i, "/metrics", 200)
		if r.Raft.Applied != before || r.Raft.Commit != before || r.Metrics == nil || r.Metrics.RetainedBytes != 3 || r.Metrics.Operations["produce"].Success != success {
			t.Fatal(i, r.Raft, r.Metrics)
		}
		if probe(i, "/health", 200).State != "active" {
			t.Fatal("unhealthy voter", i)
		}
	}
	if nodes[leader].LastIndex() != before {
		t.Fatal("admin probes appended commands")
	}

	// Force a committed mutation to fail during local publication on the leader.
	roots, err := filepath.Glob(filepath.Join(cfg[leader].DataDir, "materialized", "run-*"))
	tc.Check(t, err)
	if len(roots) != 1 {
		t.Fatal(roots)
	}
	tc.Check(t, os.Mkdir(filepath.Join(roots[0], "offsets", "offsets.bin.tmp"), 0700))
	if err := cli.CommitOffset(t.Context(), "billing", "orders", 0, 1); !errors.Is(err, client.ErrUncertain) {
		t.Fatal(err)
	}
	tc.Until(t, "failed leader shutdown", func() bool {
		select {
		case <-nodes[leader].Done():
			return true
		default:
			return false
		}
	})
	if !errors.Is(nodes[leader].Close(), broker.ErrStopped) {
		t.Fatal("lost storage failure")
	}
	for _, path := range []string{"/health", "/ready"} {
		if r := probe(leader, path, 503); r.State != "failed" || r.Ready {
			t.Fatal(r)
		}
	}
	next := tc.Leader(t, nodes, (leader+1)%3, (leader+2)%3)
	if r := probe(next, "/ready", 503); r.Ready || r.Raft.Fenced {
		t.Fatal("new term inherited readiness", r)
	}
	tc.Position(t, tc.Dial(t, cfg[next]), 1)
	r := probe(next, "/ready", 200)
	if !r.Ready || r.Raft.Term <= term || r.Raft.Leader != cfg[next].BrokerID {
		t.Fatal(r, r.Raft)
	}
	t.Logf("leader n%d term %d failed, n%d ready in term %d", leader, term, next, r.Raft.Term)
}
