package fault

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

const childConfig = "FLUXMQ_TEST_BOOTSTRAP_VOTER"

// The test executable can run one real voter on either Windows or Linux.
// Kill it without running Close, defers or the normal signal handler.
func TestLeaderCrash(t *testing.T) {
	if raw := os.Getenv(childConfig); raw != "" {
		var cfg config.Config
		tc.Check(t, json.Unmarshal([]byte(raw), &cfg))
		n, e := replication.Open(cfg)
		tc.Check(t, e)
		select {
		case <-n.Done():
			t.Fatalf("voter stopped unexpectedly: %v", n.Close())
		case <-time.After(time.Minute):
			t.Fatal("parent failed to terminate voter")
		}
		return
	}

	cfg := tc.Configs(t)
	var nodes [3]*replication.Node
	// Only the bootstrap voter has a configuration before the first
	// election. Confirm the actual leader before terminating the child.
	for _, i := range []int{1, 2} {
		n, e := replication.Open(cfg[i])
		tc.Check(t, e)
		nodes[i] = n
		t.Cleanup(func() {
			if e := n.Close(); e != nil {
				t.Error(e)
			}
		})
	}
	exe, e := os.Executable()
	tc.Check(t, e)
	child := exec.Command(exe, "-test.run=^TestLeaderCrash$")
	raw, e := json.Marshal(cfg[0])
	tc.Check(t, e)
	child.Env = append(os.Environ(), childConfig+"="+string(raw))
	var output bytes.Buffer
	child.Stdout = &output
	child.Stderr = &output
	tc.Check(t, child.Start())
	t.Cleanup(func() {
		if child.ProcessState == nil {
			child.Process.Kill()
			child.Wait()
		}
		if t.Failed() {
			t.Log(output.String())
		}
	})
	tc.Until(t, "bootstrap leader", func() bool {
		return nodes[1].Leader() == cfg[0].BrokerID && nodes[2].Leader() == cfg[0].BrokerID
	})
	ctx := t.Context()
	direct := tc.Dial(t, cfg[0])
	tc.Check(t, direct.CreateTopic(ctx, "orders", 1))
	c, e := client.NewFailover(client.DefaultConfig(), cfg[0].ListenAddr, cfg[1].ListenAddr, cfg[2].ListenAddr)
	tc.Check(t, e)
	defer c.Close()
	values := [][]byte{{0xff, 0, 0x80}, {}, []byte("before")}
	for i, value := range values {
		r, e := c.Produce(ctx, "orders", 0, []byte{byte(i)}, value)
		tc.Check(t, e)
		if r.Offset != uint64(i) {
			t.Fatal(r)
		}
	}
	before := tc.Fetch(t, c)
	if len(before.Records) != 3 || before.NextOffset != 3 {
		t.Fatal(before)
	}
	for i, record := range before.Records {
		if record.Offset != uint64(i) || !bytes.Equal(record.Key, []byte{byte(i)}) || !bytes.Equal(record.Value, values[i]) {
			t.Fatalf("unexpected record at %d: %v", i, record)
		}
	}
	// Pin the final acknowledgement to the process being killed.
	tc.Check(t, direct.CommitOffset(ctx, "billing", "orders", 0, 2))
	// Kill immediately after acknowledgement, without a convergence barrier.
	tc.Check(t, child.Process.Kill())
	var exited *exec.ExitError
	if e := child.Wait(); !errors.As(e, &exited) {
		t.Fatal("expected abrupt exit", e)
	}
	next := tc.Leader(t, nodes, 1, 2)
	// Reuse the existing SDK client, whose cached socket belonged to n0.
	if got := tc.Fetch(t, c); !reflect.DeepEqual(got, before) {
		t.Fatal("acknowledged prefix changed", got)
	}
	tc.Position(t, c, 2)
	r, e := c.Produce(ctx, "orders", 0, nil, []byte("after"))
	tc.Check(t, e)
	if r.Offset != before.NextOffset {
		t.Fatal("non-contiguous offset", r)
	}
	tc.Check(t, c.CommitOffset(ctx, "billing", "orders", 0, 4))
	tc.Position(t, c, 4)
	got := tc.Fetch(t, c)
	if len(got.Records) != 4 || got.NextOffset != 4 || !reflect.DeepEqual(got.Records[:3], before.Records) || string(got.Records[3].Value) != "after" {
		t.Fatal(got)
	}
	end := tc.Healthy(t, nodes[next])
	tc.Until(t, "surviving quorum to converge", func() bool {
		return tc.Healthy(t, nodes[3-next]) == end
	})
	t.Logf("killed n0 (pid %d), n%d elected, four records and position 4 at index %d", child.Process.Pid, next, end)
}
