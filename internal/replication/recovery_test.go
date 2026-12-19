package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/client"
)

func TestRecoveryInterruptedRestore(t *testing.T) {
	const env = "FLUXMQ_TEST_RESTORE"
	const interrupted = 86
	var c cluster
	if raw := os.Getenv(env); raw != "" {
		check(t, json.Unmarshal([]byte(raw), &c.cfg))
		// Keep one voter offline from bootstrap so no earlier Apply can
		// block its restore while the test holds the generation swap lock.
		const lag = 2
		c.boot(t, 0)
		c.boot(t, 1)
		leader := c.leader(t)
		cli := c.dial(t, leader)
		check(t, cli.CreateTopic(t.Context(), "a", 1))
		r, err := cli.Produce(t.Context(), "a", 0, nil, []byte("durable"))
		check(t, err)
		if r.Offset != 0 {
			t.Fatal(r)
		}
		check(t, cli.CommitOffset(t.Context(), "pay", "a", 0, 1))
		for range 5 {
			listing(t, cli, client.Topic{Name: "a", Partitions: 1})
		}
		n := c.nodes[leader]
		check(t, n.raft().Snapshot().Error())
		// Block transfer until we can prevent the follower's generation swap.
		func() {
			d := n.db.images
			d.mu.Lock()
			defer d.mu.Unlock()
			c.boot(t, lag)
			c.nodes[lag].fsm.mu.Lock()
		}()
		defer c.nodes[lag].fsm.mu.Unlock()
		// Only the private restore contains the new committed position.
		want, err := os.ReadFile(filepath.Join(generation(t, c.cfg[leader]), "offsets", "offsets.bin"))
		check(t, err)
		until(t, "private restore containing committed position", func() bool {
			paths, e := filepath.Glob(filepath.Join(c.cfg[lag].DataDir, "materialized", "run-*", "offsets", "offsets.bin"))
			check(t, e)
			for _, path := range paths {
				got, e := os.ReadFile(path)
				check(t, e)
				if bytes.Equal(got, want) {
					return true
				}
			}
			return false
		})
		os.Exit(interrupted)
	}

	c.cfg = configs(t)
	for i := range c.cfg {
		c.cfg[i].TrailingLogs = 2
	}
	raw, err := json.Marshal(c.cfg)
	check(t, err)
	exe, err := os.Executable()
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRecoveryInterruptedRestore$")
	cmd.Env = append(os.Environ(), env+"="+string(raw), "GORACE=halt_on_error=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != interrupted {
		t.Fatalf("expected crash before swap: %v\n%s", err, out)
	}

	// Reopen all three directories, including the abandoned private generation.
	for i := range c.nodes {
		c.cfg[i].Bootstrap = false
		c.boot(t, i)
	}
	leader := c.leader(t)
	cli := c.dial(t, leader)
	listing(t, cli, client.Topic{Name: "a", Partitions: 1})
	position(t, cli, "a", 1, true)
	got := fetchAll(t, cli, "a", 0)
	if len(got.Records) != 1 || got.Records[0].Offset != 0 || string(got.Records[0].Value) != "durable" || got.NextOffset != 1 {
		t.Fatal(got)
	}
	r, err := cli.Produce(t.Context(), "a", 0, nil, []byte("next"))
	check(t, err)
	if r.Offset != 1 {
		t.Fatal(r)
	}
	check(t, cli.CommitOffset(t.Context(), "pay", "a", 0, 2))
	position(t, cli, "a", 2, true)
	syncCluster(t, &c, leader)
	want := imageBytes(t, c.nodes[leader].fsm)
	for i, n := range c.nodes {
		if !bytes.Equal(imageBytes(t, n.fsm), want) {
			t.Fatalf("voter %d recovered different state", i)
		}
	}
}
