package fault

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

// Keep the oracle in the parent. Record the exact timestamps on the first
// fenced observation and require every subsequent read to match them.
type history struct {
	records  []client.Record
	observed int
	position uint64
}

func (h *history) produce(t *testing.T, c *client.Client, key, value []byte) {
	t.Helper()
	out, err := c.Produce(t.Context(), "orders", 0, key, value)
	tc.Check(t, err)
	if out.Partition != 0 || out.Offset != uint64(len(h.records)) {
		t.Fatal("unexpected acknowledgement", out)
	}
	h.records = append(h.records, client.Record{Offset: out.Offset, Key: key, Value: value})
}

func (h *history) commit(t *testing.T, c *client.Client, next uint64) {
	t.Helper()
	tc.Check(t, c.CommitOffset(t.Context(), "billing", "orders", 0, next))
	h.position = next
}

func (h *history) verify(t *testing.T, c *client.Client) {
	t.Helper()
	topics, err := c.ListTopics(t.Context())
	tc.Check(t, err)
	if !reflect.DeepEqual(topics, []client.Topic{{Name: "orders", Partitions: 1}}) {
		t.Fatal("catalog changed", topics)
	}
	tc.Position(t, c, h.position)
	got := tc.Fetch(t, c)
	if len(got.Records) != len(h.records) || got.NextOffset != uint64(len(h.records)) {
		t.Fatal("lost or duplicated messages", got)
	}
	for i, r := range got.Records {
		want := h.records[i]
		if r.Offset != want.Offset || !reflect.DeepEqual(r.Key, want.Key) || !bytes.Equal(r.Value, want.Value) || i < h.observed && r.TimestampMS != want.TimestampMS {
			t.Fatalf("record %d: got %+v want %+v", i, r, want)
		}
		h.records[i].TimestampMS = r.TimestampMS
	}
	h.observed = len(h.records)
}

func TestRecoveryStandalone(t *testing.T) {
	cfg := tc.Configs(t)[0]
	cfg.Mode = "standalone"
	cfg.RaftBind, cfg.RaftMembers, cfg.Bootstrap = "", "", false
	ctx := t.Context()
	var h history
	p := startBroker(t, cfg, false)
	cli := tc.Dial(t, cfg)
	tc.Check(t, cli.CreateTopic(ctx, "orders", 1))
	h.produce(t, cli, nil, nil)
	h.produce(t, cli, []byte{}, []byte{0, 255, 1})
	h.commit(t, cli, 0)
	h.verify(t, cli)
	killBroker(t, p)

	// Stage a torn final payload after a verified prefix, never damaging
	// bytes belonging to an acknowledged record.
	path := filepath.Join(cfg.DataDir, "topics", "orders", "partition-000000", "00000000000000000000.log")
	prefix, err := os.ReadFile(path)
	tc.Check(t, err)
	tail, err := (storage.Codec{MaxValueSize: 64}).Encode(storage.Record{Offset: 2, Value: []byte("unfinished")})
	tc.Check(t, err)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	tc.Check(t, err)
	_, err = file.Write(tail[:len(tail)-1])
	tc.Check(t, errors.Join(err, file.Close()))
	p = startBroker(t, cfg, true)
	cli = tc.Dial(t, cfg)
	h.verify(t, cli)
	recovered, err := os.ReadFile(path)
	tc.Check(t, err)
	if !bytes.Equal(prefix, recovered) {
		t.Fatal("incorrect tail repair")
	}
	_, err = cli.Produce(ctx, "orders", 0, nil, []byte("lost reply"))
	if !errors.Is(err, client.ErrUncertain) {
		t.Fatal("expected lost acknowledgement", err)
	}
	var exit *exec.ExitError
	if err = p.Wait(); !errors.As(err, &exit) || exit.ExitCode() != appliedExit {
		t.Fatal("did not exit after application", err)
	}
	// The child explicitly confirmed the crash point. Never resubmit.
	h.records = append(h.records, client.Record{Offset: 2, Value: []byte("lost reply")})
	p = startBroker(t, cfg, false)
	cli = tc.Dial(t, cfg)
	h.verify(t, cli)
	h.produce(t, cli, []byte("key"), []byte("next"))
	h.commit(t, cli, 3)
	h.verify(t, cli)

	// Force O_EXCL to fail on the next consumer snapshot publication.
	offsets := filepath.Join(cfg.DataDir, "offsets", "offsets.bin")
	prior, err := os.ReadFile(offsets)
	tc.Check(t, err)
	tc.Check(t, os.WriteFile(offsets+".tmp", []byte("partial"), 0600))
	err = cli.CommitOffset(ctx, "billing", "orders", 0, 4)
	var reply *client.BrokerError
	if !errors.Is(err, client.ErrUncertain) || !errors.As(err, &reply) || reply.Status != client.StatusStorageFailure {
		t.Fatal("unexpected disk error", err)
	}
	killBroker(t, p)
	p = startBroker(t, cfg, false)
	h.verify(t, tc.Dial(t, cfg))
	after, err := os.ReadFile(offsets)
	tc.Check(t, err)
	if !bytes.Equal(prior, after) {
		t.Fatal("failed publication changed committed offsets")
	}
	if _, err = os.Lstat(offsets + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("partial offsets survived", err)
	}
	killBroker(t, p)
}
