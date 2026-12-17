package broker

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

const firstLog = "00000000000000000000.log"

func rejectOpen(t *testing.T, c config.Config) error {
	t.Helper()
	m, err := OpenTopicManager(c)
	if m != nil || err == nil {
		if m != nil {
			m.Close()
		}
		t.Fatal("expected startup failure")
	}
	return err
}

func TestBadMetadata(t *testing.T) {
	c := settings(t)
	m := manager(t, c)
	must(t, m.Create("a", 1))
	must(t, m.Close())
	path := filepath.Join(m.root, "a", "metadata.json")
	for _, s := range []string{
		"", "null", "[]", "{", strings.Repeat(" ", 1025),
		`{"version":2,"name":"a","partition_count":1}`,
		`{"version":1,"name":"A","partition_count":1}`,
		`{"version":1,"name":"../a","partition_count":1}`,
		`{"version":1,"name":"b","partition_count":1}`,
		`{"version":1,"name":"a","partition_count":0}`,
		`{"version":1,"name":"a","partition_count":65}`,
		`{"version":1,"name":"a","partition_count":2}`,
		`{"version":1,"name":"a","partition_count":null}`,
		`{"version":1,"name":"a","partition_count":"1"}`,
		`{"version":1,"name":"a"}`,
		`{"version":1,"name":"a","partition_count":1,"extra":0}`,
		`{"version":1,"name":"a","partition_count":1,"name":"a"}`,
		`{"Version":1,"name":"a","partition_count":1}`,
		`{"version":1,"name":"a","partition_count":1} {}`,
	} {
		must(t, os.WriteFile(path, []byte(s), 0600))
		rejectOpen(t, c)
		got, err := os.ReadFile(path)
		must(t, err)
		if string(got) != s {
			t.Fatalf("rewrote %q", s)
		}
	}
}

func TestInvalidLayout(t *testing.T) {
	for _, kind := range []string{"missing metadata", "missing partition", "extra partition", "wrong ID", "empty partition", "root file", "unknown directory", "uppercase", "extra topic file"} {
		t.Run(kind, func(t *testing.T) {
			c := settings(t)
			m := manager(t, c)
			must(t, m.Create("a", 1))
			must(t, m.Close())
			dir := filepath.Join(m.root, "a")
			part := filepath.Join(dir, "partition-000000")
			switch kind {
			case "missing metadata":
				must(t, os.Remove(filepath.Join(dir, metadataFile)))
			case "missing partition":
				must(t, os.Rename(part, filepath.Join(c.DataDir, "saved")))
			case "extra partition":
				must(t, os.Mkdir(filepath.Join(dir, "partition-000001"), 0700))
			case "wrong ID":
				must(t, os.Rename(part, filepath.Join(dir, "partition-000001")))
			case "empty partition":
				must(t, os.Rename(part, filepath.Join(c.DataDir, "saved")))
				must(t, os.Mkdir(part, 0700))
			case "root file":
				must(t, os.WriteFile(filepath.Join(m.root, "random"), nil, 0600))
			case "unknown directory":
				must(t, os.Mkdir(filepath.Join(m.root, ".creating-invalid"), 0700))
			case "uppercase":
				must(t, os.Mkdir(filepath.Join(m.root, "B"), 0700))
			case "extra topic file":
				must(t, os.WriteFile(filepath.Join(dir, "x"), nil, 0600))
			}
			rejectOpen(t, c)
			if kind == "missing partition" || kind == "empty partition" || kind == "wrong ID" {
				if _, err := os.Stat(filepath.Join(part, firstLog)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("recreated missing log: %v", err)
				}
			}
		})
	}
}

func TestInterruptedCreation(t *testing.T) {
	c := settings(t)
	stage := filepath.Join(c.DataDir, "topics", ".creating-123")
	must(t, os.MkdirAll(stage, 0700))
	path := filepath.Join(stage, metadataFile)
	must(t, os.WriteFile(path, []byte("unfinished"), 0600))
	m := manager(t, c)
	entries, err := m.List()
	must(t, err)
	if len(entries) != 0 {
		t.Fatal(entries)
	}
	must(t, m.Create("orders", 1))
	// Even an unregistered destination must never be replaced.
	must(t, os.Mkdir(filepath.Join(m.root, "occupied"), 0700))
	if err := m.Create("occupied", 1); !errors.Is(err, ErrTopicExists) || !errors.Is(err, ErrStopped) {
		t.Fatal(err)
	}
	must(t, os.Remove(filepath.Join(m.root, "occupied")))
	must(t, m.Close())
	m = manager(t, c)
	partition(t, m, "orders", 0)
	data, err := os.ReadFile(path)
	must(t, err)
	if string(data) != "unfinished" {
		t.Fatal("staging data changed")
	}
}

func TestStartupCleanup(t *testing.T) {
	c := settings(t)
	m := manager(t, c)
	must(t, m.Create("a", 1))
	must(t, m.Create("b", 2))
	must(t, m.Close())
	bad := filepath.Join(m.root, "b", partitionDir(1), firstLog)
	must(t, os.WriteFile(bad, []byte{0, 0, 0, 1}, 0600))
	if err := rejectOpen(t, c); !errors.Is(err, storage.ErrCorruptRecord) {
		t.Fatal(err)
	}
	// Windows prevents renaming a log with an outstanding storage handle.
	for _, rel := range []string{"a/partition-000000", "b/partition-000000", "b/partition-000001"} {
		path := filepath.Join(m.root, rel, firstLog)
		must(t, os.Rename(path, path+".checked"))
	}
}

func TestDegradedIndex(t *testing.T) {
	c := settings(t)
	m := manager(t, c)
	must(t, m.Create("events", 1))
	p := partition(t, m, "events", 0)
	idx := filepath.Join(m.root, "events", partitionDir(0), "00000000000000000000.index")
	must(t, os.Remove(idx))
	off, err := p.Append(storage.Record{})
	must(t, err)
	if off != 0 || !errors.Is(p.IndexError(), os.ErrNotExist) {
		t.Fatalf("offset %d, index status %v", off, p.IndexError())
	}
	_, err = p.Read(0)
	must(t, err)
	must(t, m.Close())
	m = manager(t, c)
	p = partition(t, m, "events", 0)
	must(t, p.IndexError())
	_, err = p.Read(0)
	must(t, err)
}

func TestPartitionRecovery(t *testing.T) {
	c := settings(t)
	m := manager(t, c)
	must(t, m.Create("events", 2))
	p := partition(t, m, "events", 1)
	_, err := p.Append(storage.Record{Value: []byte("ok")})
	must(t, err)
	must(t, m.Close())
	dir := filepath.Join(m.root, "events", partitionDir(1))
	f, err := os.OpenFile(filepath.Join(dir, firstLog), os.O_WRONLY|os.O_APPEND, 0)
	must(t, err)
	_, err = f.Write([]byte{0, 0})
	must(t, err)
	must(t, f.Close())
	idx := filepath.Join(dir, "00000000000000000000.index")
	must(t, os.Remove(idx))
	m = manager(t, c)
	p = partition(t, m, "events", 1)
	if report, ok := p.Recovery(); !ok || report.BytesRemoved != 2 || report.RecoveredSize != 36 {
		t.Fatal(report)
	}
	if _, ok := partition(t, m, "events", 0).Recovery(); ok {
		t.Fatal("recovered wrong partition")
	}
	must(t, p.IndexError())
	info, err := os.Stat(idx)
	must(t, err)
	if info.Size() != 16 {
		t.Fatal(info.Size())
	}
	r, err := p.Read(0)
	must(t, err)
	if string(r.Value) != "ok" {
		t.Fatal(r)
	}
	off, err := p.Append(storage.Record{})
	must(t, err)
	if off != 1 {
		t.Fatal(off)
	}
}
