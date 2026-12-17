package broker

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

func settings(t *testing.T) config.Config {
	t.Helper()
	c := config.RegisterFlags(flag.NewFlagSet("broker", flag.ContinueOnError))
	c.DataDir = t.TempDir()
	return *c
}

func manager(t *testing.T, c config.Config) *TopicManager {
	t.Helper()
	m, err := OpenTopicManager(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	})
	return m
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Only storage fixtures may borrow a mutable partition outside application.
func (m *TopicManager) Partition(name string, id int) (*storage.Partition, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.partition(name, id)
}

func partition(t *testing.T, m *TopicManager, name string, id int) *storage.Partition {
	t.Helper()
	p, err := m.Partition(name, id)
	must(t, err)
	return p
}

func TestTopicPersistence(t *testing.T) {
	c := settings(t)
	m := manager(t, c)
	list, err := m.List()
	must(t, err)
	if len(list) != 0 {
		t.Fatal(list)
	}
	must(t, m.Create("orders", 2))
	must(t, m.Create("audit_1-x", 1))
	data, err := os.ReadFile(filepath.Join(c.DataDir, "topics", "orders", "metadata.json"))
	must(t, err)
	if string(data) != `{"version":1,"name":"orders","partition_count":2}`+"\n" {
		t.Fatalf("unexpected metadata %q", data)
	}
	for pass := 0; pass < 2; pass++ {
		list, err = m.List()
		must(t, err)
		if len(list) != 2 || list[0].Name != "audit_1-x" || list[1].Name != "orders" {
			t.Fatal(list)
		}
		list[1].Name = "changed"
		info, err := m.Lookup("orders")
		must(t, err)
		if info != (Topic{1, "orders", 2}) {
			t.Fatal(info)
		}
		info.PartitionCount = 0
		for _, tc := range []struct {
			name  string
			id    int
			count int
		}{{"orders", 0, 1}, {"orders", 1, 3}, {"audit_1-x", 0, 2}} {
			p := partition(t, m, tc.name, tc.id)
			if err := p.IndexError(); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < tc.count; i++ {
				value := fmt.Sprintf("%s/%d/%d", tc.name, tc.id, i)
				if pass == 0 {
					off, err := p.Append(storage.Record{Value: []byte(value)})
					must(t, err)
					if off != uint64(i) {
						t.Fatal(off)
					}
				} else {
					r, err := p.Read(uint64(i))
					must(t, err)
					if string(r.Value) != value {
						t.Fatal(r)
					}
				}
			}
			next, err := p.NextOffset()
			must(t, err)
			if next != uint64(tc.count) {
				t.Fatal(next)
			}
		}
		if err := m.Create("orders", 1); !errors.Is(err, ErrTopicExists) {
			t.Fatal(err)
		}
		if pass == 0 {
			must(t, m.Close())
			m = manager(t, c)
		}
	}
}

func TestTopicRequests(t *testing.T) {
	m := manager(t, settings(t))
	for _, name := range []string{"", ".", "..", "../a", "a/b", `a\b`, `c:\temp`, "a:b", "a.", "a ", "-a", "a\x00", "π", "CON", "con", "prn", "aux", "nul", "com1", "lpt9", "nul.txt", "conin$", strings.Repeat("a", 65)} {
		if err := m.Create(name, 1); !errors.Is(err, ErrInvalidName) {
			t.Fatalf("%q: %v", name, err)
		}
	}
	for _, count := range []int{-1, 0, MaxPartitions + 1} {
		if err := m.Create("a", count); !errors.Is(err, ErrInvalidCount) {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(m.root)
	must(t, err)
	if len(entries) != 0 {
		t.Fatal(entries)
	}
	must(t, m.Create("orders", 1))
	if err := m.Create("Orders", 1); !errors.Is(err, ErrInvalidName) {
		t.Fatal(err)
	}
	if _, err := m.Lookup("missing"); !errors.Is(err, ErrTopicNotFound) {
		t.Fatal(err)
	}
	if _, err := m.Partition("missing", 0); !errors.Is(err, ErrTopicNotFound) {
		t.Fatal(err)
	}
	for _, id := range []int{-1, 1} {
		if _, err := m.Partition("orders", id); !errors.Is(err, ErrInvalidPartitionID) {
			t.Fatal(err)
		}
	}
	if err := (Topic{1, strings.Repeat("z", 64), MaxPartitions}).validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentCreationAndClose(t *testing.T) {
	c := settings(t)
	m := manager(t, c)
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan error, 16)
	for i := range 16 {
		wg.Go(func() {
			<-start
			name := "same"
			if i%2 == 1 {
				name = fmt.Sprintf("topic-%d", i)
			}
			err := m.Create(name, 2)
			results <- err
			if _, err := m.Lookup(name); err != nil {
				t.Error(err)
			}
			if _, err := m.Partition(name, 1); err != nil {
				t.Error(err)
			}
			if _, err := m.List(); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrTopicExists) {
			t.Fatal(err)
		}
	}
	if successes != 9 {
		t.Fatal(successes)
	}
	p := partition(t, m, "same", 0)
	check := func(err error) {
		if err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	}
	start = make(chan struct{})
	for i := range 20 {
		wg.Go(func() {
			<-start
			if i%5 == 0 {
				check(m.Close())
				return
			}
			_, err := m.List()
			check(err)
			_, err = m.Partition("same", 0)
			check(err)
			_, err = p.NextOffset()
			check(err)
		})
	}
	close(start)
	wg.Wait()
	_, lookup := m.Lookup("same")
	_, list := m.List()
	_, access := m.Partition("same", 0)
	_, read := p.NextOffset()
	for _, err := range []error{lookup, list, access, read, m.Create("new", 1), m.Close()} {
		if !errors.Is(err, os.ErrClosed) {
			t.Fatalf("after close: %v", err)
		}
	}
	m = manager(t, c)
	all, err := m.List()
	must(t, err)
	if len(all) != 9 {
		t.Fatal(all)
	}
}
