package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/admin"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

func TestAdminStorageFailure(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	c := *config.RegisterFlags(flag.NewFlagSet("broker", flag.ContinueOnError))
	c.DataDir = t.TempDir()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	c.ListenAddr, c.AdminAddr = tcp.Addr().String(), busy.Addr().String()
	check(tcp.Close())
	if err = serve(t.Context(), c); err == nil {
		t.Fatal("accepted occupied admin port")
	}
	check(busy.Close())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, c) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			check(err)
		case <-time.After(5 * time.Second):
			t.Fatal("broker did not stop")
		}
		ln, e := net.Listen("tcp", c.AdminAddr)
		check(e)
		ln.Close()
	}()
	web := http.Client{Timeout: time.Second}
	defer web.CloseIdleConnections()
	get := func(path string) (int, admin.Report) {
		t.Helper()
		var report admin.Report
		resp, e := web.Get("http://" + c.AdminAddr + path)
		if e != nil {
			return 0, report
		}
		defer resp.Body.Close()
		check(json.NewDecoder(resp.Body).Decode(&report))
		return resp.StatusCode, report
	}
	for deadline := time.Now().Add(6 * time.Second); ; {
		code, r := get("/ready")
		if code == 200 && r.State == "active" && r.Ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not ready", code, r)
		}
		time.Sleep(15 * time.Millisecond)
	}
	cc := client.DefaultConfig()
	cc.Address = c.ListenAddr
	cli, err := client.Dial(ctx, cc)
	check(err)
	defer cli.Close()
	check(cli.CreateTopic(ctx, "orders", 2))
	if err = cli.CreateTopic(ctx, "orders", 2); err == nil {
		t.Fatal("duplicate create")
	}
	_, err = cli.Produce(ctx, "orders", 0, []byte("k"), []byte("abc"))
	check(err)
	check(cli.CommitOffset(ctx, "billing", "orders", 0, 1))
	_, _, err = cli.GetCommittedOffset(ctx, "billing", "orders", 0)
	check(err)
	_, err = cli.Fetch(ctx, client.FetchRequest{Topic: "orders", MaxRecords: 1, MaxBytes: 1024})
	check(err)
	_, err = cli.ListTopics(ctx)
	check(err)
	code, r := get("/metrics")
	m := r.Metrics
	if code != 200 || r.Raft != nil || m == nil || m.Topics != 1 || m.Partitions != 2 || m.OffsetEntries != 1 || m.RetainedBytes != 4 {
		t.Fatal(code, r, m)
	}
	for _, name := range []string{"create_topic", "list_topics", "produce", "fetch", "commit_offset", "get_committed_offset"} {
		want := broker.Counts{Success: 1}
		if name == "create_topic" {
			want.Failure = 1
		}
		if m.Operations[name] != want {
			t.Fatal(name, m.Operations)
		}
	}
	check(os.WriteFile(filepath.Join(c.DataDir, "offsets", "offsets.bin.tmp"), nil, 0600))
	err = cli.CommitOffset(ctx, "billing", "orders", 0, 0)
	if !errors.Is(err, client.ErrUncertain) {
		t.Fatal(err)
	}
	for _, path := range []string{"/health", "/ready", "/metrics"} {
		code, r = get(path)
		if r.State != "failed" || r.Ready {
			t.Fatal(path, code, r)
		}
		if path == "/metrics" {
			if code != 200 || r.Metrics == nil || r.Metrics.Operations["commit_offset"] != (broker.Counts{Success: 1, Failure: 1}) {
				t.Fatal(code, r.Metrics)
			}
		} else if code != 503 {
			t.Fatal(path, code)
		}
	}
}
