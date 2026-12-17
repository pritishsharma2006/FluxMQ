package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

func startBroker(t *testing.T, dir string) (string, func()) {
	t.Helper()
	ln := listen(t)
	cfg := config.RegisterFlags(flag.NewFlagSet("test", flag.ContinueOnError))
	cfg.DataDir = dir
	m, err := broker.OpenTopicManager(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := server.New(*cfg, m.Handle)
	if err != nil {
		m.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	stop := sync.OnceFunc(func() {
		s.Shutdown()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return ln.Addr().String(), stop
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestCLIRestart(t *testing.T) {
	dir := t.TempDir()
	addr, stop := startBroker(t, dir)
	expect := func(args, want string) {
		t.Helper()
		if got := invoke(t, args, 0); got != want {
			t.Fatalf("%s returned %s, want %s", args, got, want)
		}
	}
	expect("list-topics", "[]")
	expect("create-topic --topic orders --partitions 2", `{"Name":"orders","Partitions":2}`)
	if msg := invoke(t, "create-topic --topic orders --partitions 2", 1); !strings.Contains(msg, "broker status 4") || !strings.Contains(msg, "already exists") {
		t.Fatal(msg)
	}
	var diag bytes.Buffer
	if code := run(t.Context(), strings.Fields("create-topic --topic abc --partitions 1"), brokenWriter{}, &diag); code != 1 || !strings.Contains(diag.String(), "succeeded at broker") {
		t.Fatal(code, diag.String())
	}
	expect("list-topics", `[{"Name":"abc","Partitions":1},{"Name":"orders","Partitions":2}]`)
	const fetch = "fetch --topic orders --partition 0 --offset "
	const key = " --consumer pay --topic orders --partition 0"
	expect(fetch+"0", `{"Records":[],"NextOffset":0}`)
	expect("get-offset"+key, `{"Found":false,"NextOffset":0}`)
	expect("commit-offset"+key+" --offset 0", `{"NextOffset":0}`)
	expect("get-offset"+key, `{"Found":true,"NextOffset":0}`)
	expect("produce --topic orders --value=", `{"Partition":0,"Offset":0}`)
	expect("produce --topic orders --key= --value=a", `{"Partition":1,"Offset":0}`)
	expect("produce --topic orders --partition 0 --key= --value=b", `{"Partition":0,"Offset":1}`)
	cfg := client.DefaultConfig()
	cfg.Address = addr
	c, err := client.Dial(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	binary := []byte{0, 255, 27, '[', '2', 'J', '\r', '\n'}
	_, err = c.Produce(t.Context(), "orders", 0, binary, binary)
	if err = errors.Join(err, c.Close()); err != nil {
		t.Fatal(err)
	}
	read := func(args string) client.FetchResult {
		t.Helper()
		raw := invoke(t, args, 0)
		var b client.FetchResult
		if strings.ContainsAny(raw, "\r\n\x1b") || json.Unmarshal([]byte(raw), &b) != nil {
			t.Fatal(raw)
		}
		return b
	}
	b := read(fetch + "0")
	if b.NextOffset != 3 || len(b.Records) != 3 || b.Records[0].Key != nil || b.Records[0].Value == nil || len(b.Records[0].Value) != 0 || b.Records[1].Key == nil || len(b.Records[1].Key) != 0 || b.Records[2].TimestampMS <= 0 || !bytes.Equal(b.Records[2].Key, binary) || !bytes.Equal(b.Records[2].Value, binary) {
		t.Fatal(b)
	}
	if got := read(fetch + "0 --max-records 1 --max-bytes 52"); got.NextOffset != 1 {
		t.Fatal(got)
	}
	if msg := invoke(t, fetch+"0 --max-bytes 51", 1); !strings.Contains(msg, "status 8") {
		t.Fatal(msg)
	}
	expect("get-offset"+key, `{"Found":true,"NextOffset":0}`)
	expect("commit-offset"+key+" --offset 1", `{"NextOffset":1}`)
	stop()
	startBroker(t, dir)
	expect("get-offset"+key, `{"Found":true,"NextOffset":1}`)
	b = read(fetch + "1")
	if len(b.Records) != 2 || b.Records[0].Offset != 1 || string(b.Records[0].Value) != "b" || b.NextOffset != 3 {
		t.Fatal(b)
	}
	expect("produce --topic orders --value=c", `{"Partition":0,"Offset":3}`)
	expect("commit-offset"+key+" --offset 0", `{"NextOffset":0}`)
}
