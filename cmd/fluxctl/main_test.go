package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/client"
)

func listen(t *testing.T) *net.TCPListener {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	t.Setenv("FLUXMQ_ADDR", ln.Addr().String())
	return ln
}

func invoke(t *testing.T, args string, want int) string {
	t.Helper()
	var out, diag bytes.Buffer
	code := run(t.Context(), strings.Fields(args), &out, &diag)
	if code != want || (code == 0) != (out.Len() > 0) || (code != 0) != (diag.Len() > 0) {
		t.Fatalf("%q: exit %d stdout %q stderr %q", args, code, out.String(), diag.String())
	}
	return strings.TrimSpace(out.String() + diag.String())
}

func TestLocalOnly(t *testing.T) {
	ln := listen(t)
	for _, s := range []string{"help", "--help", "-h", "help fetch", "create-topic --help", "list-topics -h", "produce --help", "fetch --help", "commit-offset --help", "get-offset --help"} {
		if !strings.Contains(invoke(t, s, 0), "Usage: fluxctl") {
			t.Fatal(s)
		}
	}
	for _, s := range []string{
		"", "bad", "help fetch extra", "list-topics --help extra", "list-topics --bad", "list-topics extra", "list-topics --topic x",
		"list-topics --dial-timeout 0", "list-topics --request-timeout -1s", "list-topics --request-timeout x", "list-topics --addr :12",
		"create-topic --partitions 2", "create-topic --topic x", "create-topic --topic con --partitions 1", "create-topic --topic x --partitions 0", "create-topic --topic x --partitions 65",
		"produce --topic x", "produce --topic x --value", "produce --topic BAD --value=", "produce --topic x --value= --partition 65535", "produce --topic x --value= --partition -1",
		"fetch --topic x --offset 0", "fetch --topic x --partition 0", "fetch --topic x --partition 65536 --offset 1", "fetch --topic x --partition 0 --offset 18446744073709551616",
		"fetch --topic x --partition 0 --offset 0 --max-records 1025", "fetch --topic x --partition 0 --offset 0 --max-bytes 4294967296",
		"get-offset --topic x --partition 0", "get-offset --consumer ../ --topic x --partition 0", "commit-offset --consumer a --topic x --partition 0", "commit-offset --consumer a --topic x --offset 0",
		"produce --topic x --value " + strings.Repeat("v", 1<<20+1), "produce --topic x --value= --key " + strings.Repeat("k", 1<<16+1),
	} {
		invoke(t, s, 2)
	}
	if err := ln.SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	conn, err := ln.Accept()
	if err == nil {
		conn.Close()
		t.Fatal("local command dialed")
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatal(err)
	}
}

func TestOptions(t *testing.T) {
	for _, tc := range []struct{ env, flag, want string }{
		{"", "", client.DefaultConfig().Address}, {"localhost:123", "", "localhost:123"}, {"bad", " --addr localhost:234", "localhost:234"},
	} {
		t.Setenv("FLUXMQ_ADDR", tc.env)
		o, _, err := parse(strings.Fields("fetch --topic x --partition 63 --offset 18446744073709551615 --max-records 1024 --max-bytes 4294967295 --request-timeout 1s" + tc.flag))
		if err != nil || o.cfg.Address != tc.want || o.offset != math.MaxUint64 || o.maxBytes != math.MaxUint32 || o.records != 1024 || o.cfg.RequestTimeout != time.Second {
			t.Fatal(o, err)
		}
	}
}

func TestConnectionErrors(t *testing.T) {
	ln := listen(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var diag bytes.Buffer
	if run(ctx, []string{"list-topics"}, io.Discard, &diag) != 1 || !strings.Contains(diag.String(), "canceled") {
		t.Fatal(diag.String())
	}
	ln.Close()
	invoke(t, "list-topics --dial-timeout 250ms", 1)
}

func TestLostAcknowledgement(t *testing.T) {
	for _, args := range []string{"create-topic --topic x --partitions 1", "produce --topic x --value=", "commit-offset --topic x --consumer a --partition 0 --offset 0"} {
		t.Run(strings.Fields(args)[0], func(t *testing.T) {
			ln := listen(t)
			done := make(chan error, 1)
			ln.SetDeadline(time.Now().Add(5 * time.Second))
			go func() {
				conn, err := ln.Accept()
				if err == nil {
					conn.SetDeadline(time.Now().Add(3 * time.Second))
					var b [1]byte
					_, err = conn.Read(b[:])
					conn.Close()
				}
				done <- err
			}()
			msg := invoke(t, args+" --request-timeout 2s", 3)
			if err := <-done; err != nil || !strings.Contains(msg, "Do not retry blindly") {
				t.Fatal(err, msg)
			}
		})
	}
}

func TestRequestCancellationClosesConnection(t *testing.T) {
	ln := listen(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	ln.SetDeadline(time.Now().Add(5 * time.Second))
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(3 * time.Second))
			var b [1]byte
			if _, err = conn.Read(b[:]); err == nil {
				cancel()
				_, err = io.Copy(io.Discard, conn)
			}
		}
		done <- err
	}()
	var diag bytes.Buffer
	if code := run(ctx, []string{"list-topics"}, io.Discard, &diag); code != 1 || !strings.Contains(diag.String(), "canceled") {
		t.Error(code, diag.String())
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
