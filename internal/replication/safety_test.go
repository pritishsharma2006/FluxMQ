package replication

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

func reject(t *testing.T, c config.Config) error {
	t.Helper()
	n, err := open(c, raft.DefaultConfig(), io.Discard)
	if n != nil {
		n.Close()
	}
	if err == nil {
		t.Fatal("unexpected startup")
	}
	return err
}

func TestDirectoryIsolation(t *testing.T) {
	cfg := configs(t)[0]
	standalone := cfg
	standalone.Mode = "standalone"
	standalone.Bootstrap = false
	standalone.RaftMembers = ""
	if _, err := broker.OpenTopicManager(cfg); err == nil {
		t.Fatal("standalone manager in raft mode")
	}
	reject(t, standalone)
	n := start(t, cfg)
	check(t, n.Close())
	check(t, n.Close())
	if !errors.Is(reject(t, cfg), raft.ErrCantBootstrap) {
		t.Fatal("wrong bootstrap error")
	}
	if m, err := broker.OpenTopicManager(standalone); err == nil {
		m.Close()
		t.Fatal("accepted Raft directory")
	}
	cfg.Bootstrap = false
	bad := cfg
	bad.BrokerID = "n1"
	reject(t, bad)
	bad = cfg
	bad.RaftMembers = strings.Replace(cfg.RaftMembers, "n2=", "other=", 1)
	reject(t, bad)
	parts := strings.Split(cfg.RaftMembers, ",")
	cfg.RaftMembers = strings.Join([]string{parts[1], parts[0], parts[2]}, ",")
	n = start(t, cfg)
	if n.LastIndex() != 1 {
		t.Fatal("bootstrap lost")
	}
	check(t, n.Close())

	standalone.DataDir = t.TempDir()
	m, err := broker.OpenTopicManager(standalone)
	check(t, err)
	check(t, m.Create("orders", 1))
	check(t, m.Close())
	cfg.DataDir = standalone.DataDir
	reject(t, cfg)
	// Legacy standalone directories have no marker.
	check(t, os.Remove(filepath.Join(cfg.DataDir, "fluxmq.mode")))
	reject(t, cfg)
	m, err = broker.OpenTopicManager(standalone)
	check(t, err)
	_, err = m.Lookup("orders")
	check(t, err)
	check(t, m.Close())
}

func TestStartupCleanup(t *testing.T) {
	cfg := configs(t)[0]
	members, err := cfg.Voters()
	check(t, err)
	addr := members[0].Address
	ln, err := net.Listen("tcp", addr)
	check(t, err)
	reject(t, cfg)
	check(t, ln.Close())
	n := start(t, cfg)
	if err := n.db.DeleteRange(1, 1); err == nil {
		t.Fatal("prefix deletion")
	}
	if err := n.db.StoreLog(&raft.Log{Term: 1, Index: 2, Type: raft.LogConfiguration}); err == nil {
		t.Fatal("dynamic membership")
	}
	check(t, n.Close())
	cfg.Bootstrap = false
	path := filepath.Join(cfg.DataDir, "raft", "raft.db")
	check(t, os.Rename(path, path+".saved"))
	reject(t, cfg)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("recreated database")
	}
	check(t, os.Rename(path+".saved", path))
	db, err := bolt.NewBoltStore(path)
	check(t, err)
	var original raft.Log
	check(t, db.GetLog(1, &original))
	corrupt := original
	corrupt.Extensions = []byte("bad")
	check(t, db.StoreLog(&corrupt))
	check(t, db.Close())
	if !strings.Contains(reject(t, cfg).Error(), "invalid consensus entry") {
		t.Fatal("wrong integrity error")
	}
	ln, err = net.Listen("tcp", addr)
	check(t, err)
	check(t, ln.Close())
	db, err = bolt.NewBoltStore(path)
	check(t, err)
	var retained raft.Log
	check(t, db.GetLog(1, &retained))
	if !bytes.Equal(retained.Data, original.Data) || string(retained.Extensions) != "bad" {
		t.Fatal("history modified")
	}
	check(t, db.StoreLog(&original))
	check(t, db.Set([]byte("CurrentTerm"), []byte{1}))
	check(t, db.Close())
	if !strings.Contains(reject(t, cfg).Error(), "CurrentTerm") {
		t.Fatal("accepted malformed term")
	}
	db, err = bolt.NewBoltStore(path)
	check(t, err)
	check(t, db.SetUint64([]byte("CurrentTerm"), 1))
	check(t, db.Close())
	check(t, start(t, cfg).Close())
}

func TestIdleStreamShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	s := &streams{Listener: ln, active: make(map[*peerConn]struct{})}
	peer, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	check(t, err)
	defer peer.Close()
	conn, err := s.accept()
	check(t, err)
	check(t, s.Close())
	check(t, conn.Close())
	check(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	var b [1]byte
	if _, err := peer.Read(b[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("idle peer: %v", err)
	}
}

func TestVerifierFailure(t *testing.T) {
	n := start(t, configs(t)[1])
	f := n.fsm
	bad := f.Apply(&raft.Log{Index: 2, Type: raft.LogCommand, Data: []byte{1}})
	err, ok := bad.(error)
	if !ok || !errors.Is(err, command.ErrInvalid) {
		t.Fatal(bad)
	}
	select {
	case <-n.Failed():
	default:
		t.Fatal("failure not signaled")
	}
	if got := f.Apply(&raft.Log{Index: 3, Type: raft.LogCommand, Data: probe(t, "next")}); got != err {
		t.Fatal(got)
	}
	if state, failure := n.Status(); failure != err || state.Count != 0 {
		t.Fatal(state, failure)
	}
	if _, failure := n.propose(t.Context(), probe(t, "blocked")); failure != err {
		t.Fatal(failure)
	}
	f = newVerifier()
	entry := &raft.Log{Index: 2, Type: raft.LogCommand, Data: probe(t, "once")}
	if f.Apply(entry).(Result).Count != 1 {
		t.Fatal("first apply")
	}
	if _, ok := f.Apply(entry).(error); !ok {
		t.Fatal("duplicate application")
	}
	if err := f.Restore(io.NopCloser(strings.NewReader("bad"))); !errors.Is(err, ErrSnapshots) {
		t.Fatal(err)
	}
	if _, _, err := (noSnapshots{}).Open("bad"); !errors.Is(err, ErrSnapshots) {
		t.Fatal(err)
	}
	if _, err := (noSnapshots{}).Create(1, 1, 1, raft.Configuration{}, 1, nil); !errors.Is(err, ErrSnapshots) {
		t.Fatal(err)
	}
}
