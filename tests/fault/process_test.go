package fault

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

const childConfig = "FLUXMQ_TEST_BROKER"
const appliedExit = 86

type launch struct {
	Config           config.Config
	Ready            string
	ExitAfterProduce bool
}

// Run the same test binary on both platforms, without a graceful shutdown path.
func TestMain(m *testing.M) {
	raw := os.Getenv(childConfig)
	if raw == "" {
		os.Exit(m.Run())
	}
	var child launch
	if err := json.Unmarshal([]byte(raw), &child); err != nil {
		log.Fatal(err)
	}
	log.Fatal(child.run())
}

func (p launch) run() error {
	c := p.Config
	ready := func() error { return os.WriteFile(p.Ready, nil, 0600) }
	if c.Mode == "raft" {
		n, err := replication.Open(c)
		if err != nil {
			return err
		}
		if err = ready(); err != nil {
			return err
		}
		<-n.Done()
		return n.Close()
	}
	manager, err := broker.OpenTopicManager(c)
	if err != nil {
		return err
	}
	handle := manager.Handle
	if p.ExitAfterProduce {
		handle = func(ctx context.Context, req protocol.Request, allocate func(int) ([]byte, error)) (protocol.Status, error) {
			status, err := manager.Handle(ctx, req, allocate)
			if req.Operation == protocol.OpProduce && err == nil && status == protocol.StatusOK {
				// The synchronized append has returned, but Serve cannot send the reply.
				os.Exit(appliedExit)
			}
			return status, err
		}
	}
	s, err := server.New(c, handle)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", c.ListenAddr)
	if err != nil {
		return err
	}
	if err = ready(); err != nil {
		return err
	}
	return s.Serve(ln)
}

func startBroker(t *testing.T, c config.Config, exitAfterProduce bool) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	tc.Check(t, err)
	ready := filepath.Join(t.TempDir(), "ready")
	raw, err := json.Marshal(launch{c, ready, exitAfterProduce})
	tc.Check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, exe)
	cmd.Env = append(os.Environ(), childConfig+"="+string(raw), "GORACE=halt_on_error=1")
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	tc.Check(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
		if t.Failed() {
			t.Log(output.String())
		}
	})
	tc.Until(t, "broker listener", func() bool { _, err := os.Stat(ready); return err == nil })
	return cmd
}

func killBroker(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	tc.Check(t, cmd.Process.Kill())
	var exited *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exited) {
		t.Fatal("expected abrupt exit", err)
	}
}
