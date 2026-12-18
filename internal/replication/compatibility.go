package replication

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

// Called after Config.Validate has bounded both fields to uint32.
func proposalCodec(c config.Config) command.Codec {
	return command.Codec{MaxKeySize: uint32(c.MaxKeySize), MaxValueSize: uint32(c.MaxMessageSize)}
}

// Fixed field order and sorted voters. Local ID, paths, connection budgets,
// frame limits and timeout settings do not affect the applied transition.
func fingerprint(c config.Config, voters []config.Voter, purpose string) [32]byte {
	h := sha256.New()
	fmt.Fprintf(h, "FluxMQ/manifest/2\n%s\ncommand=%d\ntopics=%d\ntotal=%d\npartitions=%d\noffsets=%d\nkey=%d\nvalue=%d\nrecord=%d\nsegment=%d\nproposal=%d\nretained=%d\naccounting=key-value-v1\n",
		purpose, command.Version, c.MaxTopics, c.MaxTotalPartitions, broker.MaxPartitions, c.MaxOffsetEntries, c.MaxKeySize, c.MaxMessageSize, storage.RecordOverhead, c.SegmentSize, proposalCodec(c).MaxEncodedSize(), c.MaxRetainedBytes)
	for _, v := range voters {
		fmt.Fprintf(h, "%s=%s\n", v.ID, v.Address)
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

// Both ends must agree before HashiCorp can read a vote, heartbeat or log.
// This compatibility check provides no authentication.
type compatibility struct {
	digest [32]byte
	local  byte
	peers  [3]raft.ServerAddress
}

func (p compatibility) exchange(c net.Conn, expected raft.ServerAddress, deadline time.Time) error {
	if err := c.SetDeadline(deadline); err != nil {
		return err
	}
	var hello [37]byte
	copy(hello[:], "FM19")
	copy(hello[4:], p.digest[:])
	hello[36] = p.local
	if n, err := c.Write(hello[:]); err != nil {
		return err
	} else if n != len(hello) {
		return io.ErrShortWrite
	}
	var remote [37]byte
	if _, err := io.ReadFull(c, remote[:]); err != nil {
		return err
	}
	id := remote[36]
	if !bytes.Equal(hello[:36], remote[:36]) || id >= 3 || id == p.local || expected != "" && p.peers[id] != expected {
		return errors.New("incompatible Raft voter or state-machine manifest")
	}
	return c.SetDeadline(time.Time{})
}

// Walk existing ancestors before creating anything. The directory is owned
// exclusively by one process. Neither old generations nor user paths are deleted.
func safeRoot(path string) error {
	// Do not let path cleaning hide a link followed by a parent traversal.
	for _, part := range strings.Split(filepath.ToSlash(path), "/") {
		if part == ".." {
			return errors.New("parent traversal in Raft path")
		}
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if filepath.Dir(abs) == abs {
		return errors.New("refusing filesystem root")
	}
	for p := abs; ; p = filepath.Dir(p) {
		info, err := os.Lstat(p)
		if err == nil && (!info.IsDir() || info.Mode()&os.ModeSymlink != 0) {
			return fmt.Errorf("unsafe Raft path %q", p)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if p != abs && err == nil {
			// A new voter must not create data within another broker's root.
			if _, markerErr := os.Lstat(filepath.Join(p, "fluxmq.mode")); markerErr == nil {
				return fmt.Errorf("nested Raft path inside broker directory %q", p)
			} else if !errors.Is(markerErr, os.ErrNotExist) {
				return markerErr
			}
		}
		if p == filepath.Dir(p) {
			return nil
		}
	}
}

func materialize(c config.Config, identity string, e broker.DistributedExecutor) (*broker.TopicManager, error) {
	fresh, err := newGeneration(c, identity)
	if err != nil {
		return nil, err
	}
	c.DataDir = fresh
	return broker.OpenMaterialized(c, e)
}

func newGeneration(c config.Config, identity string) (string, error) {
	dir := filepath.Join(c.DataDir, "materialized")
	// The parent was validated and claimed by openNode. Check the child
	// itself before ClaimDirectory can follow an existing link.
	if info, err := os.Lstat(dir); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("unsafe materialization path")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if _, err := config.ClaimDirectory(dir, "materialized-v1\n"+identity); err != nil {
		return "", err
	}
	return os.MkdirTemp(dir, "run-")
}
