package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type Voter struct{ ID, Address string }

var snapshotName = regexp.MustCompile(`^([a-f0-9]{64}\.snap|stage-[0-9]+)$`)

var nodeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// Voters returns a canonical configuration independent of flag order.
// Binding and advertising the same concrete endpoint avoids NAT ambiguity.
func (c Config) Voters() ([]Voter, error) {
	members := strings.Split(c.RaftMembers, ",")
	if len(members) != 3 {
		return nil, errors.New("raft-members requires exactly three voters")
	}
	host, port, err := net.SplitHostPort(c.ListenAddr)
	if err != nil {
		return nil, err
	}
	clientPort, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return nil, err
	}
	var voters []Voter
	local := false
	for _, member := range members {
		id, address, ok := strings.Cut(member, "=")
		addr, err := netip.ParseAddrPort(address)
		if !ok || !nodeID.MatchString(id) || err != nil || addr.Port() == 0 || addr.Addr().Zone() != "" || addr.Addr().Is4In6() || !(addr.Addr().IsLoopback() || addr.Addr().IsGlobalUnicast()) {
			return nil, fmt.Errorf("invalid raft voter %q", member)
		}
		if addr.Port() == uint16(clientPort) && (strings.EqualFold(host, "localhost") && addr.Addr().IsLoopback() || net.ParseIP(host).IsUnspecified() || net.ParseIP(host).Equal(net.ParseIP(addr.Addr().String()))) {
			return nil, errors.New("listen conflicts with raft member")
		}
		for _, prev := range voters {
			if prev.ID == id || prev.Address == addr.String() {
				return nil, errors.New("duplicate raft ID or address")
			}
		}
		if id == c.BrokerID {
			local = true
			if c.RaftBind != "" {
				bind, err := netip.ParseAddrPort(c.RaftBind)
				if err != nil || bind != addr {
					return nil, errors.New("raft-bind must match local voter address")
				}
			}
		}
		voters = append(voters, Voter{id, addr.String()})
	}
	if !local {
		return nil, errors.New("broker-id missing from raft-members")
	}
	slices.SortFunc(voters, func(a, b Voter) int { return strings.Compare(a.ID, b.ID) })
	if c.Bootstrap && voters[0].ID != c.BrokerID {
		return nil, errors.New("bootstrap requires lexicographically first voter")
	}
	return voters, nil
}

// ClaimDirectory permanently identifies an exclusively owned root. A missing
// marker is accepted for legacy standalone data, but Raft requires an empty root.
func ClaimDirectory(root, identity string) (bool, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return false, err
	}
	path := filepath.Join(root, "fluxmq.mode")
	entries, err := os.ReadDir(root)
	if err != nil {
		return false, err
	}
	fresh := true
	for _, e := range entries {
		if e.Name() == "fluxmq.mode" {
			fresh = false
			continue
		}
		if identity == "standalone" {
			if strings.EqualFold(e.Name(), "raft") || strings.EqualFold(e.Name(), "raft.db") {
				return false, errors.New("consensus data in standalone directory")
			}
		} else if strings.HasPrefix(identity, "snapshots-v1\n") {
			if !snapshotName.MatchString(e.Name()) || !e.Type().IsRegular() {
				return false, fmt.Errorf("unexpected snapshot entry %q", e.Name())
			}
		} else if strings.HasPrefix(identity, "materialized-v1\n") {
			if !strings.HasPrefix(e.Name(), "run-") || !e.IsDir() || e.Type()&os.ModeSymlink != 0 {
				return false, fmt.Errorf("unexpected materialized entry %q", e.Name())
			}
		} else if (e.Name() != "raft" && e.Name() != "materialized") || !e.IsDir() || e.Type()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("unexpected raft root entry %q", e.Name())
		}
	}
	if !fresh {
		info, err := os.Lstat(path)
		if err != nil {
			return false, err
		}
		if strings.HasPrefix(identity, "raft-v3\n") && info.Mode().IsRegular() && info.Size() <= 4096 {
			old, err := os.ReadFile(path)
			if err != nil {
				return false, err
			}
			if strings.HasPrefix(string(old), "raft-v2\n") {
				return false, errors.New("raft-v2 consensus directory is incompatible with raft-v3. Use a fresh cluster root")
			}
		}
		if !info.Mode().IsRegular() || info.Size() != int64(len(identity)) {
			return false, errors.New("incompatible mode or node identity")
		}
		current, err := os.ReadFile(path)
		if err != nil {
			return false, err
		}
		if string(current) != identity {
			return false, errors.New("persisted mode, node ID or membership mismatch")
		}
		return false, nil
	}
	if identity != "standalone" && len(entries) != 0 {
		return false, errors.New("refusing to initialize raft in nonempty directory")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return false, err
	}
	_, err = f.WriteString(identity)
	if err == nil {
		err = f.Sync()
	}
	return true, errors.Join(err, f.Close())
}
