package config

import "testing"

func TestRaftFlags(t *testing.T) {
	const members = "b=127.0.0.1:9002,a=127.0.0.1:9001,c=[::1]:9003"
	cfg, err := parse("-mode=raft", "-broker-id=a", "-raft-members="+members, "-raft-bind=127.0.0.1:9001", "-bootstrap")
	if err != nil {
		t.Fatal(err)
	}
	voters, err := cfg.Voters()
	if err != nil || len(voters) != 3 || voters[0].ID != "a" {
		t.Fatal(voters, err)
	}
	for _, args := range [][]string{
		{"-mode=unknown"}, {"-mode="}, {"-bootstrap"}, {"-raft-members=" + members}, {"-mode=raft"},
		{"-mode=raft", "-broker-id=d", "-raft-members=" + members},
		{"-mode=raft", "-broker-id=b", "-raft-members=" + members, "-bootstrap"},
		{"-mode=raft", "-broker-id=a", "-raft-members=" + members, "-raft-bind=127.0.0.1:9002"},
		{"-mode=raft", "-broker-id=a", "-raft-members=" + members, "-listen=localhost:9001"},
		{"-mode=raft", "-broker-id=b", "-raft-members=" + members, "-listen=0.0.0.0:9002"},
	} {
		if _, err := parse(args...); err == nil {
			t.Fatal(args)
		}
	}
	for _, bad := range []string{"-trailing-logs=0", "-trailing-logs=8192", "-snapshot-threshold=1", "-snapshot-threshold=1073741825", "-snapshot-interval=999ms", "-snapshot-interval=25h"} {
		if _, err := parse("-mode=raft", "-broker-id=a", "-raft-members="+members, bad); err == nil {
			t.Fatal(bad)
		}
	}
	for _, invalid := range []string{
		"", "a=127.0.0.1:9001,b=127.0.0.1:9002", members + ",d=127.0.0.1:9004",
		"a=127.0.0.1:9001,a=127.0.0.1:9002,b=127.0.0.1:9003",
		"a=127.0.0.1:9001,b=127.0.0.1:9001,c=127.0.0.1:9003",
		"a=127.0.0.1:9001,b=127.0.0.1:0,c=127.0.0.1:9003",
		"a=127.0.0.1:9001,b=127.0.0.1:65536,c=127.0.0.1:9003",
		"a=127.0.0.1:9001,b=0.0.0.0:9002,c=127.0.0.1:9003",
		"a=127.0.0.1:9001,b=host:9002,c=127.0.0.1:9003",
		"a=127.0.0.1:9001,=127.0.0.1:9002,c=127.0.0.1:9003",
	} {
		cfg.RaftMembers = invalid
		if err := cfg.Validate(); err == nil {
			t.Fatal(invalid)
		}
	}
}
