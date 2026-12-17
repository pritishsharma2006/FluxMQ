package protocol

import (
	"bytes"
	"math"
	"strings"
	"testing"
)

func TestOffsetGolden(t *testing.T) {
	key := OffsetKey{"A.b", "x", 2}
	const next = 0x0102030405060708
	get, err := EncodeGetCommittedOffset(key)
	requireError(t, err, nil)
	commit, err := EncodeCommitOffset(key, next)
	requireError(t, err, nil)
	result := make([]byte, 9)
	requireError(t, PutOffsetResult(result, next, true), nil)
	for _, tc := range []struct {
		op          Operation
		req, res    []byte
		wire, reply string
	}{
		{OpCommitOffset, commit, nil, "0000001c00010005000000000000000103412e62017800020102030405060708", "0000000e0001000500000000000000010000"},
		{OpGetCommittedOffset, get, result, "0000001400010006000000000000000103412e6201780002", "000000170001000600000000000000010000010102030405060708"},
	} {
		b, err := testCodec.EncodeRequest(Request{Version, tc.op, 1, tc.req})
		requireError(t, err, nil)
		if !bytes.Equal(b, golden(t, tc.wire)) {
			t.Fatalf("%x", b)
		}
		b, err = testCodec.EncodeResponse(Response{Version, tc.op, 1, StatusOK, tc.res})
		requireError(t, err, nil)
		if !bytes.Equal(b, golden(t, tc.reply)) {
			t.Fatalf("%x", b)
		}
	}
	for _, b := range [][]byte{get, commit, result} {
		for i := 0; i <= len(b); i++ {
			bad := b[:i]
			if i == len(b) {
				bad = append(bytes.Clone(b), 0)
			}
			switch len(b) {
			case len(get):
				_, err = DecodeGetCommittedOffset(bad)
			case len(commit):
				_, _, err = DecodeCommitOffset(bad)
			default:
				_, _, err = DecodeOffsetResult(bad)
			}
			requireError(t, err, ErrPayload)
		}
	}
}

func TestOffsetLimits(t *testing.T) {
	key := OffsetKey{strings.Repeat("A", 64), strings.Repeat("a", 64), 63}
	b, err := EncodeCommitOffset(key, math.MaxUint64)
	requireError(t, err, nil)
	got, n, err := DecodeCommitOffset(b)
	if err != nil || got != key || n != math.MaxUint64 || len(b) != 140 {
		t.Fatal(got, n, err)
	}
	for _, id := range []string{"", "_a", "/", "a:b", "a b", "é", "x\n", strings.Repeat("a", 65)} {
		_, err := EncodeCommitOffset(OffsetKey{id, "x", 0}, 1)
		requireError(t, err, ErrPayload)
	}
	for _, i := range []int{0, 1, 65, 66} {
		bad := bytes.Clone(b)
		bad[i] = 255
		_, _, err := DecodeCommitOffset(bad)
		requireError(t, err, ErrPayload)
	}
	for _, bad := range []string{"020000000000000000", "000000000000000001"} {
		_, _, err := DecodeOffsetResult(golden(t, bad))
		requireError(t, err, ErrPayload)
	}
}

func FuzzOffsetPayloads(f *testing.F) {
	f.Add([]byte{1, 'x', 1, 'y', 0, 0})
	f.Add([]byte{1, 'x', 1, 'y', 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})
	f.Add(make([]byte, 9))
	f.Fuzz(func(t *testing.T, b []byte) {
		check := func(out []byte, err error) {
			if err != nil || !bytes.Equal(out, b) {
				t.Fatal("noncanonical offset", err)
			}
		}
		if k, err := DecodeGetCommittedOffset(b); err == nil && k.Partition < MaxPartitions {
			check(EncodeGetCommittedOffset(k))
		}
		if k, n, err := DecodeCommitOffset(b); err == nil && k.Partition < MaxPartitions {
			check(EncodeCommitOffset(k, n))
		}
		if n, ok, err := DecodeOffsetResult(b); err == nil {
			out := make([]byte, 9)
			check(out, PutOffsetResult(out, n, ok))
		}
	})
}
