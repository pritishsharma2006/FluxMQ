package command

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

var fixtures = []struct {
	cmd  Command
	wire string
}{
	{ReadFence{}, "00010004"},
	{CreateTopic{"a", 2}, "0001000101610002"},
	{Produce{"a", AutoPartition, -2, nil, []byte{0, 255}}, "00010002fffffffffffffffe0161ffffffffffff0000000200ff"},
	{Produce{"a", 0, math.MinInt64, []byte{}, []byte{}}, "000100028000000000000000016100000000000000000000"},
	{CommitOffset{"A", "a", 1, math.MaxUint64}, "00010003014101610001ffffffffffffffff"},
}

func TestCommandGolden(t *testing.T) {
	c := Codec{2, 3}
	for _, tc := range fixtures {
		want, err := hex.DecodeString(tc.wire)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			b, err := c.Encode(tc.cmd)
			if err != nil || !bytes.Equal(b, want) {
				t.Fatalf("%T %x %v", tc.cmd, b, err)
			}
			got, err := c.Decode(want)
			if err != nil || !reflect.DeepEqual(got, tc.cmd) {
				t.Fatal(got, err)
			}
		}
		for i := range len(want) {
			if _, err := c.Decode(want[:i]); err == nil {
				t.Fatalf("%T truncated at %d", tc.cmd, i)
			}
		}
		if _, err := c.Decode(append(want, 0)); err == nil {
			t.Fatal("accepted trailing byte")
		}
	}
}

func TestCommandBounds(t *testing.T) {
	c := Codec{2, 3}
	v := Produce{strings.Repeat("a", 64), 63, math.MaxInt64, []byte{1, 2}, []byte{3, 4, 5}}
	b, err := c.Encode(v)
	if err != nil || len(b) != 92 {
		t.Fatal(len(b), err)
	}
	v.Key[0] = 9
	v.Value[0] = 9
	decoded, err := c.Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	p := decoded.(Produce)
	if p.Key[0] != 1 || p.Value[0] != 3 || cap(p.Key) != 2 || cap(p.Value) != 3 || p.TimestampMS != math.MaxInt64 {
		t.Fatal(p)
	}
	b[len(b)-1] = 7
	if p.Value[2] != 7 {
		t.Fatal("expected borrowed bytes")
	}
	for _, i := range []int{0, 2, 12, 77, 79, 83} {
		bad := bytes.Clone(b)
		bad[i] = 255
		if _, err := c.Decode(bad); err == nil {
			t.Fatal(i)
		}
	}
	for _, limit := range []Codec{{1, 3}, {2, 2}} {
		if _, err := limit.Decode(b); !errors.Is(err, ErrTooLarge) {
			t.Fatal(err)
		}
		if _, err := limit.Encode(v); !errors.Is(err, ErrTooLarge) {
			t.Fatal(err)
		}
	}
	for _, cmd := range []Command{nil, CreateTopic{"x", 65}, Produce{Topic: "x", Partition: 64}, CommitOffset{"!", "a", 1, 0}} {
		if _, err := c.Encode(cmd); err == nil {
			t.Fatal(cmd)
		}
	}
	for _, wire := range []string{"0001000100610002", "0001000301410161ffff0000000000000000", "00010002000000000000000001610000fffffffeffffffff"} {
		b, _ := hex.DecodeString(wire)
		if _, err := c.Decode(b); err == nil {
			t.Fatal(wire)
		}
	}
}

func FuzzDecodeCommand(f *testing.F) {
	for _, tc := range fixtures {
		b, _ := hex.DecodeString(tc.wire)
		f.Add(b)
	}
	c := Codec{64 << 10, 1 << 20}
	seed, err := c.Encode(Produce{Topic: "large", Value: make([]byte, 65537)})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Fuzz(func(t *testing.T, b []byte) {
		cmd, err := c.Decode(b)
		if err != nil {
			return
		}
		out, err := c.Encode(cmd)
		if err != nil || !bytes.Equal(out, b) || len(out) != cap(out) || uint64(len(out)) > c.MaxEncodedSize() {
			t.Fatal("noncanonical command", err)
		}
	})
}
