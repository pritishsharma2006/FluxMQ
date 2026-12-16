package protocol

import (
	"bytes"
	"math"
	"reflect"
	"testing"
)

func TestPayloadGolden(t *testing.T) {
	topic := TopicInfo{"ab", 2}
	produce := Produce{"ab", AutoPartition, nil, []byte{0, 255}}
	fetch := Fetch{"ab", 1, 7, 2, 100}
	records := []Message{{7, -2, []byte{}, []byte{0, 255}}}
	cases := []struct {
		name, hex string
		encode    func() ([]byte, error)
		decode    func([]byte) error
	}{
		{"create", "0261620002", func() ([]byte, error) { return EncodeCreate(topic) }, func(b []byte) error {
			v, e := DecodeCreate(b)
			if e == nil && v != topic {
				t.Fatal(v)
			}
			return e
		}},
		{"list", "00010261620002", func() ([]byte, error) { b := make([]byte, 7); return b, PutList(b, []TopicInfo{topic}) }, func(b []byte) error {
			v, e := DecodeList(b)
			if e == nil && !reflect.DeepEqual(v, []TopicInfo{topic}) {
				t.Fatal(v)
			}
			return e
		}},
		{"produce", "026162ffffffffffff0000000200ff", func() ([]byte, error) { return EncodeProduce(produce) }, func(b []byte) error {
			v, e := DecodeProduce(b)
			if e == nil && !reflect.DeepEqual(v, produce) {
				t.Fatal(v)
			}
			return e
		}},
		{"ack", "00010000000000000007", func() ([]byte, error) { b := make([]byte, 10); return b, PutProduceResult(b, 1, 7) }, func(b []byte) error {
			id, off, e := DecodeProduceResult(b)
			if e == nil && (id != 1 || off != 7) {
				t.Fatal(id, off)
			}
			return e
		}},
		{"fetch", "02616200010000000000000007000200000064", func() ([]byte, error) { return EncodeFetch(fetch) }, func(b []byte) error {
			v, e := DecodeFetch(b)
			if e == nil && v != fetch {
				t.Fatal(v)
			}
			return e
		}},
		{"messages", "00000000000000080001" + "0000000000000007fffffffffffffffe000000000000000200ff", func() ([]byte, error) {
			b := make([]byte, 36)
			return b, PutFetch(b, 8, records)
		}, func(b []byte) error {
			next, v, e := DecodeFetchResult(b)
			if e == nil && (next != 8 || !reflect.DeepEqual(v, records)) {
				t.Fatal(next, v)
			}
			return e
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := golden(t, tc.hex)
			got, err := tc.encode()
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%x, %v", got, err)
			}
			if err := tc.decode(want); err != nil {
				t.Fatal(err)
			}
			for i := range want {
				requireError(t, tc.decode(want[:i]), ErrPayload)
			}
			requireError(t, tc.decode(append(want, 0)), ErrPayload)
		})
	}
}

func TestPayloadBounds(t *testing.T) {
	for _, key := range [][]byte{nil, {}, {0, 255, 128}} {
		b, err := EncodeProduce(Produce{"a", 1, key, nil})
		if err != nil {
			t.Fatal(err)
		}
		p, err := DecodeProduce(b)
		if err != nil || !reflect.DeepEqual(key, p.Key) || len(p.Value) != 0 || cap(p.Key) != len(key) {
			t.Fatal(p, err)
		}
	}
	for _, s := range []string{"ff", "01610000fffffffeffffffff", "01610000ffffffffffffffff", "016100000000000000000001"} {
		_, err := DecodeProduce(golden(t, s))
		requireError(t, err, ErrPayload)
	}
	for _, s := range []string{"01610000", "01610041", "012e0001", "03636f6e0001"} {
		_, err := DecodeCreate(golden(t, s))
		requireError(t, err, ErrPayload)
	}
	for _, s := range []string{"ffff", "00020162000101610001", "00020161000101610001"} {
		_, err := DecodeList(golden(t, s))
		requireError(t, err, ErrPayload)
	}
	for _, s := range []string{"ffffffffffffffffffff", "00000000000000000001", "0000000000000001000100000000000000000000000000000000fffffffeffffffff"} {
		_, _, err := DecodeFetchResult(golden(t, s))
		requireError(t, err, ErrPayload)
	}
	f := Fetch{"a", 0, math.MaxUint64, MaxFetchRecords, math.MaxUint32}
	b, err := EncodeFetch(f)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeFetch(b); err != nil || got != f {
		t.Fatal(got, err)
	}
	for _, n := range []uint16{0, MaxFetchRecords + 1, math.MaxUint16} {
		be.PutUint16(b[12:], n)
		_, err := DecodeFetch(b)
		requireError(t, err, ErrPayload)
	}
	be.PutUint16(b[12:], 1)
	be.PutUint32(b[14:], 0)
	_, err = DecodeFetch(b)
	requireError(t, err, ErrPayload)
	requireError(t, DecodeEmpty([]byte{0}), ErrPayload)
	requireError(t, PutProduceResult(make([]byte, 10), 0, math.MaxUint64), ErrPayload)
	requireError(t, PutFetch(make([]byte, 10), 0, []Message{{Offset: math.MaxUint64}}), ErrPayload)
}
