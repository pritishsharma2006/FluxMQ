package protocol

import (
	"bytes"
	"testing"
)

// Each mutation exercises every operation decoder, including result payloads.
func FuzzPayloads(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 'a', 0, 1})
	p, _ := EncodeProduce(Produce{"abc", AutoPartition, nil, []byte("hello")})
	f.Add(p)
	q, _ := EncodeFetch(Fetch{"x", 0, 42, 10, 800})
	f.Add(q)
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 4096 {
			return
		}
		check := func(x []byte, err error) {
			if err != nil || !bytes.Equal(b, x) {
				t.Fatal("noncanonical round trip", err)
			}
		}
		if v, e := DecodeCreate(b); e == nil {
			check(EncodeCreate(v))
		}
		if v, e := DecodeProduce(b); e == nil {
			check(EncodeProduce(v))
		}
		if v, e := DecodeFetch(b); e == nil {
			check(EncodeFetch(v))
		}
		if DecodeEmpty(b) == nil {
			check(nil, nil)
		}
		out := make([]byte, len(b))
		if v, e := DecodeList(b); e == nil {
			check(out, PutList(out, v))
		}
		if id, off, e := DecodeProduceResult(b); e == nil {
			check(out, PutProduceResult(out, id, off))
		}
		if next, v, e := DecodeFetchResult(b); e == nil {
			check(out, PutFetch(out, next, v))
		}
	})
}
