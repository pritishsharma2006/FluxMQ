package client

import (
	"bytes"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

func FuzzFetchResult(f *testing.F) {
	f.Add([]byte{})
	f.Add(make([]byte, 10))
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255, 0, 0, 0, 1, 42})
	cfg := DefaultConfig()
	cfg.MaxResponseSize = 4096
	cfg.MaxKeySize, cfg.MaxValueSize = 64, 256
	req := FetchRequest{Topic: "a", MaxRecords: 16, MaxBytes: 4096}
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 4096-protocol.ResponseHeaderSize {
			return
		}
		result, err := decodeFetch(cfg, req, b)
		if err != nil {
			if result.Records != nil || result.NextOffset != 0 {
				t.Fatal("partial result")
			}
			return
		}
		if len(result.Records) > 16 || result.NextOffset != uint64(len(result.Records)) {
			t.Fatal("invalid range")
		}
		messages := make([]protocol.Message, len(result.Records))
		for i, r := range result.Records {
			if r.Offset != uint64(i) || len(r.Key) > 64 || len(r.Value) > 256 {
				t.Fatal("invalid record")
			}
			messages[i] = protocol.Message(r)
		}
		out := make([]byte, len(b))
		if err := protocol.PutFetch(out, result.NextOffset, messages); err != nil || !bytes.Equal(out, b) {
			t.Fatal("round trip failed")
		}
	})
}
