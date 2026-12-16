package protocol

import (
	"bytes"
	"testing"
)

func FuzzDecodeRequest(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0, 0, 0, 13, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 42, 255})
	c := Codec{MaxRequestSize: 4096}
	f.Fuzz(func(t *testing.T, b []byte) {
		r, n, err := c.DecodeRequest(b)
		stream, readErr := c.ReadRequest(bytes.NewReader(b))
		if (err == nil) != (readErr == nil) {
			t.Fatalf("slice %v, stream %v", err, readErr)
		}
		if err != nil {
			if n != 0 {
				t.Fatal("consumed invalid request")
			}
			return
		}
		if n < RequestHeaderSize || n > 4096 || n > len(b) {
			t.Fatalf("consumed %d", n)
		}
		for _, v := range []Request{r, stream} {
			out, err := c.EncodeRequest(v)
			if err != nil || !bytes.Equal(out, b[:n]) {
				t.Fatal("request changed")
			}
		}
	})
}

func FuzzDecodeResponse(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0, 0, 0, 15, 0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 42, 0, 3, 255})
	c := Codec{MaxResponseSize: 4096}
	f.Fuzz(func(t *testing.T, b []byte) {
		r, n, err := c.DecodeResponse(b)
		stream, readErr := c.ReadResponse(bytes.NewReader(b))
		if (err == nil) != (readErr == nil) {
			t.Fatalf("slice %v, stream %v", err, readErr)
		}
		if err != nil {
			if n != 0 {
				t.Fatal("consumed invalid response")
			}
			return
		}
		if n < ResponseHeaderSize || n > 4096 || n > len(b) {
			t.Fatalf("consumed %d", n)
		}
		for _, v := range []Response{r, stream} {
			out, err := c.EncodeResponse(v)
			if err != nil || !bytes.Equal(out, b[:n]) {
				t.Fatal("response changed")
			}
		}
	})
}
