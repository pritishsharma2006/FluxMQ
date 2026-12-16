package protocol

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/iotest"
)

func TestRequestHeaderOnly(t *testing.T) {
	b := golden(t, "0000000f000100010123456789abcdef00ff80")
	src := bytes.NewReader(b)
	r, n, err := testCodec.ReadRequestHeader(src)
	if err != nil || r.Payload != nil || n != 3 || src.Len() != 3 || r.CorrelationID != 0x0123456789abcdef || r.Operation != OpProduce {
		t.Fatal(r, n, err, src.Len())
	}
	b[0] = 255
	src.Reset(b)
	_, n, err = testCodec.ReadRequestHeader(src)
	if !errors.Is(err, ErrFrameTooLarge) || n != 0 || src.Len() != len(b)-4 {
		t.Fatal(n, err, src.Len())
	}
}

func TestTruncation(t *testing.T) {
	for _, response := range []bool{false, true} {
		wire := golden(t, "0000000f000100010123456789abcdef00ff80")
		if response {
			wire = golden(t, "0000001100010002fedcba9876543210000300ff80")
		}
		for cut := 0; cut < len(wire); cut++ {
			src := wire[:cut]
			var n int
			var err, readErr error
			if response {
				_, n, err = testCodec.DecodeResponse(src)
				_, readErr = testCodec.ReadResponse(bytes.NewReader(src))
			} else {
				_, n, err = testCodec.DecodeRequest(src)
				_, readErr = testCodec.ReadRequest(bytes.NewReader(src))
			}
			if n != 0 {
				t.Fatal("consumed truncated frame", n)
			}
			requireError(t, err, ErrIncompleteFrame)
			if cut == 0 {
				if readErr != io.EOF {
					t.Fatalf("clean EOF: %v", readErr)
				}
			} else {
				requireError(t, readErr, io.ErrUnexpectedEOF)
				requireError(t, readErr, ErrIncompleteFrame)
			}
		}
	}
}

func TestSequentialStreams(t *testing.T) {
	c := Codec{100000, 100000}
	req := Request{Version, OpProduce, 33, []byte{255, 0, 5}}
	res := Response{Version, OpProduce, 33, StatusOK, []byte{0, 128}}
	var wire bytes.Buffer
	for range 2 {
		if err := c.WriteRequest(&wire, req); err != nil {
			t.Fatal(err)
		}
		if err := c.WriteResponse(&wire, res); err != nil {
			t.Fatal(err)
		}
	}
	for _, src := range []io.Reader{bytes.NewReader(wire.Bytes()), iotest.OneByteReader(bytes.NewReader(wire.Bytes())), iotest.DataErrReader(bytes.NewReader(wire.Bytes()))} {
		for range 2 {
			r, err := c.ReadRequest(src)
			if err != nil || !reflect.DeepEqual(req, r) {
				t.Fatal(r, err)
			}
			s, err := c.ReadResponse(src)
			if err != nil || !reflect.DeepEqual(res, s) {
				t.Fatal(s, err)
			}
			r.Payload[0]++
			s.Payload[0]++
		}
		if _, err := c.ReadRequest(src); err != io.EOF {
			t.Fatal(err)
		}
	}
	req.Payload = bytes.Repeat([]byte{0, 1, 255}, 30000)
	wire.Reset()
	if err := c.WriteRequest(&wire, req); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteRequest(&wire, Request{Version: Version, Operation: OpFetch}); err != nil {
		t.Fatal(err)
	}
	original := wire.Bytes()
	r, err := c.ReadRequest(&wire)
	original[RequestHeaderSize]++
	if err != nil || !reflect.DeepEqual(req, r) {
		t.Fatal(len(r.Payload), err)
	}
	s, err := c.ReadRequest(&wire)
	if err != nil || s.Operation != OpFetch || len(s.Payload) != 0 || wire.Len() != 0 {
		t.Fatal(s, err)
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write(b []byte) (int, error) { return len(b) - 1, w.err }

func TestTransportErrors(t *testing.T) {
	failure := errors.New("injected transport failure")
	req := Request{Version, OpFetch, 1, []byte{3, 4}}
	res := Response{Version, OpFetch, 1, StatusOK, []byte{1, 2}}
	a, _ := testCodec.EncodeRequest(req)
	b, _ := testCodec.EncodeResponse(res)
	for _, cut := range []int{0, 2, 4, 9, 16, 17} {
		src := io.MultiReader(bytes.NewReader(a[:cut]), iotest.ErrReader(failure))
		_, err := testCodec.ReadRequest(src)
		if err != failure {
			t.Fatal(cut, err)
		}
	}
	for _, cut := range []int{0, 2, 4, 9, 18, 19} {
		src := io.MultiReader(bytes.NewReader(b[:cut]), iotest.ErrReader(failure))
		_, err := testCodec.ReadResponse(src)
		if err != failure {
			t.Fatal(cut, err)
		}
	}
	for _, injected := range []error{nil, failure} {
		want := injected
		if want == nil {
			want = io.ErrShortWrite
		}
		requireError(t, testCodec.WriteRequest(failingWriter{injected}, req), want)
		requireError(t, testCodec.WriteResponse(failingWriter{injected}, res), want)
	}
	var dst bytes.Buffer
	requireError(t, (Codec{}).WriteRequest(&dst, req), ErrFrameTooLarge)
	requireError(t, (Codec{}).WriteResponse(&dst, res), ErrFrameTooLarge)
	if dst.Len() != 0 {
		t.Fatal("wrote invalid frames")
	}
}
