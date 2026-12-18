package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"math"
	"reflect"
	"testing"
)

var testCodec = Codec{MaxRequestSize: 64, MaxResponseSize: 80}

func golden(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func requireError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestGoldenAndOwnership(t *testing.T) {
	// Independently specified bodies are 12+3 and 14+3 bytes respectively.
	a := golden(t, "0000000f000100010123456789abcdef00ff80")
	b := golden(t, "0000001100010002fedcba9876543210000300ff80")
	req := Request{Version, OpProduce, 0x0123456789abcdef, []byte{0, 255, 128}}
	res := Response{Version, OpFetch, 0xfedcba9876543210, StatusInvalidPartition, []byte{0, 255, 128}}
	for range 2 {
		x, err := testCodec.EncodeRequest(req)
		if err != nil || !bytes.Equal(x, a) {
			t.Fatalf("request %x %v", x, err)
		}
		y, err := testCodec.EncodeResponse(res)
		if err != nil || !bytes.Equal(y, b) {
			t.Fatalf("response %x %v", y, err)
		}
		x[16]++
		y[18]++
		if req.Payload[0] != 0 || res.Payload[0] != 0 {
			t.Fatal("encoded bytes alias input")
		}
	}
	src := bytes.Join([][]byte{a, b, a}, nil)
	r, n, err := testCodec.DecodeRequest(src)
	if err != nil || n != len(a) || !reflect.DeepEqual(r, req) {
		t.Fatal(r, n, err)
	}
	s, m, err := testCodec.DecodeResponse(src[n:])
	if err != nil || m != len(b) || !reflect.DeepEqual(s, res) {
		t.Fatal(s, m, err)
	}
	r.Payload = append(r.Payload, 1)
	s.Payload = append(s.Payload, 2)
	if !bytes.Equal(src[n:n+m], b) || !bytes.Equal(src[n+m:], a) {
		t.Fatal("append overwrote next frame")
	}
	src[16]++
	src[n+18]++
	if r.Payload[0] != 0 || s.Payload[0] != 0 {
		t.Fatal("appended payloads were not isolated")
	}
	r, _, _ = testCodec.DecodeRequest(src)
	s, _, _ = testCodec.DecodeResponse(src[n:])
	src[16]++
	src[n+18]++
	if r.Payload[0] != 2 || s.Payload[0] != 2 {
		t.Fatal("decoded slices should borrow source")
	}
}

func TestEmptyAndCodes(t *testing.T) {
	for _, op := range []Operation{OpProduce, OpFetch, OpCreateTopic, OpListTopics, OpCommitOffset, OpGetCommittedOffset} {
		for _, payload := range [][]byte{nil, {}, {0, 1, 255}} {
			req := Request{Version, op, 0, payload}
			b, err := testCodec.EncodeRequest(req)
			if err != nil {
				t.Fatal(err)
			}
			r, n, err := testCodec.DecodeRequest(b)
			if err != nil || n != 16+len(payload) || r.Version != 1 || r.Operation != op || r.CorrelationID != 0 || !bytes.Equal(r.Payload, payload) {
				t.Fatal(r, n, err)
			}
			for status := StatusOK; status <= StatusConsensusUncertain; status++ {
				res := Response{Version, op, math.MaxUint64, status, payload}
				b, err := testCodec.EncodeResponse(res)
				if err != nil {
					t.Fatal(err)
				}
				s, n, err := testCodec.DecodeResponse(b)
				if err != nil || n != 18+len(payload) || s.Version != 1 || s.Operation != op || s.CorrelationID != math.MaxUint64 || s.Status != status || !bytes.Equal(s.Payload, payload) {
					t.Fatal(s, n, err)
				}
			}
		}
	}
}

func TestLimits(t *testing.T) {
	cfg := config.RegisterFlags(flag.NewFlagSet("protocol", flag.ContinueOnError))
	c := Codec{cfg.MaxRequestSize, cfg.MaxResponseSize}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, limits := range []Codec{c, {16, 18}, {19, 43}, {60, 20}} {
		req := Request{Version, OpFetch, 1, make([]byte, limits.MaxRequestSize-16)}
		res := Response{Version, OpFetch, 1, StatusOK, make([]byte, limits.MaxResponseSize-18)}
		a, err := limits.EncodeRequest(req)
		if err != nil {
			t.Fatal(err)
		}
		b, err := limits.EncodeResponse(res)
		if err != nil {
			t.Fatal(err)
		}
		if _, n, err := limits.DecodeRequest(a); err != nil || int64(n) != limits.MaxRequestSize {
			t.Fatal(n, err)
		}
		if _, n, err := limits.DecodeResponse(b); err != nil || int64(n) != limits.MaxResponseSize {
			t.Fatal(n, err)
		}
		req.Payload = append(req.Payload, 0)
		res.Payload = append(res.Payload, 0)
		_, err = limits.EncodeRequest(req)
		requireError(t, err, ErrFrameTooLarge)
		_, err = limits.EncodeResponse(res)
		requireError(t, err, ErrFrameTooLarge)
		_, _, err = (Codec{limits.MaxRequestSize - 1, limits.MaxResponseSize}).DecodeRequest(a)
		requireError(t, err, ErrFrameTooLarge)
		_, _, err = (Codec{limits.MaxRequestSize, limits.MaxResponseSize - 1}).DecodeResponse(b)
		requireError(t, err, ErrFrameTooLarge)
	}
}

func TestBadLengths(t *testing.T) {
	for _, tc := range []struct {
		body              uint32
		request, response error
	}{
		{0, ErrInvalidLength, ErrInvalidLength}, {11, ErrInvalidLength, ErrInvalidLength},
		{12, ErrIncompleteFrame, ErrInvalidLength}, {13, ErrIncompleteFrame, ErrInvalidLength},
		{14, ErrIncompleteFrame, ErrIncompleteFrame}, {61, ErrFrameTooLarge, ErrIncompleteFrame},
		{77, ErrFrameTooLarge, ErrFrameTooLarge}, {math.MaxUint32, ErrFrameTooLarge, ErrFrameTooLarge},
	} {
		prefix := binary.BigEndian.AppendUint32(nil, tc.body)
		_, n, err := testCodec.DecodeRequest(prefix)
		requireError(t, err, tc.request)
		_, m, err := testCodec.DecodeResponse(prefix)
		requireError(t, err, tc.response)
		if n != 0 || m != 0 {
			t.Fatal(n, m)
		}
		_, err = testCodec.ReadRequest(bytes.NewReader(prefix))
		requireError(t, err, tc.request)
		_, err = testCodec.ReadResponse(bytes.NewReader(prefix))
		requireError(t, err, tc.response)
	}
	c := Codec{math.MaxInt64, math.MaxInt64}
	for _, body := range []uint32{math.MaxUint32 - 3, math.MaxUint32} {
		b := binary.BigEndian.AppendUint32(nil, body)
		_, _, err := c.DecodeRequest(b)
		requireError(t, err, ErrFrameTooLarge)
		_, _, err = c.DecodeResponse(b)
		requireError(t, err, ErrFrameTooLarge)
	}
	// Maximum legal total length with no payload must not force a 4 GiB allocation.
	b := golden(t, "fffffffb0001000100000000000000000000")
	want := ErrIncompleteFrame
	if math.MaxInt < math.MaxUint32 {
		want = ErrFrameTooLarge
	}
	_, err := c.ReadRequest(bytes.NewReader(b))
	requireError(t, err, want)
	_, err = c.ReadResponse(bytes.NewReader(b))
	requireError(t, err, want)
}

func TestInvalidFields(t *testing.T) {
	for _, tc := range []struct {
		offset int
		value  uint16
		want   error
	}{
		{4, 0, ErrUnsupportedVersion}, {4, 2, ErrUnsupportedVersion}, {6, 0, ErrInvalidOperation}, {6, 65535, ErrInvalidOperation}, {16, 15, ErrInvalidStatus}, {16, 65535, ErrInvalidStatus},
	} {
		a := golden(t, "0000000c000100010000000000000000")
		b := golden(t, "0000000e0001000100000000000000000000")
		req := Request{Version: Version, Operation: OpProduce}
		res := Response{Version: Version, Operation: OpProduce}
		switch tc.offset {
		case 4:
			req.Version = tc.value
			res.Version = tc.value
		case 6:
			req.Operation = Operation(tc.value)
			res.Operation = Operation(tc.value)
		case 16:
			res.Status = Status(tc.value)
		}
		if tc.offset != 16 {
			binary.BigEndian.PutUint16(a[tc.offset:], tc.value)
			_, _, err := testCodec.DecodeRequest(a)
			requireError(t, err, tc.want)
			_, err = testCodec.ReadRequest(bytes.NewReader(a))
			requireError(t, err, tc.want)
			_, err = testCodec.EncodeRequest(req)
			requireError(t, err, tc.want)
		}
		binary.BigEndian.PutUint16(b[tc.offset:], tc.value)
		_, _, err := testCodec.DecodeResponse(b)
		requireError(t, err, tc.want)
		_, err = testCodec.ReadResponse(bytes.NewReader(b))
		requireError(t, err, tc.want)
		_, err = testCodec.EncodeResponse(res)
		requireError(t, err, tc.want)
	}
}
