package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"testing"
)

var testCodec = Codec{MaxKeySize: 64 << 10, MaxValueSize: 1 << 20}

// Independent fixtures: CRCs computed bit by bit with reflected polynomial
// 0x82f63b78 and initial/final XOR 0xffffffff, without the production codec.
var golden = []struct {
	name   string
	record Record
	hex    string
}{
	{"absent key", Record{},
		"0000001e 8eef10ec 0100 0000000000000000 0000000000000000 ffffffff 00000000"},
	{"empty key", Record{Key: []byte{}, Value: []byte{}},
		"0000001e fd385d99 0100 0000000000000000 0000000000000000 00000000 00000000"},
	{"binary", Record{Offset: 0x0102030405060708, TimestampMS: -2, Key: []byte{0, 255}, Value: []byte{128, 65, 0}},
		"00000023 8e9fc24e 0100 0102030405060708 fffffffffffffffe 00000002 00000003 00ff 804100"},
}

func fixture(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func checkDecode(t *testing.T, b []byte, want Record) {
	t.Helper()
	got, n, err := testCodec.Decode(b)
	if err != nil || n != len(b) {
		t.Fatalf("consumed %d of %d bytes: %v", n, len(b), err)
	}
	if got.Offset != want.Offset || got.TimestampMS != want.TimestampMS ||
		(got.Key == nil) != (want.Key == nil) || !bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) {
		t.Fatal("decoded offset, timestamp, key presence or content differs")
	}
}

func TestGoldenRecords(t *testing.T) {
	for _, tc := range golden {
		t.Run(tc.name, func(t *testing.T) {
			want := fixture(t, tc.hex)
			checkDecode(t, want, tc.record)
			for range 2 {
				got, err := testCodec.Encode(tc.record)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("encode: %x, %v; want %x", got, err, want)
				}
			}
		})
	}
}

func TestRoundTrip(t *testing.T) {
	for _, r := range []Record{
		{Offset: math.MaxUint64, TimestampMS: math.MinInt64, Value: []byte("unkeyed")},
		{TimestampMS: math.MaxInt64, Key: []byte("key")},
		{Key: bytes.Repeat([]byte{0xff}, 64<<10), Value: bytes.Repeat([]byte{0x80}, 1<<20)},
	} {
		b, err := testCodec.Encode(r)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) != 34+len(r.Key)+len(r.Value) {
			t.Fatalf("unexpected encoded length %d", len(b))
		}
		checkDecode(t, b, r)
	}
}

func TestRecordBoundariesAndOwnership(t *testing.T) {
	key, value := []byte("k"), []byte("v")
	first, err := testCodec.Encode(Record{Key: key, Value: value})
	if err != nil {
		t.Fatal(err)
	}
	key[0], value[0] = 'a', 'b'
	second := fixture(t, golden[2].hex)
	src := append(first, second...)
	r, n, err := testCodec.Decode(src)
	if err != nil || n != len(first) || string(r.Key) != "k" || string(r.Value) != "v" {
		t.Fatalf("first record: %+v, consumed %d, err %v", r, n, err)
	}
	if cap(r.Key) != 1 || cap(r.Value) != 1 || &r.Key[0] != &src[34] || &r.Value[0] != &src[35] {
		t.Fatal("expected capacity-limited views into the input")
	}
	before := bytes.Clone(src)
	r.Key = append(r.Key, 'x')
	r.Value = append(r.Value, 'y')
	if !bytes.Equal(src, before) {
		t.Fatal("appending to decoded fields modified the source records")
	}
	checkDecode(t, src[n:], golden[2].record)
}

func requireError(t *testing.T, c Codec, b []byte, want error) {
	t.Helper()
	_, n, err := c.Decode(b)
	if n != 0 || !errors.Is(err, want) {
		t.Fatalf("input length %d: consumed %d, err %v; want zero and %v", len(b), n, err, want)
	}
}

func TestTruncatedRecord(t *testing.T) {
	for _, tc := range golden {
		b := fixture(t, tc.hex)
		for i := range b {
			requireError(t, testCodec, b[:i], ErrIncompleteRecord)
		}
	}
}

func TestMalformedRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		pos    int
		length uint32
		want   error
	}{
		{"zero length", 0, 0, ErrCorruptRecord},
		{"short header", 0, 29, ErrCorruptRecord},
		{"shorter than fields", 0, 34, ErrCorruptRecord},
		{"longer than fields", 0, 36, ErrCorruptRecord},
		{"huge prefix", 0, math.MaxUint32, ErrRecordTooLarge},
		{"huge key", 26, math.MaxUint32 - 1, ErrCorruptRecord},
		{"huge value", 30, math.MaxUint32, ErrCorruptRecord},
		{"missing key", 26, math.MaxUint32, ErrCorruptRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := fixture(t, golden[2].hex)
			binary.BigEndian.PutUint32(b[tc.pos:], tc.length)
			requireError(t, testCodec, b, tc.want)
		})
	}
	b := fixture(t, golden[2].hex)
	b[8] = 2
	requireError(t, testCodec, b, ErrUnsupportedVersion)
	b[8], b[9] = 1, 1
	requireError(t, testCodec, b, ErrCorruptRecord)
}

func TestChecksum(t *testing.T) {
	b := fixture(t, golden[2].hex)
	for _, i := range []int{4, 7, 10, 17, 18, 25, 34, 35, 36, len(b) - 1} {
		b[i] ^= 1
		requireError(t, testCodec, b, ErrCorruptRecord)
		b[i] ^= 1
	}
}

func TestSizeLimits(t *testing.T) {
	b := fixture(t, golden[2].hex)
	for _, c := range []Codec{
		{MaxKeySize: 1, MaxValueSize: 4},
		{MaxKeySize: 3, MaxValueSize: 2},
		{MaxKeySize: 2, MaxValueSize: 2},
	} {
		if _, err := c.Encode(golden[2].record); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("limits %+v: got %v", c, err)
		}
		requireError(t, c, b, ErrRecordTooLarge)
	}
}

func TestLengthBoundaries(t *testing.T) {
	c := Codec{MaxKeySize: math.MaxUint32, MaxValueSize: math.MaxUint32}
	const maxPayload = math.MaxUint32 - 30
	// Test both the platform int bound and the prefix bound without allocating.
	maxKey := min(uint64(maxPayload), uint64(math.MaxInt)-RecordOverhead)
	n, err := c.encodedSize(maxKey, 0)
	if err != nil || uint64(n) != maxKey+RecordOverhead || maxKey >= absentKey {
		t.Fatalf("maximum present key %d: size %d, err %v", maxKey, n, err)
	}
	for _, k := range []uint64{maxKey + 1, absentKey, math.MaxUint64} {
		if _, err := c.encodedSize(k, 0); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("key length %d: got %v", k, err)
		}
	}
	// A plausible maximum-size declaration with no payload must not allocate it.
	b := fixture(t, golden[0].hex)
	binary.BigEndian.PutUint32(b[:4], math.MaxUint32)
	binary.BigEndian.PutUint32(b[30:], maxPayload)
	if math.MaxInt > math.MaxUint32 {
		requireError(t, c, b, ErrIncompleteRecord)
	} else {
		requireError(t, c, b, ErrRecordTooLarge)
	}
}

func FuzzDecodeRecord(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{255, 255, 255, 255})
	for _, tc := range golden {
		b := fixture(f, tc.hex)
		f.Add(b)
		f.Add(b[:len(b)-1])
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		r, n, err := testCodec.Decode(b)
		if err != nil {
			if n != 0 {
				t.Fatalf("consumed %d bytes on failure", n)
			}
			return
		}
		if n < RecordOverhead || n > len(b) {
			t.Fatalf("invalid consumed size %d for %d bytes", n, len(b))
		}
		encoded, err := testCodec.Encode(r)
		if err != nil || !bytes.Equal(encoded, b[:n]) {
			t.Fatalf("successful decode did not reproduce input: %v", err)
		}
	})
}
