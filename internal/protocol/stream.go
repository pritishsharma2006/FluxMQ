package protocol

import (
	"errors"
	"io"
	"slices"
)

// ReadRequest and ReadResponse return one frame with caller-owned payload.
// io.EOF means no new frame started. Mid-frame EOF matches both
// ErrIncompleteFrame and io.ErrUnexpectedEOF. Other I/O failures propagate.
// A rejected frame may leave unread bytes. A future server should close the
// connection on framing failure instead of guessing the next boundary.
func (c Codec) ReadRequest(src io.Reader) (Request, error) {
	r, _, err := readFrame(src, RequestHeaderSize, c.MaxRequestSize)
	return r, err
}

func (c Codec) ReadResponse(src io.Reader) (Response, error) {
	r, status, err := readFrame(src, ResponseHeaderSize, c.MaxResponseSize)
	return Response{r.Version, r.Operation, r.CorrelationID, status, r.Payload}, err
}

func readPart(src io.Reader, b []byte, first bool) error {
	n, err := io.ReadFull(src, b)
	if first && n == 0 && err == io.EOF {
		return io.EOF
	}
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errors.Join(ErrIncompleteFrame, io.ErrUnexpectedEOF)
	}
	return err
}

// ReadRequestHeader validates the length and fields without allocating a
// payload. The caller must read exactly the returned payload size or close.
func (c Codec) ReadRequestHeader(src io.Reader) (Request, int, error) {
	var b [RequestHeaderSize]byte
	r, _, n, err := readHeader(src, b[:], c.MaxRequestSize)
	return r, n, err
}

func readHeader(src io.Reader, b []byte, limit int64) (Request, Status, int, error) {
	header := len(b)
	if err := readPart(src, b[:prefixSize], true); err != nil {
		return Request{}, 0, 0, err
	}
	n, err := declaredSize(b, header, limit)
	if err != nil {
		return Request{}, 0, 0, err
	}
	if err := readPart(src, b[prefixSize:header], false); err != nil {
		return Request{}, 0, 0, err
	}
	r, status, err := parseHeader(b, header)
	if err != nil {
		return Request{}, 0, 0, err
	}
	return r, status, n - header, nil
}

func readFrame(src io.Reader, header int, limit int64) (Request, Status, error) {
	var b [ResponseHeaderSize]byte
	r, status, n, err := readHeader(src, b[:header], limit)
	if err != nil {
		return Request{}, 0, err
	}
	// Grow with received data. Even a very large configured limit cannot
	// turn a header alone into a multi-gigabyte allocation.
	for remaining := n; remaining > 0; {
		chunk := min(remaining, 32<<10)
		start := len(r.Payload)
		r.Payload = slices.Grow(r.Payload, chunk)[:start+chunk]
		if err := readPart(src, r.Payload[start:], false); err != nil {
			return Request{}, 0, err
		}
		remaining -= chunk
	}
	return r, status, nil
}

// WriteRequest and WriteResponse validate before writing. A short write
// without an error returns io.ErrShortWrite. Never retry a partially sent
// frame from its beginning on the same stream.
func (c Codec) WriteRequest(dst io.Writer, r Request) error {
	b, err := c.EncodeRequest(r)
	if err != nil {
		return err
	}
	return writeFrame(dst, b)
}

// WriteResponse writes a fixed header then the borrowed payload without
// allocating an encoded copy. The caller must serialize writes to dst.
func (c Codec) WriteResponse(dst io.Writer, r Response) error {
	n, err := size(uint64(len(r.Payload))+ResponseHeaderSize, ResponseHeaderSize, c.MaxResponseSize)
	if err != nil {
		return err
	}
	if err := validate(r.Version, r.Operation, r.Status); err != nil {
		return err
	}
	var b [ResponseHeaderSize]byte
	putHeader(b[:], n, Request{Version: r.Version, Operation: r.Operation, CorrelationID: r.CorrelationID}, r.Status)
	if err := writeFrame(dst, b[:]); err != nil {
		return err
	}
	if len(r.Payload) == 0 {
		return nil
	}
	return writeFrame(dst, r.Payload)
}

func writeFrame(dst io.Writer, b []byte) error {
	n, err := dst.Write(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	return nil
}
