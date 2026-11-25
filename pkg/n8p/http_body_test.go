package n8p

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReadHTTPResponseBody(t *testing.T) {
	for _, tc := range []struct {
		name   string
		input  io.Reader
		length int64
		want   string
		err    error
	}{
		{"known length in short reads", iotest.OneByteReader(strings.NewReader("abcd")), 4, "abcd", nil},
		{"last bytes with EOF", iotest.DataErrReader(strings.NewReader("abcd")), 4, "abcd", nil},
		{"empty", strings.NewReader(""), 0, "", nil},
		{"truncated", strings.NewReader("abc"), 4, "", io.ErrUnexpectedEOF},
		{"known over announced limit", iotest.ErrReader(errors.New("unexpected read")), 5, "", errHTTPResponseTooLarge},
		{"known body exceeds limit", strings.NewReader("abcde"), 4, "", errHTTPResponseTooLarge},
		{"unknown at limit", strings.NewReader("abcd"), -1, "abcd", nil},
		{"unknown over limit", strings.NewReader("abcde"), -1, "", errHTTPResponseTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Body: io.NopCloser(tc.input), ContentLength: tc.length}
			got, err := readHTTPResponseBody(http.MethodGet, resp, 4, nil)
			if !errors.Is(err, tc.err) || string(got) != tc.want {
				t.Fatalf("got %q, %v; want %q, %v", got, err, tc.want, tc.err)
			}
		})
	}
}

func BenchmarkHTTPBodyBuffer64KiB(b *testing.B) {
	const size = 64 << 10
	for _, mode := range []struct {
		name   string
		length int64
		reuse  bool
	}{{"ContentLength", size, false}, {"UnknownLength", -1, true}, {"UnknownLengthNoReuse", -1, false}} {
		b.Run(mode.name, func(b *testing.B) {
			benchmarkBodyBuffer(b, size, mode.length, mode.reuse)
		})
	}
}

func BenchmarkUnknownHTTPBodyBuffers(b *testing.B) {
	for _, size := range []int{1 << 10, 8 << 10, 64 << 10, 256 << 10, maxResponseBody} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			b.Run("Reuse", func(b *testing.B) { benchmarkBodyBuffer(b, size, -1, true) })
			b.Run("Fresh", func(b *testing.B) { benchmarkBodyBuffer(b, size, -1, false) })
			b.Run("ReadAll", func(b *testing.B) {
				payload := bytes.Repeat([]byte("x"), size)
				var reader bytes.Reader
				b.SetBytes(int64(size))
				b.ReportAllocs()
				for b.Loop() {
					reader.Reset(payload)
					data, err := io.ReadAll(io.LimitReader(&reader, maxResponseBody+1))
					if err != nil || len(data) != size {
						b.Fatalf("body length=%d, error=%v", len(data), err)
					}
				}
			})
		})
	}
}

func benchmarkBodyBuffer(b *testing.B, size int, length int64, reuse bool) {
	b.Helper()
	var buffers *responseBuffers
	if reuse {
		buffers = newResponseBuffers()
	}
	payload := bytes.Repeat([]byte("x"), size)
	var reader bytes.Reader
	resp := &http.Response{Body: io.NopCloser(&reader), ContentLength: length}
	b.SetBytes(int64(size))
	b.ReportAllocs()
	for b.Loop() {
		reader.Reset(payload)
		data, err := readHTTPResponseBody(http.MethodGet, resp, maxResponseBody, buffers)
		if err != nil || len(data) != size {
			b.Fatalf("body length=%d, error=%v", len(data), err)
		}
		buffers.put(data)
	}
}
