package n8p

import (
	"errors"
	"io"
	"net/http"
)

var errHTTPResponseTooLarge = errors.New("HTTP response body exceeds the reply limit")

func readHTTPResponseBody(method string, resp *http.Response, limit int64, buffers *responseBuffers) ([]byte, error) {
	// HEAD and 304 may advertise the size of a representation they don't send.
	if method == http.MethodHead || resp.StatusCode == http.StatusNotModified || resp.Body == http.NoBody {
		return nil, nil
	}
	size := resp.ContentLength
	if size > limit {
		return nil, errHTTPResponseTooLarge
	}
	if size < 0 {
		return readUnknownHTTPBody(resp.Body, int(limit), buffers)
	}

	// Fill exactly one allocation. Unlike io.ReadFull, don't discard a
	// non-EOF read error returned alongside the last expected bytes.
	body := make([]byte, int(size))
	for n := 0; n < len(body); {
		read, err := resp.Body.Read(body[n:])
		n += read
		if err == io.EOF {
			if n != len(body) {
				return nil, io.ErrUnexpectedEOF
			}
			return body, nil
		}
		if err != nil {
			return nil, err
		}
	}
	// Check EOF without growing the buffer by a byte just to make the probe.
	var extra [1]byte
	_, err := io.ReadFull(resp.Body, extra[:])
	if err == io.EOF {
		return body, nil
	}
	if err != nil {
		return nil, err
	}
	if size == limit {
		return nil, errHTTPResponseTooLarge
	}
	return nil, errors.New("HTTP response body exceeds Content-Length")
}
