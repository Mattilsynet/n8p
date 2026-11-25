package n8p

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode"
)

const (
	DaemonName    = "n8pd"
	SubjectPrefix = "n8p"
	InboxPrefix   = "_INBOX.n8p"
	QueueGroup    = DaemonName
)

var escapeSubjectToken = strings.NewReplacer(".", "%2E", "*", "%2A", ">", "%3E")

// RequestSubject maps a method and endpoint to an exact NATS subject. Use WS
// as the method for ws:// and wss:// endpoints.
// The port and query are not part of the subject, as in h8s.
func RequestSubject(method, endpoint string) (string, error) {
	if method == "" || method == http.MethodConnect || !validToken(method) {
		return "", fmt.Errorf("unsupported HTTP method %q", method)
	}
	req, err := http.NewRequest(method, endpoint, nil)
	if err != nil {
		return "", errors.New("invalid HTTP method or endpoint")
	}
	u := req.URL
	if u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return "", errors.New("endpoint must be an absolute URL without user info or fragment")
	}
	switch u.Scheme {
	case "ws", "wss":
		if !strings.EqualFold(method, "ws") {
			return "", errors.New("WebSocket endpoints require the WS method")
		}
		method = "ws"
	case "http", "https":
		if strings.EqualFold(method, "ws") {
			return "", errors.New("WS requires a ws:// or wss:// endpoint")
		}
	default:
		return "", errors.New("unsupported endpoint scheme (use http, https, ws, or wss)")
	}
	host := u.Hostname()
	if net.ParseIP(host) != nil {
		host = strings.ReplaceAll(host, ":", "_")
	} else {
		labels := strings.Split(host, ".")
		slices.Reverse(labels)
		host = strings.Join(labels, ".")
	}
	tokens := append([]string{SubjectPrefix, u.Scheme, method}, strings.Split(host, ".")...)
	for _, segment := range strings.Split(u.EscapedPath(), "/") {
		if segment == "" {
			continue
		}
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return "", errors.New("invalid endpoint path")
		}
		encoded := escapeSubjectToken.Replace(url.PathEscape(decoded))
		tokens = append(tokens, encoded)
	}
	for _, token := range tokens {
		if !validToken(token) {
			return "", errors.New("endpoint does not map to a valid NATS subject")
		}
	}
	return strings.Join(tokens, "."), nil
}

func validToken(token string) bool {
	return token != "" && !strings.ContainsAny(token, ".*>") && strings.IndexFunc(token, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}
