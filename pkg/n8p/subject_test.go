package n8p

import (
	"testing"
	"time"
)

func TestRequestSubject(t *testing.T) {
	for _, tt := range []struct{ endpoint, want string }{
		{"https://api.example.com:8443/v1//items.json/?keep=1", "n8p.https.POST.com.example.api.v1.items%2Ejson"},
		{"http://127.0.0.1:8080/", "n8p.http.POST.127.0.0.1"},
		{"https://[2001:db8::1]/a%2Fb/%2E/%2A/%3E", "n8p.https.POST.2001_db8__1.a%2Fb.%2E.%2A.%3E"},
		{"https://example.com/a%252Fb", "n8p.https.POST.com.example.a%252Fb"},
	} {
		t.Run(tt.endpoint, func(t *testing.T) {
			got, err := RequestSubject("POST", tt.endpoint)
			if err != nil || got != tt.want {
				t.Fatalf("RequestSubject() = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

func TestRejectInvalidRoutes(t *testing.T) {
	for _, route := range []Route{
		{"GET", "/relative"}, {"GET", "file:///etc/hosts"}, {"GET", "https://user@example.com/"},
		{"GET", "http://example.com/#fragment"}, {"GET", "http://*.example.com/"},
		{"", "http://example.com/"}, {"*", "http://example.com/"}, {"CONNECT", "https://example.com/"},
		{"GET", "wss://example.com/"}, {"WS", "https://example.com/"},
	} {
		if _, err := RequestSubject(route.Method, route.URL); err == nil {
			t.Errorf("unexpectedly accepted %+v", route)
		}
	}
	if _, err := New([]Route{
		{"GET", "http://example.com:8080/foo/"}, {"GET", "http://example.com:8081/foo?x=1"},
	}, time.Second); err == nil {
		t.Error("accepted routes whose normalized subjects collide")
	}
}

func TestWebSocketSubject(t *testing.T) {
	for _, scheme := range []string{"ws", "wss"} {
		got, err := RequestSubject("WS", scheme+"://api.example.com:8443/v1/socket.json?fixed=1")
		want := "n8p." + scheme + ".ws.com.example.api.v1.socket%2Ejson"
		if got != want || err != nil {
			t.Errorf("RequestSubject() = %q, %v; want %q", got, err, want)
		}
	}
}
