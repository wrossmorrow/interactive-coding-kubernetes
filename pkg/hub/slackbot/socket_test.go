package slackbot

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// wsServerFrame writes one unmasked server→client frame (the test side of
// the wire; wsWriteFrame masks, which is the client→server direction) and
// flushes the buffered writer so the frame hits the socket immediately.
func wsServerFrame(w *bufio.ReadWriter, op int, payload []byte) error {
	var hdr []byte
	n := len(payload)
	switch {
	case n < 126:
		hdr = []byte{byte(0x80 | op), byte(n)}
	case n < 65536:
		hdr = []byte{byte(0x80 | op), 126, byte(n >> 8), byte(n)}
	default:
		return fmt.Errorf("test frame too large")
	}
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	return w.Flush()
}

// wsHandshake completes the server side of the RFC 6455 upgrade against a
// hijacked request and returns the raw conn + buffered rw for frame I/O.
func wsHandshake(t *testing.T, w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.ReadWriter) {
	t.Helper()
	hj, ok := w.(http.Hijacker)
	if !ok {
		t.Fatal("httptest server does not support hijack")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		!strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		t.Errorf("missing websocket upgrade headers: %v", r.Header)
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		t.Error("missing Sec-WebSocket-Key")
	}
	sum := sha1.Sum(append([]byte(key), wsGUID...))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	_, _ = fmt.Fprintf(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)
	return conn, rw
}

// envelopeJSON marshals one Socket Mode envelope.
func envelopeJSON(t *testing.T, typ, envelopeID string, payload any) []byte {
	t.Helper()
	p, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{"type": typ, "envelope_id": envelopeID, "payload": json.RawMessage(p)})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// newSocketListener builds a listener with a test-fast reconnect backoff.
func newSocketListener(t *testing.T, cfg Config) *Listener {
	t.Helper()
	cfg.Logf = func(f string, a ...any) { t.Logf("slackbot: "+f, a...) }
	l, err := New(cfg)
	if err != nil || l == nil {
		t.Fatalf("New = (%v, %v)", l, err)
	}
	l.baseBackoff = time.Millisecond
	return l
}

// TestSocketModeEndToEnd drives the full transport: apps.connections.open →
// WebSocket handshake → hello → ping (the client must pong) → slash_commands
// → ack observed on the wire → the command reaches the dispatcher.
func TestSocketModeEndToEnd(t *testing.T) {
	slack := &slackFake{}
	var mu sync.Mutex
	var opens int
	verdict := make(chan string, 4)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/apps.connections.open", func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer xapp-test" {
			t.Errorf("apps.connections.open auth = %q", got)
		}
		mu.Lock()
		opens++
		mu.Unlock()
		_, _ = fmt.Fprintf(w, `{"ok":true,"url":"ws://%s/socket"}`, r.Host)
	})
	mux.HandleFunc("/api/chat.postMessage", func(w http.ResponseWriter, r *http.Request) {
		var p chatPost
		_ = json.NewDecoder(r.Body).Decode(&p)
		slack.record(p)
		_, _ = fmt.Fprintf(w, `{"ok":true,"channel":"%s","ts":"111.222"}`, p.Channel)
	})
	mux.HandleFunc("/socket", func(w http.ResponseWriter, r *http.Request) {
		conn, rw := wsHandshake(t, w, r)
		defer conn.Close()
		// hello, then a ping (the client must answer with a pong)…
		_ = wsServerFrame(rw, wsOpText, envelopeJSON(t, "hello", "h1", map[string]any{}))
		_ = wsServerFrame(rw, wsOpPing, []byte("warmth"))
		// …then the slash command.
		payload := map[string]any{
			"user_id":      "U1",
			"command":      "/plan",
			"text":         "o/r socket test",
			"channel_id":   "C1",
			"response_url": "http://unused.invalid/ephemeral",
		}
		_ = wsServerFrame(rw, wsOpText, envelopeJSON(t, "slash_commands", "s1", payload))
		// Drain frames: expect a pong for the ping and an ack for the
		// command envelope, in either order.
		pong := false
		acked := false
		for i := 0; i < 6 && !(pong && acked); i++ {
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			fin, op, payloadBytes, err := wsReadFrame(rw.Reader)
			if err != nil {
				break
			}
			if op == wsOpPong && string(payloadBytes) == "warmth" {
				pong = true
			}
			if op == wsOpText && fin {
				var ack map[string]any
				if json.Unmarshal(payloadBytes, &ack) == nil {
					// Message envelopes ack as {"envelope_id":...}; slash commands
					// ack as {"envelope_id":...,"payload":{"response_type":...}} —
					// accept either shape for this envelope.
					if _, ok := ack["payload"]; ok {
						acked = true
					}
					if id, _ := ack["envelope_id"].(string); id == "s1" {
						acked = true
					}
				}
			}
		}
		verdict <- fmt.Sprintf("pong=%v acked=%v", pong, acked)
		// Hold the connection until the client goes away.
		buf := make([]byte, 32)
		for {
			if _, err := conn.Read(buf); err != nil {
				return
			}
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	d := &fakeDispatch{nextSession: "sess-sock"}
	l := newSocketListener(t, Config{
		AppToken:        "xapp-test",
		BotToken:        "xoxb-test",
		Channel:         "C1",
		AllowedUsers:    "U1",
		SlackAPIBaseURL: srv.URL + "/api/",
		Threads:         newMemThreads(),
		Dispatch:        d,
		HTTPClient:      srv.Client(),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l.Start(ctx)

	waitFor(t, "slash command through the socket", func() bool {
		creates, _ := d.snapshot()
		return len(creates) == 1 && creates[0].Repo == "o/r" && creates[0].Kind == "planner"
	})
	// The command's root post went through chat.postMessage.
	waitFor(t, "root post over chat.postMessage", func() bool {
		for _, p := range slack.snapshot() {
			if strings.Contains(p.Text, "o/r") {
				return true
			}
		}
		return false
	})
	select {
	case v := <-verdict:
		if v != "pong=true acked=true" {
			t.Fatalf("socket server verdict = %s, want pong=true acked=true", v)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("socket server never finished its frame checks")
	}
	mu.Lock()
	defer mu.Unlock()
	if opens == 0 {
		t.Fatal("apps.connections.open was never called")
	}
}

// TestSocketModeReconnects pins the bounded-backoff reconnect: a connection
// that drops right after hello is re-dialed, and commands keep flowing on
// the new connection.
func TestSocketModeReconnects(t *testing.T) {
	var mu sync.Mutex
	var opens int
	reconnected := make(chan struct{}, 4)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/apps.connections.open", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		opens++
		mu.Unlock()
		_, _ = fmt.Fprintf(w, `{"ok":true,"url":"ws://%s/socket"}`, r.Host)
	})
	mux.HandleFunc("/socket", func(w http.ResponseWriter, r *http.Request) {
		conn, rw := wsHandshake(t, w, r)
		defer conn.Close()
		mu.Lock()
		n := opens
		mu.Unlock()
		if n == 1 {
			// First connection: hello, then drop immediately.
			_ = wsServerFrame(rw, wsOpText, envelopeJSON(t, "hello", "h1", map[string]any{}))
			return
		}
		// Second connection: deliver the command.
		reconnected <- struct{}{}
		payload := map[string]any{"user_id": "U1", "command": "/solve", "text": "o/r#9", "channel_id": "C1", "response_url": "http://unused.invalid/ephemeral"}
		_ = wsServerFrame(rw, wsOpText, envelopeJSON(t, "slash_commands", "s-reconnect", payload))
		buf := make([]byte, 32)
		for {
			if _, err := conn.Read(buf); err != nil {
				return
			}
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	gh := &githubFake{}
	ghSrv := httptest.NewServer(gh.handler(t))
	defer ghSrv.Close()

	l := newSocketListener(t, Config{
		AppToken:         "xapp-test",
		BotToken:         "xoxb-test",
		Channel:          "C1",
		AllowedUsers:     "U1",
		SlackAPIBaseURL:  srv.URL + "/api/",
		GitHubAPIBaseURL: ghSrv.URL,
		Threads:          newMemThreads(),
		Dispatch:         &fakeDispatch{},
		Tokens:           &fakeTokens{token: "ghs_test"},
		HTTPClient:       srv.Client(),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l.Start(ctx)

	select {
	case <-reconnected:
	case <-time.After(5 * time.Second):
		t.Fatal("listener never reconnected after the first socket dropped")
	}
	waitFor(t, "command on the reconnected socket", func() bool { return len(gh.snapshot()) == 1 })
}

// TestNextBackoffEscalatesUnlessConnectionLived pins the bounded-backoff
// contract: a socket that dies instantly (or a failed dial) keeps the
// escalating backoff; only a connection that lived at least minHealthy
// resets to baseBackoff.
func TestNextBackoffEscalatesUnlessConnectionLived(t *testing.T) {
	l, err := New(Config{AppToken: "xapp-test", Channel: "C1", Dispatch: &fakeDispatch{}})
	if err != nil || l == nil {
		t.Fatalf("New = (%v, %v)", l, err)
	}
	l.baseBackoff = time.Second
	l.minHealthy = 30 * time.Second
	cases := []struct {
		name     string
		backoff  time.Duration
		lived    time.Duration
		wantNext time.Duration
	}{
		{"failed dial escalates", time.Second, 0, 2 * time.Second},
		{"instant death escalates", time.Second, time.Millisecond, 2 * time.Second},
		{"healthy connection resets", 8 * time.Second, time.Minute, 2 * time.Second},
		{"escalation caps at maxReconnectDelay", maxReconnectDelay, 0, maxReconnectDelay},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := l.nextBackoff(tc.backoff, tc.lived); got != tc.wantNext {
				t.Fatalf("nextBackoff(%v, %v) = %v, want %v", tc.backoff, tc.lived, got, tc.wantNext)
			}
		})
	}
}

// TestWsDialStalledHandshakeTimesOut pins the handshake deadline: a peer
// that accepts TCP but never answers the upgrade (the 101 read) must not
// wedge the reconnect goroutine forever — wsDial returns an error within the
// handshake timeout, so run() can reconnect.
func TestWsDialStalledHandshakeTimesOut(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var mu sync.Mutex
	var conns []net.Conn
	defer func() {
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	}()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			go func() {
				// Read and discard, never answer: the client must stall on
				// the http.ReadResponse of the 101.
				buf := make([]byte, 256)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}()
		}
	}()
	start := time.Now()
	_, err = wsDial(context.Background(), "ws://"+ln.Addr().String()+"/socket", 250*time.Millisecond)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("wsDial against a stalled peer returned no error")
	}
	if elapsed > 3*time.Second {
		t.Fatalf("wsDial blocked %v against a stalled peer; want an error near the handshake timeout", elapsed)
	}
}

// TestSocketModeDialFailureRetries pins the fail-closed connect path: a
// rejected apps.connections.open is logged (not fatal) and retried with
// backoff.
func TestSocketModeDialFailureRetries(t *testing.T) {
	var mu sync.Mutex
	var opens int
	mux := http.NewServeMux()
	mux.HandleFunc("/api/apps.connections.open", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		opens++
		mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":false,"error":"invalid_token"}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	l := newSocketListener(t, Config{
		AppToken:        "xapp-bad",
		Channel:         "C1",
		SlackAPIBaseURL: srv.URL + "/api/",
		Threads:         newMemThreads(),
		Dispatch:        &fakeDispatch{},
		HTTPClient:      srv.Client(),
	})
	ctx, cancel := context.WithCancel(context.Background())
	l.Start(ctx)
	waitFor(t, "dial retries with backoff", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return opens >= 3
	})
	cancel()
}

// TestWsReadFrameExtendedLength pins the 64-bit extended-length decoding:
// the length must accumulate from zero over the 8 extended bytes (not from
// the 7-bit header value), and RFC 6455 requires rejecting the frame when
// the MSB of the first extended-length byte is set.
func TestWsReadFrameExtendedLength(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 300)
	frame := []byte{0x81, 127}
	var lenBytes [8]byte
	binary.BigEndian.PutUint64(lenBytes[:], uint64(len(payload)))
	frame = append(frame, lenBytes[:]...)
	frame = append(frame, payload...)
	fin, op, got, err := wsReadFrame(bufio.NewReader(bytes.NewReader(frame)))
	if err != nil {
		t.Fatalf("wsReadFrame: %v", err)
	}
	if !fin || op != wsOpText || string(got) != string(payload) {
		t.Fatalf("wsReadFrame = (fin=%v, op=%d, %d bytes), want (true, %d, %d)", fin, op, len(got), wsOpText, len(payload))
	}
	// MSB set in the first extended-length byte: reject per RFC 6455.
	bad := []byte{0x81, 127, 0x80, 0, 0, 0, 0, 0, 0, 1}
	if _, _, _, err := wsReadFrame(bufio.NewReader(bytes.NewReader(bad))); err == nil {
		t.Fatal("wsReadFrame accepted a frame with the extended-length MSB set")
	}
}
