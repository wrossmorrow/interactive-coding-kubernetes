// Socket Mode transport for the inbound listener: a minimal hand-rolled
// client (POST apps.connections.open with the xapp- token, WebSocket
// upgrade, hello/slash_commands/message handling, acks, bounded reconnect
// with backoff). The WebSocket layer implements just enough of RFC 6455 for
// single-frame client text writes and server reads (masking, length
// encodings, ping/pong/close) so the repo keeps zero new modules — the
// upgrade and framing live here instead of pulling in a WebSocket dependency
// (go.mod is automerge-blocked and the change did not need it).
package slackbot

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"
)

const (
	wsGUID             = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	wsOpContinuation   = 0x0
	wsOpText           = 0x1
	wsOpBinary         = 0x2
	wsOpClose          = 0x8
	wsOpPing           = 0x9
	wsOpPong           = 0xa
	maxWSFrameBytes    = 1 << 21 // 2 MiB frame cap (envelopes and prompts are small)
	wsHandshakeTimeout = 15 * time.Second
	wsReadTimeout      = 5 * time.Minute
	maxReconnectDelay  = 30 * time.Second
)

// minHealthyConn is the connection lifetime after which the reconnect
// backoff resets to baseBackoff; a socket that dies before it keeps the
// escalating backoff. A Listener field (test seam) overrides it.
const minHealthyConn = time.Minute

// run is the connection loop: dial, serve, reconnect with bounded
// exponential backoff (reset only after a connection that lived at least
// minHealthy; a socket that dies instantly keeps escalating).
func (l *Listener) run(ctx context.Context) {
	backoff := l.baseBackoff
	for ctx.Err() == nil {
		ws, err := l.dial(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			l.logf("slackbot: socket mode connect failed: %v", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = l.nextBackoff(backoff, 0)
			continue
		}
		l.logf("slackbot: socket mode connected")
		connectedAt := time.Now()
		err = l.serve(ctx, ws)
		_ = ws.Close()
		if ctx.Err() != nil {
			return
		}
		l.logf("slackbot: socket mode disconnected: %v", err)
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = l.nextBackoff(backoff, time.Since(connectedAt))
	}
}

// nextBackoff returns the backoff to wait before the next dial. A
// connection that lived at least minHealthy resets the backoff to
// baseBackoff; one that died instantly (lived < minHealthy, including a
// failed dial's lived == 0) keeps the escalating backoff, capped at
// maxReconnectDelay.
func (l *Listener) nextBackoff(backoff, lived time.Duration) time.Duration {
	if lived >= l.minHealthyDuration() {
		backoff = l.baseBackoff
	}
	return min(backoff*2, maxReconnectDelay)
}

// dial opens one Socket Mode connection: POST apps.connections.open with
// the app token, then upgrade the returned wss:// URL.
func (l *Listener) dial(ctx context.Context) (*wsConn, error) {
	dctx, cancel := context.WithTimeout(ctx, wsHandshakeTimeout)
	defer cancel()
	body, err := json.Marshal(map[string]string{})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(dctx, http.MethodPost, l.openURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+l.appToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := l.client.Do(req)
	if err != nil {
		return nil, unwrapURLError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("apps.connections.open returned status %d", resp.StatusCode)
	}
	var opened struct {
		OK    bool   `json:"ok"`
		URL   string `json:"url"`
		Error string `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&opened); err != nil {
		return nil, fmt.Errorf("decode apps.connections.open response: %w", err)
	}
	if !opened.OK || opened.URL == "" {
		return nil, fmt.Errorf("apps.connections.open rejected: %s", opened.Error)
	}
	return wsDial(dctx, opened.URL, wsHandshakeTimeout)
}

// serve reads envelopes from the connection and acks/routing each one until
// the connection breaks or the read deadline expires (Slack pings keep the
// link warm; a silent link past wsReadTimeout is treated as dead).
func (l *Listener) serve(ctx context.Context, ws *wsConn) error {
	for {
		if err := ws.conn.SetReadDeadline(time.Now().Add(wsReadTimeout)); err != nil {
			return err
		}
		_, payload, err := ws.readMessage()
		if err != nil {
			return err
		}
		l.handleEnvelope(ctx, payload, func(v any) {
			b, merr := json.Marshal(v)
			if merr != nil {
				l.logf("slackbot: marshal ack: %v", merr)
				return
			}
			if werr := ws.writeMessage(b); werr != nil {
				l.logf("slackbot: ack write failed: %v", werr)
			}
		})
	}
}

// minHealthyDuration returns the connection lifetime after which the
// reconnect backoff resets (zero field = minHealthyConn default).
func (l *Listener) minHealthyDuration() time.Duration {
	if l.minHealthy > 0 {
		return l.minHealthy
	}
	return minHealthyConn
}

// sleepCtx sleeps for d or until ctx is done; false means the context fired.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// wsConn is a minimal WebSocket connection: buffered reader over the raw
// conn (the handshake response reader) plus a buffered writer for masked
// client frames. Writes happen on the connection goroutine only.
type wsConn struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

// Close closes the underlying TCP/TLS connection.
func (c *wsConn) Close() error { return c.conn.Close() }

// wsDial performs the RFC 6455 opening handshake against rawURL (ws:// or
// wss://). No subprotocols or extensions are negotiated; the listener only
// needs single text frames in each direction. handshakeTimeout bounds the
// whole window (dial, TLS, handshake write, 101 read): without a read
// deadline, a peer that accepts TCP/TLS but never answers would wedge this
// goroutine on http.ReadResponse forever.
func wsDial(ctx context.Context, rawURL string, handshakeTimeout time.Duration) (*wsConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("slackbot: invalid socket mode url")
	}
	secure := false
	switch u.Scheme {
	case "ws", "http":
	case "wss", "https":
		secure = true
	default:
		return nil, fmt.Errorf("slackbot: socket mode url must be ws(s)")
	}
	host := u.Host
	if u.Port() == "" {
		if secure {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	d := net.Dialer{Timeout: handshakeTimeout}
	var conn net.Conn
	if secure {
		tc, derr := d.DialContext(ctx, "tcp", host)
		if derr != nil {
			return nil, derr
		}
		tconn := tls.Client(tc, &tls.Config{ServerName: u.Hostname()})
		if herr := tconn.HandshakeContext(ctx); herr != nil {
			_ = tc.Close()
			return nil, herr
		}
		conn = tconn
	} else {
		c, derr := d.DialContext(ctx, "tcp", host)
		if derr != nil {
			return nil, derr
		}
		conn = c
	}
	// Bound the handshake window: after the connect/TLS steps return, the
	// upgrade write and the http.ReadResponse of the 101 answer are otherwise
	// unbounded (the context deadline no longer guards the raw conn read),
	// so a stalled peer would block the reconnect goroutine forever.
	if err := conn.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		_ = conn.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes)
	path := u.RequestURI()
	if path == "" {
		path = "/"
	}
	handshake := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := io.WriteString(conn, handshake); err != nil {
		_ = conn.Close()
		return nil, err
	}
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = conn.Close()
		return nil, fmt.Errorf("slackbot: websocket handshake: status %d", resp.StatusCode)
	}
	sum := sha1.Sum(append([]byte(key), wsGUID...))
	if resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		_ = conn.Close()
		return nil, errors.New("slackbot: websocket handshake: bad accept token")
	}
	// Clear the handshake deadline; serve() re-arms a read deadline per frame.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &wsConn{conn: conn, r: r, w: bufio.NewWriter(conn)}, nil
}

// readMessage reads one complete (possibly fragmented) text message,
// answering pings and surfacing closes as errors.
func (c *wsConn) readMessage() (int, []byte, error) {
	var acc []byte
	var msgOp int
	for {
		fin, op, payload, err := wsReadFrame(c.r)
		if err != nil {
			return 0, nil, err
		}
		switch op {
		case wsOpPing:
			if werr := c.writeFrame(wsOpPong, payload); werr != nil {
				return 0, nil, werr
			}
		case wsOpPong:
			// Unsolicited pong: nothing to do.
		case wsOpClose:
			_ = c.writeFrame(wsOpClose, nil)
			return 0, nil, io.EOF
		case wsOpText, wsOpBinary:
			if msgOp != 0 {
				return 0, nil, errors.New("slackbot: interleaved websocket data frames")
			}
			msgOp = op
			acc = append(acc, payload...)
		case wsOpContinuation:
			if msgOp == 0 {
				return 0, nil, errors.New("slackbot: unexpected websocket continuation frame")
			}
			acc = append(acc, payload...)
		default:
			return 0, nil, fmt.Errorf("slackbot: unknown websocket opcode %d", op)
		}
		if len(acc) > 4*maxWSFrameBytes {
			return 0, nil, errors.New("slackbot: websocket message too large")
		}
		if fin && msgOp != 0 {
			return msgOp, acc, nil
		}
	}
}

// writeMessage sends one masked text frame (the client side must mask).
func (c *wsConn) writeMessage(payload []byte) error {
	return c.writeFrame(wsOpText, payload)
}

// writeFrame sends one masked frame of the given opcode.
func (c *wsConn) writeFrame(op int, payload []byte) error {
	if _, err := wsWriteFrame(c.w, op, payload); err != nil {
		return err
	}
	return c.w.Flush()
}

// wsWriteFrame encodes and writes one masked client frame (masking is
// mandatory client→server per RFC 6455 §5.1).
func wsWriteFrame(w io.Writer, op int, payload []byte) (int, error) {
	var hdr []byte
	n := len(payload)
	switch {
	case n < 126:
		hdr = []byte{byte(0x80 | op), byte(0x80 | n)}
	case n < 65536:
		hdr = []byte{byte(0x80 | op), 0x80 | 126, byte(n >> 8), byte(n)}
	default:
		hdr = make([]byte, 0, 10)
		hdr = append(hdr, byte(0x80|op), 0x80|127)
		for shift := 56; shift >= 0; shift -= 8 {
			hdr = append(hdr, byte(n>>uint(shift)))
		}
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return 0, err
	}
	hdr = append(hdr, mask[:]...)
	frame := make([]byte, 0, len(hdr)+n)
	frame = append(frame, hdr...)
	for i := 0; i < n; i++ {
		frame = append(frame, payload[i]^mask[i%4])
	}
	return w.Write(frame)
}

// wsReadFrame reads one frame: returns (fin, opcode, unmasked payload).
func wsReadFrame(r *bufio.Reader) (bool, int, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin := hdr[0]&0x80 != 0
	op := int(hdr[0] & 0x0f)
	n := uint64(hdr[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return false, 0, nil, err
		}
		n = uint64(b[0])<<8 | uint64(b[1])
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return false, 0, nil, err
		}
		// RFC 6455 §5.2: the MSB of the first extended-length byte must be
		// zero; a set bit means the length does not fit and must be
		// rejected, not just large.
		if b[0]&0x80 != 0 {
			return false, 0, nil, errors.New("slackbot: websocket frame too large")
		}
		var size uint64 // extended length accumulates from zero, never from the 7-bit header value
		for _, v := range b {
			size = size<<8 | uint64(v)
		}
		n = size
	}
	if n > maxWSFrameBytes {
		return false, 0, nil, errors.New("slackbot: websocket frame too large")
	}
	// The mask key (when present) sits between the extended length and the
	// payload. Client frames are always masked; server frames must not be,
	// but decode any mask present so a masking peer cannot desync us.
	var mask [4]byte
	masked := hdr[1]&0x80 != 0
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}
