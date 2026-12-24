package websocket

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Shift the first post-upgrade write deadline back by the time a busy
// socket would spend blocked, without waiting for a real network stall.
type delayedPongConn struct {
	net.Conn
	stall atomic.Bool
}

func (c *delayedPongConn) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() && c.stall.Swap(false) {
		deadline = deadline.Add(-1300 * time.Millisecond)
	}
	return c.Conn.SetWriteDeadline(deadline)
}

func TestClientPongAfterBriefWriteStall(t *testing.T) {
	result := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var upgrader websocket.Upgrader
		peer, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			result <- err
			return
		}
		defer peer.Close()
		if err := peer.SetReadDeadline(time.Now().Add(6 * time.Second)); err != nil {
			result <- err
			return
		}
		var pong string
		peer.SetPongHandler(func(data string) error { pong = data; return nil })
		if err := peer.WriteControl(websocket.PingMessage, []byte("probe"), time.Now().Add(5*time.Second)); err != nil {
			result <- err
			return
		}
		if err := peer.WriteMessage(websocket.BinaryMessage, []byte("a")); err != nil {
			result <- err
			return
		}
		_, data, err := peer.ReadMessage()
		if err == nil && (pong != "probe" || string(data) != "b") {
			err = fmt.Errorf("pong = %q, data = %q", pong, data)
		}
		result <- err
	}))
	defer server.Close()
	var transport *delayedPongConn
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second, NetDialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := new(net.Dialer).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		transport = &delayedPongConn{Conn: conn}
		return transport, nil
	}}
	raw, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	conn := newClientConnection(raw, 0)
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	transport.stall.Store(true)
	var buf [1]byte
	if n, err := conn.Read(buf[:]); err != nil || n != 1 || buf[0] != 'a' {
		t.Fatalf("read after ping: n=%d data=%q err=%v", n, buf, err)
	}
	if _, err := conn.Write([]byte("b")); err != nil {
		t.Fatalf("write after pong: %v", err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("peer did not receive pong and data")
	}
}
