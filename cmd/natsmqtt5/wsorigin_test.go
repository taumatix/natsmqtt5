package main

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWSOriginFlag(t *testing.T) {
	cfg, err := parseConfig(nil, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Empty(t, cfg.broker.WebSocketOriginPatterns)

	cfg, err = parseConfig([]string{"-ws-origin", "app.example.com, *.corp.example"}, env(nil), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"app.example.com", "*.corp.example"}, cfg.broker.WebSocketOriginPatterns)

	cfg, err = parseConfig(nil, env(map[string]string{"NATSMQTT5_WS_ORIGIN": "a.example"}), io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"a.example"}, cfg.broker.WebSocketOriginPatterns)
}

// A browser page on another host is refused by default and accepted once -ws-origin names it: the
// command over a real NATS server, dialled with an Origin header the way a browser does.
func TestAPageOnAnotherHostNeedsWSOrigin(t *testing.T) {
	ns := startNATSAt(t, -1, t.TempDir())
	t.Cleanup(ns.Shutdown)

	dial := func(t *testing.T, extra ...string) (*websocket.Conn, *http.Response, error) {
		t.Helper()
		wsAddr, tcpAddr := freeAddr(t), freeAddr(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- runContext(ctx, append([]string{"-nats", ns.ClientURL(), "-listen", tcpAddr, "-ws-listen", wsAddr, "-log-level", "error"}, extra...), env(nil), io.Discard, io.Discard)
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Error("the command did not stop")
			}
		})
		var (
			conn *websocket.Conn
			resp *http.Response
			err  error
		)
		require.Eventually(t, func() bool {
			dctx, dcancel := context.WithTimeout(ctx, 2*time.Second)
			defer dcancel()
			conn, resp, err = websocket.Dial(dctx, "ws://"+wsAddr+"/mqtt", &websocket.DialOptions{
				Subprotocols: []string{"mqtt"},
				HTTPHeader:   http.Header{"Origin": []string{"https://app.example.com"}},
			})
			return err == nil || resp != nil // a refusal is an answer; no answer means not listening yet
		}, 15*time.Second, 100*time.Millisecond)
		return conn, resp, err
	}

	t.Run("refused by default", func(t *testing.T) {
		_, resp, err := dial(t)
		require.Error(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	})

	t.Run("accepted when named", func(t *testing.T) {
		conn, _, err := dial(t, "-ws-origin", "app.example.com")
		require.NoError(t, err)
		defer conn.CloseNow()
		wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer wcancel()
		require.NoError(t, conn.Write(wctx, websocket.MessageBinary, connectPacket("origin-ok")))
		_, connack, err := conn.Read(wctx)
		require.NoError(t, err)
		assert.Equal(t, byte(0x20), connack[0], "a CONNACK")
	})
}
