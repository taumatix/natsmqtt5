package main

import (
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func metricsBody(t *testing.T, addr string) string {
	t.Helper()
	resp, err := http.Get("http://" + addr + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, resp.Header.Get("Content-Type"), "text/plain")
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(b)
}

// The health listener also serves how many clients are connected on each protocol version, in the
// Prometheus text format, so an operator can see whether old devices are still connecting. Real
// sockets, one client of each version, one of them closed again.
func TestTheMetricsEndpointCountsConnectedClientsByProtocol(t *testing.T) {
	healthAddr := freeAddr(t)
	tcp, _ := startMQTT3Command(t, "-health-listen", healthAddr)

	open := func(connect []byte) net.Conn {
		nc, err := net.DialTimeout("tcp", tcp, 5*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = nc.Close() })
		reply := rawOver(t, nc)(connect)
		require.Equal(t, []byte{0x20, 0x00}, []byte{reply[0], reply[3]}, "a CONNACK that accepts")
		return nc
	}
	open31 := open(connect31("m31"))
	_ = open(connect311("m311"))
	_ = open(connectWith("m5", "", ""))

	want := func(v31, v311, v5 string) {
		t.Helper()
		require.Eventually(t, func() bool {
			body := metricsBody(t, healthAddr)
			return strings.Contains(body, `natsmqtt5_connected_clients{protocol="3.1"} `+v31+"\n") &&
				strings.Contains(body, `natsmqtt5_connected_clients{protocol="3.1.1"} `+v311+"\n") &&
				strings.Contains(body, `natsmqtt5_connected_clients{protocol="5.0"} `+v5+"\n")
		}, 5*time.Second, 50*time.Millisecond, "the counts")
	}
	want("1", "1", "1")

	require.NoError(t, open31.Close())
	want("0", "1", "1")

	body := metricsBody(t, healthAddr)
	assert.Contains(t, body, "# TYPE natsmqtt5_connected_clients gauge")
}
