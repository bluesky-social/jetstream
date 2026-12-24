package main

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTCPLatencyProxy_InjectsRTTAndPreservesOrder(t *testing.T) {
	t.Parallel()

	echo, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = echo.Close() }()

	go func() {
		for {
			c, err := echo.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				r := bufio.NewReader(conn)
				for {
					line, err := r.ReadBytes('\n')
					if err != nil {
						return
					}
					if _, err := conn.Write(line); err != nil {
						return
					}
				}
			}(c)
		}
	}()

	const wantRTT = 60 * time.Millisecond
	proxy, err := startTCPLatencyProxy(echo.Addr().String(), wantRTT)
	require.NoError(t, err)
	defer func() { _ = proxy.Close() }()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", proxy.Addr())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	r := bufio.NewReader(conn)
	start := time.Now()
	_, err = conn.Write([]byte("ping-1\n"))
	require.NoError(t, err)
	got, err := r.ReadString('\n')
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, "ping-1\n", got)
	require.GreaterOrEqual(t, elapsed, wantRTT-10*time.Millisecond, "single round trip must include injected RTT")

	// Pipelined writes must arrive in exact order without multiplying RTT per line.
	pipeStart := time.Now()
	for _, msg := range []string{"a\n", "b\n", "c\n", "d\n"} {
		_, err = conn.Write([]byte(msg))
		require.NoError(t, err)
	}
	for _, want := range []string{"a\n", "b\n", "c\n", "d\n"} {
		line, err := r.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, want, line)
	}
	pipeElapsed := time.Since(pipeStart)
	require.Less(t, pipeElapsed, 2*wantRTT+50*time.Millisecond, "pipelined frames must share the propagation pipe")
}
