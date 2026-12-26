package sip

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Streams dropped are of no more use to either side: the pool holds none and
// the peer reads the end of its connection. The transport goes on: the second
// connection is served like the first.
func TestTransportLayerDropStreams(t *testing.T) {
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	tpl.OnMessage(func(Message) {})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan struct{})
	go func() { defer close(served); _ = tpl.ServeTCP(l) }()
	t.Cleanup(func() {
		_ = l.Close()
		<-served
		_ = tpl.Close()
	})

	require.Zero(t, tpl.DropStreams())
	for range 2 {
		peer, err := net.Dial("tcp", l.Addr().String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = peer.Close() })
		require.Eventually(t, func() bool { return tpl.tcp.pool.Size() == 1 }, 5*time.Second, time.Millisecond)
		require.Equal(t, 1, tpl.DropStreams())
		require.Zero(t, tpl.tcp.pool.Size())
		require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, err = peer.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)
	}
}
