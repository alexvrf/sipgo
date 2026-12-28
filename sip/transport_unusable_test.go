package sip

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A connection whose reading has ended by a failure is closed even while transactions
// hold it. It used to stay open and unread, a sound one to the peer: what came by it
// after that was lost, a CANCEL for one.
func TestUnreadableConnectionIsClosed(t *testing.T) {
	for name, tt := range map[string]struct {
		tr   *TransportTCP
		send string
	}{
		"no message":    {&TransportTCP{}, "SIP/2.0 200 OK\r\nno colon here\r\n\r\n"},
		"read filter":   {&TransportTCP{readFilter: func(TransportReadProps, []byte) ([]byte, error) { return nil, errors.New("refused") }}, "x"},
		"pong":          {&TransportTCP{WriteTimeout: 20 * time.Millisecond}, "\r\n\r\n"},
		"read deadline": {&TransportTCP{ReadTimeout: 20 * time.Millisecond}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			here, peer := net.Pipe()
			t.Cleanup(func() { _ = peer.Close() })
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(2*time.Second)))
			tt.tr.init(NewParser())
			conn := tt.tr.newConnection(here, 1+TransportIdleConnection)
			conn.Ref(1) // a transaction
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				tt.tr.readConnection(conn, "here", "peer", func(Message) {})
			}()
			_, err := io.WriteString(peer, tt.send)
			require.NoError(t, err)
			select {
			case <-ended:
			case <-time.After(5 * time.Second):
				t.Fatal("the reading goes on")
			}
			_, err = peer.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF, "the peer still has a connection nobody reads")
			require.True(t, conn.PeerGone(), "its transactions do not look for another one")
		})
	}
}

// The call rings by a connection its caller has spoiled: the caller learns of it, and
// what it says by the next connection is heard.
func TestServerTxOutlivesSpoiledConnection(t *testing.T) {
	addr, requests := newTCPServer(t)
	caller := newTCPCaller(t, addr)
	caller.send("INVITE", "cancel", "")
	invite := take(t, requests)
	require.NoError(t, invite.respond(180))
	require.Equal(t, "old: SIP/2.0 180 180", caller.next())
	canceled := make(chan struct{})
	invite.tx.OnCancel(func(*Request) { close(canceled) })
	_, err := io.WriteString(caller.conn, "SIP/2.0 200 OK\r\nno colon here\r\n\r\n")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := io.WriteString(caller.conn, "\r\n")
		return err != nil
	}, 5*time.Second, 10*time.Millisecond, "the caller goes on writing by a connection nobody reads")
	again, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	caller.conn = again.(*net.TCPConn)
	t.Cleanup(func() { _ = again.Close() })
	caller.send("CANCEL", "cancel", "")
	require.Equal(t, "new: SIP/2.0 200 OK", caller.next())
	require.Equal(t, "new: SIP/2.0 487 Request Terminated", caller.next())
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("the INVITE has not been canceled")
	}
}
