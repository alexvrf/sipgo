package sip

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// closeUnheard closes the connection of the caller, or only its own side, before the
// layer has taken up what was sent by it: the store of server transactions is locked
// until the connection has left the pool.
func (c *tcpCaller) closeUnheard(txl *TransactionLayer, half bool, send func()) {
	c.t.Helper()
	from := c.conn.LocalAddr().String()
	txl.serverTransactions.lock()
	defer txl.serverTransactions.unlock()
	send()
	if half {
		require.NoError(c.t, c.conn.CloseWrite())
	} else {
		require.NoError(c.t, c.conn.Close())
	}
	require.Eventually(c.t, func() bool {
		conn, err := txl.tpl.GetConnection("tcp", from)
		if err == nil {
			_, _ = conn.TryClose()
		}
		return err != nil
	}, 5*time.Second, time.Millisecond)
}

// reconnect opens another connection of the caller; what comes by it is told as "again".
func (c *tcpCaller) reconnect(server string) {
	c.t.Helper()
	conn, err := net.Dial("tcp", server)
	require.NoError(c.t, err)
	c.conn = conn.(*net.TCPConn)
	c.t.Cleanup(func() { _ = conn.Close() })
	go c.read(c.conn, "again")
}

// A peer that sends its last message and closes the connection behind it is heard,
// even when nobody listens on the port it named in Via. The request used to be
// dropped along with its answer: a BYE left the call up, an ACK had it torn down in
// 64*T1.
func TestServerTxRequestOutlivesItsConnection(t *testing.T) {
	for _, half := range []bool{false, true} {
		for _, method := range []string{"BYE", "ACK", "INVITE"} {
			t.Run(map[bool]string{false: "closed/", true: "half-closed/"}[half]+method, func(t *testing.T) {
				txl, addr, requests := newTCPLayer(t)
				caller := newTCPCaller(t, addr)
				require.NoError(t, caller.listen.Close())
				caller.closeUnheard(txl, half, func() { caller.send(method, "last", "") })
				require.Equal(t, method, string(take(t, requests).req.Method))
			})
		}
	}
}

// The answer to such a request goes by a new connection when there is one to be had
// (RFC 3261 18.2.2).
func TestServerTxAnswersClosedPeerByNewConnection(t *testing.T) {
	txl, addr, requests := newTCPLayer(t)
	caller := newTCPCaller(t, addr)
	caller.closeUnheard(txl, false, func() { caller.send("BYE", "last", "") })
	require.NoError(t, take(t, requests).respond(200))
	require.Equal(t, "new: SIP/2.0 200 200", caller.next())
}

// ringing has a call that rings and whose connection has been reset.
func (c *tcpCaller) ringing(requests chan serverRequest) (canceled chan struct{}) {
	c.t.Helper()
	c.send("INVITE", "cancel", "")
	invite := take(c.t, requests)
	require.NoError(c.t, invite.respond(180))
	require.Equal(c.t, "old: SIP/2.0 180 180", c.next())
	canceled = make(chan struct{})
	invite.tx.OnCancel(func(*Request) { close(canceled) })
	require.NoError(c.t, c.conn.SetLinger(0)) // a reset
	require.NoError(c.t, c.conn.Close())
	waitPeerGone(c.t, invite.tx)
	return canceled
}

func isCanceled(t *testing.T, canceled chan struct{}) {
	t.Helper()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("the INVITE has not been canceled")
	}
}

// The 200 to a CANCEL goes by the connection the CANCEL came by, and the 487 it brings
// goes where the INVITE came from.
func TestServerTxCancelByNewConnection(t *testing.T) {
	addr, requests := newTCPServer(t)
	caller := newTCPCaller(t, addr)
	canceled := caller.ringing(requests)
	caller.reconnect(addr)
	caller.send("CANCEL", "cancel", "")
	require.ElementsMatch(t, []string{"again: SIP/2.0 200 OK", "new: SIP/2.0 487 Request Terminated"},
		[]string{caller.next(), caller.next()})
	isCanceled(t, canceled)
}

// Nobody listens on the port from Via: the 200 used to go there, to fail, and to take
// the CANCEL along. The callee went on ringing.
func TestServerTxCancelFromUnreachableCaller(t *testing.T) {
	addr, requests := newTCPServer(t)
	caller := newTCPCaller(t, addr)
	require.NoError(t, caller.listen.Close())
	canceled := caller.ringing(requests)
	caller.reconnect(addr)
	caller.send("CANCEL", "cancel", "")
	require.Equal(t, "again: SIP/2.0 200 OK", caller.next())
	isCanceled(t, canceled)
}

// A caller that closes the connection right behind its CANCEL cancels the call as well,
// and gets both answers by a new one.
func TestServerTxCancelOutlivesItsConnection(t *testing.T) {
	for _, listens := range []bool{true, false} {
		t.Run(map[bool]string{true: "listens", false: "does not listen"}[listens], func(t *testing.T) {
			txl, addr, requests := newTCPLayer(t)
			caller := newTCPCaller(t, addr)
			if !listens {
				require.NoError(t, caller.listen.Close())
			}
			canceled := caller.ringing(requests)
			caller.reconnect(addr)
			caller.closeUnheard(txl, false, func() { caller.send("CANCEL", "cancel", "") })
			isCanceled(t, canceled)
			if listens {
				require.ElementsMatch(t, []string{"new: SIP/2.0 200 OK", "new: SIP/2.0 487 Request Terminated"},
					[]string{caller.next(), caller.next()})
			}
		})
	}
}

// Whatever becomes of a request, the connection it came by is released: a reference left
// behind would keep the socket open for the life of the process.
func TestRequestReleasesItsConnection(t *testing.T) {
	for _, tt := range []struct {
		name string
		play func(caller *tcpCaller, requests chan serverRequest)
	}{
		{"answered", func(caller *tcpCaller, requests chan serverRequest) {
			caller.send("OPTIONS", "one", "")
			require.NoError(t, take(t, requests).respond(200))
			require.Equal(t, "old: SIP/2.0 200 200", caller.next())
		}},
		{"repeated and refused", func(caller *tcpCaller, requests chan serverRequest) {
			caller.send("INVITE", "one", "")
			invite := take(t, requests)
			require.NoError(t, invite.respond(180))
			caller.send("INVITE", "one", "")
			for range 2 {
				require.Equal(t, "old: SIP/2.0 180 180", caller.next())
			}
			require.NoError(t, invite.respond(486))
			require.Equal(t, "old: SIP/2.0 486 486", caller.next())
			caller.send("ACK", "one", "")
		}},
		{"canceled", func(caller *tcpCaller, requests chan serverRequest) {
			caller.send("INVITE", "one", "")
			require.NoError(t, take(t, requests).respond(180))
			require.Equal(t, "old: SIP/2.0 180 180", caller.next())
			caller.send("CANCEL", "one", "")
			require.Equal(t, "old: SIP/2.0 200 OK", caller.next())
			require.Equal(t, "old: SIP/2.0 487 Request Terminated", caller.next())
			caller.send("ACK", "one", "")
		}},
		{"without a branch and CSeq", func(caller *tcpCaller, _ chan serverRequest) {
			for _, method := range []string{"OPTIONS", "CANCEL"} {
				_, err := io.WriteString(caller.conn, method+" sip:b@127.0.0.1 SIP/2.0\r\n"+
					"Via: SIP/2.0/TCP 127.0.0.1:5060\r\nCall-ID: one\r\nContent-Length: 0\r\n\r\n")
				require.NoError(t, err)
				require.Equal(t, "old: SIP/2.0 400 Bad Request", caller.next())
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			txl, addr, requests := newTCPLayer(t)
			caller := newTCPCaller(t, addr)
			var conn Connection
			require.Eventually(t, func() (accepted bool) {
				var err error
				conn, err = txl.tpl.GetConnection("tcp", caller.conn.LocalAddr().String())
				return err == nil
			}, 5*time.Second, time.Millisecond)
			_, _ = conn.TryClose()
			idle := conn.Ref(0)
			tt.play(caller, requests)
			require.Eventually(t, func() bool { return conn.Ref(0) == idle }, 5*time.Second, time.Millisecond)
			require.NoError(t, caller.conn.Close())
			require.Eventually(t, func() bool { return conn.(*TCPConnection).SetDeadline(time.Time{}) != nil },
				5*time.Second, time.Millisecond, "the socket stays open")
		})
	}
}
