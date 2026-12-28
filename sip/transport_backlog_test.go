package sip

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// aRead is how many of the messages sent here one read may bring at most; the reading
// stops between reads, so a backlog may be that much over the limit.
var aRead = int(TransportBufferReadSize) / 200

// silentPeer sends and does not read until told to.
type silentPeer struct {
	conn net.Conn
	sent int
}

func options(from net.Conn, n int) string {
	return fmt.Sprintf("OPTIONS sip:b@127.0.0.1 SIP/2.0\r\nVia: SIP/2.0/TCP %s;branch=z9hG4bK-%d\r\nMax-Forwards: 70\r\n"+
		"From: <sip:a@127.0.0.1>;tag=1\r\nTo: <sip:b@127.0.0.1>\r\nCall-ID: silent-%d\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n",
		from.LocalAddr(), n, n)
}

func dialSmall(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.(*net.TCPConn).SetReadBuffer(64<<10))
	require.NoError(t, c.(*net.TCPConn).SetWriteBuffer(64<<10))
	return c.(*net.TCPConn)
}

// flood sends requests until one cannot be written for a while; it returns the most
// goroutines seen on the way.
func (p *silentPeer) flood(t *testing.T) (peak int) {
	t.Helper()
	for p.sent < 200_000 {
		msg := options(p.conn, p.sent)
		require.NoError(t, p.conn.SetWriteDeadline(time.Now().Add(time.Second)))
		n, err := io.WriteString(p.conn, msg)
		peak = max(peak, runtime.NumGoroutine())
		if err != nil {
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.NoError(t, p.conn.SetWriteDeadline(time.Time{}))
			go func() { _, _ = io.WriteString(p.conn, msg[n:]) }() // the rest of this one
			p.sent++
			return peak
		}
		p.sent++
	}
	t.Fatalf("%d requests taken from a peer that reads no answers", p.sent)
	return peak
}

// answers counts the responses that have come by the connection until all have.
func (p *silentPeer) answers(t *testing.T) int {
	t.Helper()
	got := 0
	stream, buf := NewParser().NewSIPStream(), make([]byte, 64<<10)
	require.NoError(t, p.conn.SetReadDeadline(time.Now().Add(30*time.Second)))
	for got < p.sent {
		n, err := p.conn.Read(buf)
		if err != nil {
			t.Logf("reading: %v", err)
			return got
		}
		if err := stream.ParseSIPStream(buf[:n], func(Message) { got++ }); err != nil && !errors.Is(err, ErrParseSipPartial) {
			t.Fatal(err)
		}
	}
	return got
}

// A peer that sends requests and does not read the answers is not read either: what it
// makes the node keep is bounded, and a peer that has only been slow gets every answer.
// Before, each request took a goroutine, as fast as they came.
func TestSilentReaderIsNotRead(t *testing.T) {
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	txl := NewTransactionLayer(tpl)
	txl.OnRequest(func(req *Request, tx *ServerTx) { _ = tx.Respond(NewResponseFromRequest(req, 200, "OK", nil)) })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = tpl.ServeTCP(l) }()
	t.Cleanup(func() { txl.Close(); _ = tpl.Close() })

	peer := &silentPeer{conn: dialSmall(t, l.Addr().String())}
	before := runtime.NumGoroutine()
	// the connection, its reader and the backlog
	require.LessOrEqual(t, peer.flood(t)-before, 2+2*(maxBacklog+aRead))
	require.Equal(t, peer.sent, peer.answers(t), "answers lost")
}

// Repeats of a 2xx pile up neither in a transaction that is stuck on the ACK nor, once it
// is gone, in the handler of responses without one. The peer in question repeats them
// and does not read.
func TestRepeated2xxDoNotPileUp(t *testing.T) {
	const repeats = 3000
	stuck := make(chan struct{})
	free := sync.OnceFunc(func() { close(stuck) })
	t.Cleanup(free)
	var strays atomic.Int32
	txl := newPlainTCPClient(t, WithTransactionLayerUnhandledResponseHandler(func(*Response) { strays.Add(1); <-stuck }))
	flood := make(chan struct{})
	peer := newFlakyPeer(t, func(c net.Conn, req *Request) {
		ok := NewResponseFromRequest(req, 200, "OK", nil).String()
		_, _ = io.WriteString(c, ok)
		go func() {
			for range flood {
				_, _ = io.WriteString(c, strings.Repeat(ok, repeats))
			}
		}()
	})
	req := tcpRequest(t, INVITE, peer.addr)
	tx, err := txl.Request(context.Background(), req)
	require.NoError(t, err)
	tx.OnRetransmission(func(*Response) { <-stuck })
	require.Equal(t, 200, (<-tx.Responses()).StatusCode)

	before := runtime.NumGoroutine()
	settled := func() (n int) {
		for last := -1; n != last; time.Sleep(200 * time.Millisecond) {
			last, n = n, runtime.NumGoroutine()
		}
		return n
	}
	flood <- struct{}{}
	require.LessOrEqual(t, settled()-before, maxBacklog, "in the transaction")

	txl.clientTransactions.drop(tx.key)
	flood <- struct{}{}
	require.LessOrEqual(t, settled()-before, 2*maxBacklog+aRead, "without one")
	require.NotZero(t, strays.Load(), "the check checks nothing")
	free()
	require.Eventually(t, func() bool { return strays.Load() == repeats }, 10*time.Second, time.Millisecond,
		"the reading has not gone on")
}

// However many provisional responses wait for a TU that is busy, the final one gets in
// line: over TCP it will not come again.
func TestFinalResponseIsAlwaysAdmitted(t *testing.T) {
	txl := newPlainTCPClient(t)
	peer := newFlakyPeer(t, func(c net.Conn, req *Request) {
		_, _ = io.WriteString(c, strings.Repeat(NewResponseFromRequest(req, 183, "Session Progress", nil).String(), 5*maxBacklog)+
			NewResponseFromRequest(req, 486, "Busy Here", nil).String())
	})
	tx, err := txl.Request(context.Background(), tcpRequest(t, INVITE, peer.addr))
	require.NoError(t, err)
	require.Eventually(t, func() bool { tx.mu.Lock(); defer tx.mu.Unlock(); return tx.final }, 5*time.Second, time.Millisecond)
	got := 0
	for deadline := time.After(5 * time.Second); ; got++ {
		select {
		case res := <-tx.Responses():
			if res.StatusCode == 486 {
				require.LessOrEqual(t, got, maxBacklog+1)
				return
			}
		case <-deadline:
			t.Fatalf("no final response after %d provisional", got)
		}
	}
}
