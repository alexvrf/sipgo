package sip

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// sourcesConn hands the reader one datagram per address from the channel.
type sourcesConn struct {
	from chan net.Addr
}

func (c *sourcesConn) ReadFrom(p []byte) (int, net.Addr, error) {
	addr, ok := <-c.from
	if !ok {
		return 0, nil, net.ErrClosed
	}
	return copy(p, "\r\n"), addr, nil
}
func (c *sourcesConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (c *sourcesConn) Close() error                              { return nil }
func (c *sourcesConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5060}
}
func (c *sourcesConn) SetDeadline(time.Time) error      { return nil }
func (c *sourcesConn) SetReadDeadline(time.Time) error  { return nil }
func (c *sourcesConn) SetWriteDeadline(time.Time) error { return nil }

func strangerAddr(i int) net.Addr {
	return &net.UDPAddr{IP: net.IPv4(10, byte(i>>16), byte(i>>8), byte(i)), Port: 5060}
}

// The pool holds a bounded number of senders, and they are the last ones to
// have spoken: a flood from ever new addresses neither eats the memory of the
// process nor pushes out a partner that keeps talking. Without the first the
// pool grew by 162 bytes for every address ever seen; without the second the
// response to a partner's request could leave from another port.
func TestUDPSourcesAreBounded(t *testing.T) {
	udp := &TransportUDP{}
	udp.init(NewParser())

	conn := &sourcesConn{from: make(chan net.Addr)}
	served := make(chan struct{})
	go func() { defer close(served); _ = udp.Serve(conn, func(Message) {}) }()

	partner := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 5060}
	silent := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 5060}
	conn.from <- partner
	conn.from <- silent
	// a request sent to itself: a partner may name this address in its Contact
	conn.from <- conn.LocalAddr()
	const flood = 2 * maxUDPSources
	for i := 0; i < flood; i++ {
		conn.from <- strangerAddr(i)
		if i%(maxUDPSources/2) == 0 {
			conn.from <- partner
		}
	}
	// The same sender again changes nothing, and is read once the pool has
	// settled after the one before it.
	conn.from <- strangerAddr(flood - 1)

	// the listener itself is there under its own address, whoever else has
	// spoken: without it requests leave from a socket of their own
	require.NotNil(t, udp.pool.getUnref(conn.LocalAddr().String()), "the listener is gone from under its own address")
	require.LessOrEqual(t, udp.pool.Size(), maxUDPSources+1)
	require.NotNil(t, udp.pool.getUnref(partner.String()), "the partner that kept talking is gone")
	require.NotNil(t, udp.pool.getUnref(strangerAddr(flood-1).String()), "the last sender is gone")
	require.Nil(t, udp.pool.getUnref(silent.String()), "the sender silent for the longest is still there")

	close(conn.from)
	<-served
	require.Zero(t, udp.pool.Size(), "addresses of a reader that stopped are left in the pool")
}

// The sender silent for the longest goes first, whenever it first appeared.
func TestRecentSourcesOrder(t *testing.T) {
	s := newRecentSources(3)
	var dropped []string
	for _, addr := range []string{"a", "b", "c", "a", "d", "a", "e"} {
		if d := s.touch(addr); d != "" {
			dropped = append(dropped, fmt.Sprintf("%s for %s", d, addr))
		}
	}
	require.Equal(t, []string{"b for d", "c for e"}, dropped)
	require.ElementsMatch(t, []string{"a", "d", "e"}, s.all())
}
