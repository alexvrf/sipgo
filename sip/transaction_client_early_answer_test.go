package sip

import (
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// answeringConn is a connection whose peer answers before the write of the
// request returns: the response is read and handed to the transaction while
// ClientTx.Init is still inside WriteMsg. On a wire that takes a peer on the
// same host or a goroutine that lost the processor right after sendto.
type answeringConn struct {
	answer func() // called once, on the first request

	mu   sync.Mutex
	sent []Message
}

func (c *answeringConn) WriteMsg(msg Message) error {
	c.mu.Lock()
	c.sent = append(c.sent, msg)
	first := len(c.sent) == 1
	c.mu.Unlock()
	if first {
		// in its own goroutine, as the transport layer does: a response is
		// passed up only once somebody reads it
		done := make(chan struct{})
		go func() { defer close(done); c.answer() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			panic("the response is not taken while the request is being written")
		}
	}
	return nil
}

func (c *answeringConn) acks() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, m := range c.sent {
		if r, ok := m.(*Request); ok && r.IsAck() {
			n++
		}
	}
	return n
}

func (c *answeringConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5060}
}
func (c *answeringConn) Ref(int) int            { return 1 }
func (c *answeringConn) TryClose() (int, error) { return 1, nil }
func (c *answeringConn) Close() error           { return nil }

// startAnswered runs a client transaction for method whose request is
// answered with code before Init has returned.
func startAnswered(t *testing.T, method RequestMethod, code int) (*ClientTx, *answeringConn, *Response) {
	t.Helper()
	req := testCreateRequest(t, string(method), "sip:b@127.0.0.99:5060", "UDP", "127.0.0.2:5060")
	conn := &answeringConn{}
	tx := NewClientTx("early-answer", req, conn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(tx.Terminate)
	res := NewResponseFromRequest(req, code, "early", nil)
	conn.answer = func() { tx.Receive(res) }
	go func() {
		for {
			select {
			case <-tx.Responses():
			case <-tx.Done():
				return
			}
		}
	}()
	require.NoError(t, tx.Init())
	return tx, conn, res
}

// restoreTimers puts the package timers back after the test.
func restoreTimers(t *testing.T) {
	a, b, d, f, k := Timer_A, Timer_B, Timer_D, Timer_F, Timer_K
	t.Cleanup(func() { Timer_A, Timer_B, Timer_D, Timer_F, Timer_K = a, b, d, f, k })
}

func requireAlive(t *testing.T, tx *ClientTx, d time.Duration, what string) {
	t.Helper()
	start := time.Now()
	select {
	case <-tx.Done():
		t.Fatalf("%s: the transaction is over after %v: %v", what, time.Since(start).Round(time.Millisecond), tx.Err())
	case <-time.After(d):
	}
}

// A provisional response read before the timers are set leaves none of them
// running. RFC 3261 17.1.1.2 stops both on the first 1xx: a callee may ring
// for minutes. Set after the write, Timer B was started behind the state that
// had stopped it, and an INVITE still ringing was ended 32 s later — the
// caller got 503 (emiago/sipgo#403).
func TestClientTxProvisionalBeforeTimers(t *testing.T) {
	restoreTimers(t)
	Timer_A, Timer_B = 50*time.Millisecond, 200*time.Millisecond

	tx, conn, _ := startAnswered(t, INVITE, 180)
	requireAlive(t, tx, 4*Timer_B, "the callee is ringing")
	conn.mu.Lock()
	defer conn.mu.Unlock()
	require.Len(t, conn.sent, 1, "INVITE is retransmitted in Proceeding")
}

// A final response read before the timers are set keeps the transaction for
// its whole time in Completed: Timer D for an INVITE (RFC 3261 17.1.1.2),
// Timer K for the rest (17.1.2.2). That time was still zero, so the
// transaction was gone at once, and the peer's retransmitted refusal found
// nobody to send the ACK — it went on until Timer H.
func TestClientTxFinalBeforeTimers(t *testing.T) {
	restoreTimers(t)
	Timer_A, Timer_B, Timer_F = 50*time.Millisecond, 200*time.Millisecond, 200*time.Millisecond
	Timer_D, Timer_K = time.Second, time.Second

	t.Run("INVITE", func(t *testing.T) {
		tx, conn, refusal := startAnswered(t, INVITE, 486)
		requireAlive(t, tx, 2*Timer_B, "Timer D has not run out")
		require.Equal(t, 1, conn.acks())
		tx.Receive(refusal)
		require.Equal(t, 2, conn.acks(), "a retransmitted refusal is not acknowledged")
	})
	t.Run("OPTIONS", func(t *testing.T) {
		tx, _, _ := startAnswered(t, OPTIONS, 200)
		requireAlive(t, tx, 2*Timer_B, "Timer K has not run out")
	})
}
