package sip

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// logSources keeps the "source" of the last line with each message.
type logSources struct {
	mu   sync.Mutex
	seen map[string]string
}

func (l *logSources) Enabled(context.Context, slog.Level) bool { return true }
func (l *logSources) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logSources) WithGroup(string) slog.Handler            { return l }
func (l *logSources) Handle(_ context.Context, r slog.Record) error {
	source := "none"
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "source" {
			source = a.Value.String()
		}
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen[r.Message] = source
	return nil
}

// A line about a message that could not be used names the address it came from.
// Without it the sender had to be made out of the text of the message, and that
// is what the sender wrote.
func TestLogNamesTheSender(t *testing.T) {
	lines := &logSources{seen: map[string]string{}}
	log := slog.New(lines)
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil, WithTransportLayerLogger(log),
		// one supplied by the caller logs where the layer does
		WithTransportLayerTransports(TransportsConfig{TCP: &TransportTCP{}}))
	txl := NewTransactionLayer(tpl, WithTransactionLayerLogger(log))
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var served sync.WaitGroup
	served.Go(func() { _ = tpl.ServeUDP(udp) })
	served.Go(func() { _ = tpl.ServeTCP(tcp) })
	t.Cleanup(func() {
		_, _ = udp.Close(), tcp.Close()
		served.Wait()
		txl.Close()
		_ = tpl.Close()
	})

	const noVia = "OPTIONS sip:b@127.0.0.1 SIP/2.0\r\nFrom: <sip:a@127.0.0.1>;tag=1\r\nTo: <sip:b@127.0.0.1>\r\n" +
		"Call-ID: a\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n"
	for _, c := range []struct{ network, message, line string }{
		{"udp", "not a SIP message\r\n\r\n", "failed to parse"},
		{"tcp", "not a SIP message\r\n\r\n", "failed to parse"},
		{"udp", noVia, "Server tx failed to handle request"},
		{"udp", "SIP/2.0 200 OK\r\nCall-ID: a\r\nContent-Length: 0\r\n\r\n", "Client tx failed to handle response"},
	} {
		to := udp.LocalAddr().String()
		if c.network == "tcp" {
			to = tcp.Addr().String()
		}
		conn, err := net.Dial(c.network, to)
		require.NoError(t, err)
		_, err = conn.Write([]byte(c.message))
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			lines.mu.Lock()
			defer lines.mu.Unlock()
			return lines.seen[c.line] == conn.LocalAddr().String()
		}, 5*time.Second, time.Millisecond, "%s: %q does not name %s: %v", c.network, c.line, conn.LocalAddr(), lines.seen)
		_ = conn.Close()
	}
}
