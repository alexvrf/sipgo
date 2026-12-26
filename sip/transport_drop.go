package sip

// DropStreams takes all TCP and TLS connections open now out of use and returns
// how many there were. The transports go on: listeners accept, requests dial.
//
// It is for a node whose address has moved to another one. What a peer sends by
// such a connection reaches the other node, and that one answers with a reset;
// what this node would send by it, once the address is back, may find the peer's
// side long gone, and the request is lost. Called after the address is off the
// interface, it is silent: the FIN has no source to go from, and a peer that ends
// its transactions with their connection keeps them.
func (l *TransportLayer) DropStreams() int {
	var conns []Connection
	if l.tcp != nil {
		conns = append(conns, l.tcp.pool.drain()...)
	}
	if l.tls != nil {
		conns = append(conns, l.tls.pool.drain()...)
	}
	// Out of the pool they are of no use to anyone already; closing thousands of
	// sockets takes a while, and the caller has an address to give up.
	go func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	return len(conns)
}

// drain empties the pool, which stays open, and returns what it held, each
// connection once.
func (p *ConnectionPool) drain() []Connection {
	p.mu.Lock()
	defer p.mu.Unlock()
	seen := make(map[Connection]bool, len(p.m))
	out := make([]Connection, 0, len(p.m))
	for _, c := range p.m {
		if !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	p.m = make(map[string]Connection)
	return out
}
