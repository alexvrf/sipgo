package sip

import "container/list"

// maxUDPSources is how many sender addresses one UDP reader keeps in the pool.
//
// The reader files the listening socket under the source of every datagram,
// before it is parsed, so that the response leaves from the socket the request
// came to. Nothing took those addresses out again: a million of them — spoofed
// ones cost the sender nothing — held 162 MB until the process ended. Only the
// address of a request that is being answered has to be there, and such an
// address is among the last ones to have spoken.
const maxUDPSources = 1 << 16

// recentSources keeps addresses in the order they last spoke. The order of
// arrival would not do: a partner that has been sending for hours is the oldest
// entry, and the first stranger after its request would push it out before the
// request is answered — the response would leave from a new socket with a port
// of its own (serverRequestConnection).
type recentSources struct {
	max   int
	order *list.List // of string, the most recent in front
	items map[string]*list.Element
}

func newRecentSources(max int) *recentSources {
	return &recentSources{max: max, order: list.New(), items: make(map[string]*list.Element)}
}

// touch makes addr the most recent one. If that is one address too many, the
// one silent for the longest is forgotten and returned.
func (s *recentSources) touch(addr string) (dropped string) {
	if e, ok := s.items[addr]; ok {
		s.order.MoveToFront(e)
		return ""
	}
	s.items[addr] = s.order.PushFront(addr)
	if s.order.Len() <= s.max {
		return ""
	}
	dropped = s.order.Remove(s.order.Back()).(string)
	delete(s.items, dropped)
	return dropped
}

// all returns every address kept.
func (s *recentSources) all() []string {
	addrs := make([]string, 0, len(s.items))
	for addr := range s.items {
		addrs = append(addrs, addr)
	}
	return addrs
}
