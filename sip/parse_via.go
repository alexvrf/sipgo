package sip

import (
	"errors"
	"net"
	"strconv"
	"strings"
)

func headerParserVia(headerName []byte, headerText string) (
	header Header, err error) {
	// sections := strings.Split(headerText, ",")
	h := ViaHeader{
		Params: HeaderParams{},
	}
	return &h, parseViaHeader(headerText, &h)
}

// parseViaHeader parses ViaHeader
// Note that although Via headers may contain a comma-separated list, RFC 3261 makes it clear that
// these should not be treated as separate logical Via headers, but as multiple values on a single
// Via header.
func parseViaHeader(headerText string, h *ViaHeader) error {
	h.Params = nil

	state := viaStateProtocol
	str := headerText
	var ind, nextInd int
	var err error
	for state != nil {
		state, nextInd, err = state(h, str[ind:])
		if err != nil {

			// Fix the offset
			if _, ok := err.(errComaDetected); ok {
				err = errComaDetected(ind + nextInd)
			}
			return err
		}
		ind += nextInd
	}
	return nil
}

type viaFSM func(h *ViaHeader, s string) (viaFSM, int, error)

func viaStateProtocol(h *ViaHeader, s string) (viaFSM, int, error) {
	ind := strings.IndexRune(s, '/')
	if ind < 0 {
		return nil, 0, errors.New("Malformed protocol name in Via header")
	}
	h.ProtocolName = strings.TrimSpace(s[:ind])
	return viaStateProtocolVersion, ind + 1, nil
}

func viaStateProtocolVersion(h *ViaHeader, s string) (viaFSM, int, error) {
	ind := strings.IndexRune(s, '/')
	if ind < 0 {
		return nil, 0, errors.New("Malformed protocol version in Via header")
	}
	h.ProtocolVersion = strings.TrimSpace(s[:ind])
	return viaStateProtocolTransport, ind + 1, nil
}

func viaStateProtocolTransport(h *ViaHeader, s string) (viaFSM, int, error) {
	ind := strings.IndexAny(s, " \t")
	if ind < 0 {
		return nil, 0, errors.New("Malformed transport in Via header")
	}
	h.Transport = strings.TrimSpace(s[:ind])
	return viaStateHost, ind + 1, nil
}

func viaStateHost(h *ViaHeader, s string) (viaFSM, int, error) {
	// IPv6 host literal: "[addr]" with optional ":port" and ";params".
	// The colons inside the IPv6 literal must not be confused with the
	// host:port separator, so this case is handled before the generic
	// colon-walking path below.
	if len(s) > 0 && s[0] == '[' {
		closeIdx := strings.Index(s, "]")
		if closeIdx < 0 {
			return nil, 0, errors.New("Malformed IPv6 host in Via header: no closing bracket")
		}
		// Only an IPv6 address goes between the brackets:
		// IPv6reference = "[" IPv6address "]" (RFC 3261 25.1), with
		// IPv6address from RFC 3986, an IPv4 tail included (RFC 5954 4.1).
		// Anything else used to become the host, and the builder, which
		// puts brackets back only around an IPv6 address, wrote [a:b] as
		// a:b and [] as an empty host: such a Via did not parse again, and
		// the response is sent by it (RFC 3261 18.2.2).
		// Store the bare IPv6 address without brackets; viaHostText()
		// puts them back at serialization time.
		addr := s[1:closeIdx]
		if !isViaIPv6(addr) {
			return nil, 0, errors.New("Malformed IPv6 host in Via header")
		}
		h.Host = addr

		rest := s[closeIdx+1:]
		baseOff := closeIdx + 1
		if len(rest) == 0 {
			return nil, 0, nil
		}
		if rest[0] == ':' {
			// Optional port follows the IPv6 literal.
			endIdx := strings.IndexByte(rest, ';')
			var portStr string
			if endIdx < 0 {
				portStr = rest[1:]
			} else {
				portStr = rest[1:endIdx]
			}
			port, err := strconv.Atoi(strings.TrimSpace(portStr))
			if err != nil {
				return nil, 0, nil
			}
			h.Port = port
			if endIdx < 0 {
				return nil, 0, nil
			}
			return viaStateParams, baseOff + endIdx + 1, nil
		}
		if rest[0] == ';' {
			return viaStateParams, baseOff + 1, nil
		}
		// Only a port, params or the next via-parm may follow the bracket
		// (RFC 3261 25.1, 7.3.1). Anything else used to cut the parse short
		// silently and drop the branch, and transaction matching with it
		// (RFC 3261 17.2.3).
		return nil, 0, errors.New("Malformed Via header: unexpected character after IPv6 host")
	}

	var colonInd int
	var endIndex int = len(s)
	var err error
loop:
	for i, c := range s {
		switch c {
		case ';':
			endIndex = i
			break loop
		case ':':
			colonInd = i
			// Uri has port
		}
	}

	if colonInd > 0 {
		h.Port, err = strconv.Atoi(s[colonInd+1 : endIndex])
		if err != nil {
			return nil, 0, nil
		}
		h.Host = strings.TrimSpace(s[:colonInd])
	} else {
		h.Host = strings.TrimSpace(s[:endIndex])
	}

	// No colon in a host without brackets (RFC 3261 25.1): a:b:5060 made
	// the host a:b, and the builder, which brackets any host with a colon
	// as an IPv6 address, would write it back as [a:b].
	if strings.IndexByte(h.Host, ':') >= 0 {
		return nil, 0, errors.New("Malformed host in Via header")
	}

	if endIndex == len(s) {
		return nil, 0, nil
	}

	// return nil, "", nil
	return viaStateParams, endIndex + 1, nil
}

// isViaIPv6 reports whether s, written between brackets, is an IPv6
// address: IPv6reference = "[" IPv6address "]" (RFC 3261 25.1, RFC 5954
// 4.1). net.ParseIP takes the same text forms and no zone; the colon keeps
// out a bare IPv4 address, which the grammar does not allow in brackets.
func isViaIPv6(s string) bool {
	return strings.IndexByte(s, ':') >= 0 && net.ParseIP(s) != nil
}

// viaHostText writes a Via host back the way it was parsed: an address
// with a colon is an IPv6 address and goes in brackets, whatever net.IP
// makes of it. uriIP() left out addresses with an IPv4 tail that net.IP
// maps to IPv4 (::ffff:10.0.0.1), and such a Via did not parse again.
// A host the sender already wrote in brackets (WithClientHostname("[::1]"))
// is written as is, as uriIP() did: parsing never yields one, and a second
// pair of brackets would not parse.
func viaHostText(host string) string {
	if strings.IndexByte(host, ':') >= 0 && !strings.HasPrefix(host, "[") {
		return "[" + host + "]"
	}
	return host
}

func viaStateParams(h *ViaHeader, s string) (viaFSM, int, error) {
	var err error
	coma := strings.IndexRune(s, ',')
	if coma > 0 {
		_, err = UnmarshalHeaderParams(s[:coma], ';', ',', &h.Params)
		if err != nil {
			return nil, 0, err
		}
		return viaStateProtocol, coma, errComaDetected(coma)
	}

	_, err = UnmarshalHeaderParams(s, ';', '\r', &h.Params)
	return nil, 0, err
}
