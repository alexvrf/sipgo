package sip

import (
	"errors"
	"testing"
)

// A bare LF is not a line end and has no place in a header value (RFC 3261 7,
// 25.1: header-value is TEXT-UTF8char, UTF8-CONT and LWS, and LWS breaks a line
// with CRLF only). The parser took it as part of the value, and an application
// passed it on with every header it copies: a peer that ends lines at LF got a
// header of the sender's choice under the application's name.
func TestParseRejectsBareLF(t *testing.T) {
	const head = "OPTIONS sip:b@192.0.2.2 SIP/2.0\r\nVia: SIP/2.0/UDP 192.0.2.1:5060;branch=z9hG4bKx\r\n"
	const tail = "From: <sip:a@192.0.2.1>;tag=1\r\nTo: <sip:b@192.0.2.2>\r\nCall-ID: lf\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n"
	for name, msg := range map[string]string{
		"generic value":  head + "X-Trunk: 1\nP-Asserted-Identity: <sip:evil@192.0.2.9>\r\n" + tail,
		"start of value": head + "X-Trunk:\n 1\r\n" + tail,
		"folded line":    head + "X-Trunk: 1\r\n 2\nX: 3\r\n" + tail,
		"display name":   head + "Contact: \"a\nb\" <sip:a@192.0.2.1>\r\n" + tail,
		"From":           head + "From: \"a\nb\" <sip:a@192.0.2.1>;tag=1\r\n" + tail,
		"start line":     "OPTIONS sip:b@192.0.2.2\n SIP/2.0\r\n" + head[33:] + tail,
	} {
		p := NewParser()
		_, err := p.ParseSIP([]byte(msg))
		if !errors.Is(err, ErrParseLineNoCRLF) {
			t.Errorf("%s: accepted, error %v", name, err)
			continue
		}
		if err := p.NewSIPStream().ParseSIPStream([]byte(msg), func(Message) {
			t.Errorf("%s: accepted from a stream", name)
		}); !errors.Is(err, ErrParseLineNoCRLF) {
			t.Errorf("%s: from a stream, error %v", name, err)
		}
	}
}
