package sip

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Every compact form is found by the full name of the header, and is what the
// full name would have been: "implementations MUST accept both the long and
// short forms of each header name" (RFC 3261 7.3.3). Only seven of them were:
// "k: timer, 100rel" was stored as a header named "k", so a caller that shortens
// its headers supported neither session timers nor reliable provisionals.
func TestParseCompactHeaderNames(t *testing.T) {
	values := map[string]string{
		"Accept-Contact":      "*;audio",
		"Referred-By":         "<sip:ref@192.0.2.1>",
		"Content-Type":        "application/sdp",
		"Request-Disposition": "proxy, recurse",
		"Content-Encoding":    "gzip",
		"From":                "<sip:a@192.0.2.1>;tag=1",
		"Call-ID":             "compact",
		"Reject-Contact":      "*;video",
		"Supported":           "timer, 100rel",
		"Content-Length":      "0",
		"Contact":             "<sip:a@192.0.2.1:5060>",
		"Event":               "refer",
		"Refer-To":            "<sip:c@192.0.2.3>",
		"Subject":             "hello",
		"To":                  "<sip:b@192.0.2.2>",
		"Allow-Events":        "refer",
		"Via":                 "SIP/2.0/UDP 192.0.2.1:5060;branch=z9hG4bKx",
		"Session-Expires":     "1800;refresher=uac",
		"Identity":            "eyJhbGciOiJFUzI1NiJ9..sig;info=<https://cert.example.org/c.pem>",
	}
	require.Len(t, compactNames, len(values), "a compact form without a check here")

	for _, letterCase := range []func(string) string{strings.ToLower, strings.ToUpper} {
		var short, full strings.Builder
		for _, b := range []*strings.Builder{&short, &full} {
			b.WriteString("INVITE sip:b@192.0.2.2 SIP/2.0\r\nCSeq: 1 INVITE\r\nMax-Forwards: 70\r\n")
		}
		for letter, name := range compactNames {
			require.Contains(t, values, name)
			short.WriteString(letterCase(string(letter)) + ": " + values[name] + "\r\n")
			full.WriteString(name + ": " + values[name] + "\r\n")
		}
		short.WriteString("\r\n")
		full.WriteString("\r\n")

		got, err := ParseMessage([]byte(short.String()))
		require.NoError(t, err)
		want, err := ParseMessage([]byte(full.String()))
		require.NoError(t, err)
		for name := range values {
			require.NotNil(t, got.(*Request).GetHeader(name), "%s is not found by its name", name)
			require.IsType(t, want.(*Request).GetHeader(name), got.(*Request).GetHeader(name))
			require.Equal(t, want.(*Request).GetHeader(name).String(), got.(*Request).GetHeader(name).String())
		}
	}
}

// A one-letter name nobody has assigned stays as it is.
func TestParseUnknownLetterHeader(t *testing.T) {
	msg, err := ParseMessage([]byte("INVITE sip:b@192.0.2.2 SIP/2.0\r\nCSeq: 1 INVITE\r\nz: 1\r\n\r\n"))
	require.NoError(t, err)
	require.Equal(t, "z: 1", msg.(*Request).GetHeader("z").String())
}
