package sip

// compactNames maps the compact form of a header field name to the full name.
// "A compact form MAY be substituted for the longer form of a header field name
// at any time without changing the semantics of the message", and
// "implementations MUST accept both the long and short forms of each header
// name" (RFC 3261 7.3.3). One-letter names are assigned only by an RFC (27.3);
// these are all of them in the IANA registry "Session Initiation Protocol (SIP)
// Parameters, Header Fields".
var compactNames = map[byte]string{
	'a': "Accept-Contact",      // RFC 3841
	'b': "Referred-By",         // RFC 3892
	'c': "Content-Type",        // RFC 3261
	'd': "Request-Disposition", // RFC 3841
	'e': "Content-Encoding",    // RFC 3261
	'f': "From",                // RFC 3261
	'i': "Call-ID",             // RFC 3261
	'j': "Reject-Contact",      // RFC 3841
	'k': "Supported",           // RFC 3261
	'l': "Content-Length",      // RFC 3261
	'm': "Contact",             // RFC 3261
	'o': "Event",               // RFC 6665
	'r': "Refer-To",            // RFC 3515
	's': "Subject",             // RFC 3261
	't': "To",                  // RFC 3261
	'u': "Allow-Events",        // RFC 6665
	'v': "Via",                 // RFC 3261
	'x': "Session-Expires",     // RFC 4028
	'y': "Identity",            // RFC 8224
}

// fullHeaderName returns the full name of a header written in its compact form.
func fullHeaderName(name []byte) (full string, ok bool) {
	if len(name) != 1 {
		return "", false
	}
	full, ok = compactNames[name[0]|0x20] // names are case-insensitive (7.3.1)
	return full, ok
}
