package vless

// tlsRecordEnd walks b as TLS records. The first skip bytes finish a record of type typ from an
// earlier write. It returns the end of the last complete application data record (0 if there is
// none, or if b holds a handshake record), how many bytes of the last record are still to come
// (-1 if b is not TLS records or ends inside a record header) and the type of that record.
func tlsRecordEnd(b []byte, skip int, typ byte) (end int, remaining int, lastType byte) {
	if skip < 0 { // unknown: take b as the start of a record
		skip = 0
	}
	i := skip
	handshake := skip > 0 && typ == 0x16
	if skip > 0 && typ == 0x17 && i <= len(b) {
		end = skip
	}
	for i+5 <= len(b) {
		typ = b[i]
		if typ < 0x14 || typ > 0x17 || b[i+1] != 0x03 {
			return 0, -1, 0
		}
		handshake = handshake || typ == 0x16
		next := i + 5 + (int(b[i+3])<<8 | int(b[i+4]))
		if typ == 0x17 && next <= len(b) {
			end = next
		}
		i = next
	}
	if handshake {
		end = 0
	}
	if i < len(b) {
		return end, -1, 0
	}
	return end, i - len(b), typ
}
