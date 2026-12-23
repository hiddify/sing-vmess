package vless

import (
	"bytes"
	"crypto/rand"
	"net"
	"testing"

	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/logger"
)

type hRecordConn struct {
	net.Conn
	written bytes.Buffer
}

func (c *hRecordConn) Write(b []byte) (int, error) { return c.written.Write(b) }

func hTLSRecord(typ byte, n int) []byte {
	record := make([]byte, 5+n)
	record[0], record[1], record[2], record[3], record[4] = typ, 3, 3, byte(n>>8), byte(n)
	rand.Read(record[5:])
	return record
}

// hUnpad reads the Vision blocks of b: the content and the last command.
func hUnpad(t *testing.T, b []byte) (content []byte, command byte) {
	t.Helper()
	b = b[16:]
	for len(b) > 0 {
		command = b[0]
		contentLen, paddingLen := int(b[1])<<8|int(b[2]), int(b[3])<<8|int(b[4])
		content = append(content, b[5:5+contentLen]...)
		b = b[5+contentLen+paddingLen:]
		if command != commandPaddingContinue && len(b) > 0 {
			t.Fatalf("%d bytes after the last block", len(b))
		}
	}
	return
}

// https://github.com/XTLS/Xray-core/issues/7164: with records back to back and cut by the writes,
// the padding never ended and the connection never became direct.
func TestH_VisionSwitchesOnBackToBackRecords(t *testing.T) {
	up := append(hTLSRecord(0x14, 1), hTLSRecord(0x17, 53)...)
	down := hTLSRecord(0x16, 1679)
	for i := 0; i < 8; i++ {
		up = append(up, hTLSRecord(0x17, 16401)...)
		down = append(down, hTLSRecord(0x17, 16401)...)
	}
	for _, testCase := range []struct {
		name    string
		stream  []byte
		batches []int // then 64 KiB each
		want    int   // where the padding should end
	}{
		{"upload, first batch ends on the boundary", up, []int{64}, 64},
		{"upload, 8 KiB first batch", up, []int{8192}, 64},
		{"upload, boundary inside a short batch", up, []int{100}, 64},
		{"download, records cut by every batch", down, []int{1684, 8192, 16384}, 1684 + 16406},
		{"download, 64 KiB batches", down, []int{1684}, 1684 + 3*16406},
	} {
		for _, direct := range []bool{true, false} {
			padded, raw := &hRecordConn{}, &hRecordConn{}
			conn := &VisionConn{
				Conn: padded, writer: bufio.NewVectorisedWriter(padded), directConn: raw, logger: logger.NOP(),
				isTLS: true, isTLS12orAbove: true, enableXTLS: direct, canSplice: true, isPadding: true, writeUUID: true,
			}
			paddedLen := 0
			for i, j := 0, 0; i < len(testCase.stream); j++ {
				n := 65536
				if j < len(testCase.batches) {
					n = testCase.batches[j]
				}
				if left := len(testCase.stream) - i; n > left {
					n = left
				}
				written, err := conn.Write(testCase.stream[i : i+n])
				if err != nil || written != n {
					t.Fatal(testCase.name, ": wrote ", written, " of ", n, ": ", err)
				}
				i += n
				paddedLen = padded.written.Len()
			}
			command := byte(commandPaddingDirect)
			all := padded.written.Bytes()[:paddedLen]
			var tail []byte
			if !direct {
				command = commandPaddingEnd
				tail = testCase.stream[testCase.want:]
				if !bytes.HasSuffix(all, tail) {
					t.Fatal(testCase.name, ": the rest is not sent as it is")
				}
				all = all[:len(all)-len(tail)]
			} else {
				tail = raw.written.Bytes()
			}
			content, last := hUnpad(t, all)
			if last != command {
				t.Errorf("%s: padding ended with %d, want %d", testCase.name, last, command)
			}
			if len(content) != testCase.want {
				t.Errorf("%s: padding ended at %d, want %d", testCase.name, len(content), testCase.want)
			}
			if !bytes.Equal(append(content, tail...), testCase.stream) {
				t.Errorf("%s: the stream changed", testCase.name)
			}
		}
	}
}

func TestH_TLSRecordEnd(t *testing.T) {
	hs, ad := hTLSRecord(0x16, 100), hTLSRecord(0x17, 100)
	join := func(b ...[]byte) []byte { return bytes.Join(b, nil) }
	for _, testCase := range []struct {
		name           string
		data           []byte
		skip           int
		typ            byte
		end, remaining int
		lastType       byte
	}{
		{"aligned", join(ad, ad), 0, 0, 210, 0, 0x17},
		{"cut", join(ad, ad[:50]), 0, 0, 105, 55, 0x17},
		{"carried data", join(ad[60:], ad), 45, 0x17, 150, 0, 0x17},
		{"carried data, cut", join(ad[60:], ad[:50]), 45, 0x17, 45, 55, 0x17},
		{"carried handshake", join(hs[60:], ad), 45, 0x16, 0, 0, 0x17},
		{"inside a record", ad[:50], 80, 0x17, 0, 30, 0x17},
		{"handshake", join(hs, ad), 0, 0, 0, 0, 0x17},
		{"cut header", join(ad, ad[:3]), 0, 0, 105, -1, 0},
		{"not tls", []byte("GET / HTTP/1.1\r\n\r\n"), 0, 0, 0, -1, 0},
	} {
		end, remaining, lastType := tlsRecordEnd(testCase.data, testCase.skip, testCase.typ)
		if end != testCase.end || remaining != testCase.remaining || lastType != testCase.lastType {
			t.Errorf("%s: got (%d, %d, %#x), want (%d, %d, %#x)", testCase.name, end, remaining, lastType, testCase.end, testCase.remaining, testCase.lastType)
		}
	}
}
