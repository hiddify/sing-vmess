package vmess

import (
	"bytes"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

func TestH_HeaderPaddingLeaksNothing(t *testing.T) {
	const paddingLen = 15
	storage := bytes.Repeat([]byte("s"), 256)
	header := buf.With(storage)
	conn := &rawClientConn{command: CommandTCP, destination: M.ParseSocksaddr("192.0.2.1:80")}
	if err := conn.encodeHeader(header, paddingLen); err != nil {
		t.Fatal(err)
	}
	padding := header.Bytes()[header.Len()-4-paddingLen : header.Len()-4]
	if !bytes.Equal(padding, make([]byte, paddingLen)) {
		t.Fatalf("the padding holds old data: %q", padding)
	}
}
