package vless

import (
	"bytes"
	"testing"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
)

// Vision padding was whatever the pooled buffer held before: data of other connections went to the server.
func TestH_VisionPaddingLeaksNothing(t *testing.T) {
	for i := 0; i < 20; i++ {
		var used []*buf.Buffer
		for size := 1024; size <= 4096; size *= 2 {
			for j := 0; j < 64; j++ {
				buffer := buf.NewSize(size)
				copy(buffer.FreeBytes(), bytes.Repeat([]byte("s"), size))
				used = append(used, buffer)
			}
		}
		buf.ReleaseMulti(used)
		block := (&VisionConn{logger: logger.NOP()}).padding(nil, commandPaddingContinue, true)
		if block.Len() < 900 {
			t.Fatal("no padding: ", block.Len())
		}
		if bytes.IndexByte(block.From(5), 's') >= 0 {
			t.Fatal("the padding holds old data")
		}
		block.Release()
	}
}
