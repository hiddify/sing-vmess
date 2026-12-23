package vless

import (
	"net"

	"github.com/sagernet/sing-vmess"
	M "github.com/sagernet/sing/common/metadata"
)

// DialEarlyMuxConn returns a connection that carries Mux.Cool frames, with the VLESS request in the
// first write.
func (c *Client) DialEarlyMuxConn(conn net.Conn) (net.Conn, error) {
	return c.prepareConn(NewConn(conn, c.key, vmess.CommandMux, M.Socksaddr{}, c.flow), conn)
}
