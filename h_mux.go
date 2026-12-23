package vmess

// isOpen reports whether the client still has the connection. After the client ended one, writes
// to it went on: a canceled download was sent to its end, for the client to throw away.
func (c *serverSession) isOpen(sessionID uint16) bool {
	c.streamAccess.RLock()
	defer c.streamAccess.RUnlock()
	_, loaded := c.streams[sessionID]
	return loaded
}
