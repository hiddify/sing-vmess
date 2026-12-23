package vmess

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type hMuxHandler struct {
	conns   chan net.Conn
	packets chan N.PacketConn
}

func (h *hMuxHandler) NewConnectionEx(_ context.Context, conn net.Conn, _, _ M.Socksaddr, _ N.CloseHandlerFunc) {
	h.conns <- conn
}

func (h *hMuxHandler) NewPacketConnectionEx(_ context.Context, conn N.PacketConn, _, _ M.Socksaddr, _ N.CloseHandlerFunc) {
	h.packets <- conn
}

func hMuxServer(t *testing.T) (net.Conn, *hMuxHandler) {
	client, server := net.Pipe()
	handler := &hMuxHandler{make(chan net.Conn, 10), make(chan N.PacketConn, 10)}
	go HandleMuxConnection(context.Background(), server, M.Socksaddr{}, handler)
	t.Cleanup(func() { client.Close(); server.Close() })
	client.SetDeadline(time.Now().Add(20 * time.Second))
	return client, handler
}

func hMuxFrame(id uint16, status byte, network byte, data []byte) []byte {
	var meta bytes.Buffer
	binary.Write(&meta, binary.BigEndian, id)
	meta.WriteByte(status)
	if data != nil {
		meta.WriteByte(OptionData)
	} else {
		meta.WriteByte(0)
	}
	if status == StatusNew {
		meta.WriteByte(network)
		AddressSerializer.WriteAddrPort(&meta, M.ParseSocksaddr("10.0.0.1:80"))
	}
	var frame bytes.Buffer
	binary.Write(&frame, binary.BigEndian, uint16(meta.Len()))
	frame.Write(meta.Bytes())
	if data != nil {
		binary.Write(&frame, binary.BigEndian, uint16(len(data)))
		frame.Write(data)
	}
	return frame.Bytes()
}

func hMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// A connection nobody reads, as while its destination is dialed, does not stop the others.
func TestH_MuxOneUnreadConnectionDoesNotStopOthers(t *testing.T) {
	client, handler := hMuxServer(t)
	data := bytes.Repeat([]byte("0123456789abcdef"), 512)
	_, err := client.Write(hMuxFrame(1, StatusNew, NetworkTCP, data))
	hMust(t, err)
	dead := <-handler.conns
	for i := 0; i < 20; i++ {
		client.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_, err = client.Write(hMuxFrame(1, StatusKeep, 0, data))
		hMust(t, err)
	}
	_, err = client.Write(hMuxFrame(2, StatusNew, NetworkTCP, []byte("hello")))
	hMust(t, err)
	got := make([]byte, 5)
	_, err = io.ReadFull(<-handler.conns, got)
	hMust(t, err)

	// what was sent before the client's end is still read, whole
	_, err = client.Write(hMuxFrame(1, StatusEnd, 0, nil))
	hMust(t, err)
	all, err := io.ReadAll(dead)
	hMust(t, err)
	if !bytes.Equal(all, bytes.Repeat(data, 21)) {
		t.Fatal("got ", len(all), " bytes")
	}
}

// A full queue is ended after a while, and what it holds is bounded.
func TestH_MuxStalledConnectionEnds(t *testing.T) {
	timeout, limit := muxStallTimeout, muxQueueLimit
	muxStallTimeout, muxQueueLimit = 300*time.Millisecond, 64<<10
	defer func() { muxStallTimeout, muxQueueLimit = timeout, limit }()
	client, handler := hMuxServer(t)
	go func() {
		client.Write(hMuxFrame(1, StatusNew, NetworkTCP, make([]byte, 8192)))
		for i := 0; i < 8; i++ {
			client.Write(hMuxFrame(1, StatusKeep, 0, make([]byte, 8192)))
		}
		client.Write(hMuxFrame(2, StatusNew, NetworkTCP, []byte("hello")))
	}()
	<-handler.conns
	end := make([]byte, 6)
	_, err := io.ReadFull(client, end)
	hMust(t, err)
	if !bytes.Equal(end, []byte{0, 4, 0, 1, StatusEnd, OptionError}) {
		t.Fatal(end)
	}
	_, err = io.ReadFull(<-handler.conns, make([]byte, 5))
	hMust(t, err)
}

// Packets nobody reads are dropped, and the ones kept stay whole.
func TestH_MuxPacketsAreDropped(t *testing.T) {
	limit := muxQueueLimit
	muxQueueLimit = 16 << 10
	defer func() { muxQueueLimit = limit }()
	client, handler := hMuxServer(t)
	packet := func(i int) []byte { return bytes.Repeat([]byte{byte(i)}, 1000) }
	_, err := client.Write(hMuxFrame(1, StatusNew, NetworkUDP, packet(0)))
	hMust(t, err)
	for i := 1; i < 100; i++ {
		_, err = client.Write(hMuxFrame(1, StatusKeep, 0, packet(i)))
		hMust(t, err)
	}
	conn := <-handler.packets
	for i := 0; i < 10; i++ {
		buffer := buf.NewPacket()
		destination, err := conn.ReadPacket(buffer)
		hMust(t, err)
		if !bytes.Equal(buffer.Bytes(), packet(i)) || destination.String() != "10.0.0.1:80" {
			t.Fatal(i, destination, buffer.Len())
		}
		buffer.Release()
	}
	go io.Copy(io.Discard, client) // the end that Close sends
	hMust(t, conn.Close())
}
