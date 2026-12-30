// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// gateway is the other side of a Conn.
type gateway struct {
	*testing.T
	net.PacketConn
	peer net.Addr
}

// receive returns the next message. Every datagram must hold exactly one.
func (g *gateway) receive() Message {
	g.Helper()
	buf := make([]byte, 2048)
	if err := g.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		g.Fatal(err)
	}
	n, peer, err := g.ReadFrom(buf)
	if err != nil {
		g.Fatal(err)
	}
	g.peer = peer
	m, err := ParseMessage(buf[:n])
	if err != nil {
		g.Fatalf("datagram %x: %v", buf[:n], err)
	}
	return m
}

func (g *gateway) send(b []byte) {
	g.Helper()
	if _, err := g.WriteTo(b, g.peer); err != nil {
		g.Fatal(err)
	}
}

func TestRun(t *testing.T) {
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := &gateway{T: t, PacketConn: listener}
	defer g.Close()

	set := make(chan Value, 2)
	node := &Node{
		Identity:   Identity{0xffff, 1, 1},
		Objects:    []Object{{Sensor: Range{Type: State, Size: 1, Max: 1}, Actuator: Range{Type: State, Size: 1, Max: 1}}},
		OnActuator: func(_ uint16, v Value) { set <- v },
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, err := Dial(ctx, g.LocalAddr().String(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	received := make(chan Message, 10)
	ended := make(chan error, 1)
	go func() { ended <- conn.Run(ctx, func(m Message) { received <- m }, node) }()

	if a, err := ParseAddress(g.receive().Data); err != nil || a != (AddressMessage{Identity: node.Identity}) {
		t.Fatalf("first message %+v (%v), want a request for an address", a, err)
	}
	assign := AddressMessage{Identity: node.Identity, Action: AddressAssign, Address: 8, Engine: 2, Services: ServiceValid}
	b, err := Message{To: Broadcast, From: 1, Data: assign.bytes()}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	split := reference(t, "messages.txt")["button"]
	g.send(split[:9]) // A message cannot span UDP datagrams.
	g.send(split[9:])
	g.send(b)
	if a, err := ParseAddress(g.receive().Data); err != nil || a.Address != 8 || a.Services != ServiceValid {
		t.Fatalf("confirmation %+v (%v)", a, err)
	}
	if m := <-received; m.From != 1 {
		t.Errorf("reported %+v", m)
	}

	if err := conn.Run(ctx, nil, node); err == nil || errors.Is(err, context.Canceled) {
		t.Errorf("second Run: %v", err)
	}

	press, err := node.SensorMessage(FirstObject, StateValue(1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Send(press); err != nil {
		t.Fatal(err)
	}
	if m := g.receive(); m.To != 2 || m.From != 8 || m.Type != TypeObject {
		t.Errorf("button press %+v", m)
	}

	var both []byte // a gateway may put more than one message in a datagram
	for _, on := range []uint32{1, 0} {
		data, err := ObjectMessage{FirstObject, SetActuator, StateValue(on, 1)}.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		b, err := Message{To: 8, From: 2, Type: TypeObject, Data: data}.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		both = append(both, b...)
	}
	g.send(both)
	for _, on := range []byte{1, 0} {
		select {
		case v := <-set:
			if v.Type != State || v.Data[0] != on {
				t.Errorf("lamp set to %+v, want %d", v, on)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("lamp not set")
		}
	}

	cancel()
	select {
	case err := <-ended:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not end")
	}
}

func TestRunSendsNothing(t *testing.T) {
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	good := &Node{Identity: Identity{1, 1, 1}}
	for name, run := range map[string]func(*Conn) error{
		"ended context": func(c *Conn) error { return c.Run(ended, nil, good) },
		"no identity":   func(c *Conn) error { return c.Run(t.Context(), nil, good, &Node{}) },
		"same twice":    func(c *Conn) error { return c.Run(t.Context(), nil, good, good) },
		"full router":   func(c *Conn) error { return (&Router{active: maxLinks}).Bridge(t.Context(), c) },
	} {
		conn, err := Dial(t.Context(), listener.LocalAddr().String(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := run(conn); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if _, err := conn.WaitNode(t.Context(), good.Identity); !errors.Is(err, net.ErrClosed) {
			t.Errorf("%s: connection left open: %v", name, err)
		}
	}
	if err := listener.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := listener.ReadFrom(make([]byte, 200)); err == nil {
		t.Errorf("received %d bytes", n)
	}
}

func TestDialAddsPort(t *testing.T) {
	for address, want := range map[string]string{
		"127.0.0.1":       "127.0.0.1:34848",
		"127.0.0.1:40000": "127.0.0.1:40000",
		"::1":             "[::1]:34848",
	} {
		conn, err := Dial(t.Context(), address, 0)
		if err != nil {
			t.Errorf("%s: %v", address, err)
			continue
		}
		if got := conn.conn.(net.Conn).RemoteAddr().String(); got != want {
			t.Errorf("%s became %s, want %s", address, got, want)
		}
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}
}
