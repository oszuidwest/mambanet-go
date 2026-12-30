// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// All participants use real sockets except the address server, which is
// attached to the router by a full duplex pipe.
func TestRoutedNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	run := func(name string, f func() error) {
		wg.Go(func() {
			if err := f(); ctx.Err() == nil {
				t.Errorf("%s stopped early: %v", name, err)
			}
		})
	}
	var router Router
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	run("UDP", func() error { return router.ServeUDP(ctx, udp) })
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	run("TCP", func() error { return router.Serve(ctx, tcp) })
	dial := func(transport string) *Conn {
		t.Helper()
		var c *Conn
		var err error
		switch transport {
		case "udp":
			c, err = Dial(ctx, udp.LocalAddr().String(), 0)
		case "tcp":
			c, err = DialTCP(ctx, tcp.Addr().String())
		default:
			c, err = DialUnix(ctx, transport)
		}
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	startNode := func(c *Conn, n *Node) uint32 {
		t.Helper()
		run(n.Name, func() error { return c.Run(ctx, nil, n) })
		a, err := c.WaitNode(ctx, n.Identity)
		if err != nil {
			t.Fatalf("waiting for %s: %v", n.Name, err)
		}
		return a.Address
	}
	left, right := net.Pipe()
	run("bridge", func() error { return router.Bridge(ctx, NewStream(left)) })
	server := NewStream(right)
	if got := startNode(server, &Node{Identity: Identity{1, 1, 1}, Name: "Server", Server: &AddressServer{}}); got != ServerAddress {
		t.Fatalf("server at %d", got)
	}

	state := Range{Type: State, Size: 1, Max: 1}
	input := &Node{Identity: Identity{1, 2, 1}, Name: "Button", Objects: []Object{{Sensor: state, Event: true, Frequency: 1}}}
	button := startNode(dial("udp"), input)
	lamp := &Node{Identity: Identity{1, 3, 1}, Name: "Lamp", Objects: []Object{{Actuator: state}}}
	output := startNode(dial("tcp"), lamp)
	engine := &Node{Identity: Identity{1, 4, 1}, Name: "Engine", Engine: true}
	linked := make(chan error, 4)
	engine.OnSensor = func(from uint32, number uint16, v Value) {
		if from == button && number == FirstObject {
			_, err := engine.SetActuator(ctx, output, number, v)
			linked <- err
		}
	}
	ec := dial("tcp")
	addr := startNode(ec, engine)
	if err := ec.Ping(Broadcast); err != nil {
		t.Fatal(err)
	}
	for _, id := range []Identity{lamp.Identity, input.Identity} {
		if _, err := ec.WaitNode(ctx, id); err != nil {
			t.Fatalf("ping did not find %v: %v", id, err)
		}
	}
	if got, err := engine.GetInfo(ctx, button, FirstObject); err != nil || got.Sensor != state {
		t.Fatalf("button info %+v: %v", got, err)
	}
	if got, err := engine.SetEngine(ctx, button, addr); err != nil || got != addr {
		t.Fatalf("set engine returned %d: %v", got, err)
	}
	if got, err := engine.GetEngine(ctx, button); err != nil || got != addr {
		t.Fatalf("default engine %d: %v", got, err)
	}
	if got, err := engine.request(ctx, button, ObjectMessage{Number: FirstObject, Action: GetEngine}, EngineResponse); err != nil || got.bits() != 0 {
		t.Fatalf("reserved engine %+v: %v", got, err)
	}
	if _, err := engine.request(ctx, button, ObjectMessage{FirstObject, SetEngine, UintValue(addr, 4)}, EngineResponse); err == nil || !strings.Contains(err.Error(), "Not implemented") {
		t.Fatalf("reserved set returned %v", err)
	}
	if err := engine.SetFrequency(ctx, button, FirstObject, 7); err != nil {
		t.Fatal(err)
	}
	if got, err := engine.GetFrequency(ctx, button, FirstObject); err != nil || got != 7 {
		t.Fatalf("frequency %d: %v", got, err)
	}
	for _, v := range []uint32{1, 0} {
		if err := input.UpdateSensor(FirstObject, StateValue(v, 1)); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-linked:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatalf("lost button state %d", v)
		}
		if got, err := engine.GetActuator(ctx, output, FirstObject); err != nil || got.bits() != v {
			t.Fatalf("lamp %+v after %d: %v", got, v, err)
		}
	}
	if _, err := engine.GetSensor(ctx, button, FirstObject); err == nil || !strings.Contains(err.Error(), "Value not known") {
		t.Fatalf("replayed a button: %v", err)
	}

	transports := []string{"udp", "tcp"}
	if runtime.GOOS != "windows" {
		path := filepath.Join(t.TempDir(), "m")
		unix, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		run("Unix", func() error { return router.Serve(ctx, unix) })
		transports = append(transports, path)
	}
	for i, transport := range transports {
		a := &Node{Identity: Identity{2, 1, uint16(i + 1)}, Name: "A"}
		b := &Node{Identity: Identity{2, 2, uint16(i + 1)}, Name: "B", Firmware: 17}
		startNode(dial(transport), a)
		dest := startNode(dial(transport), b)
		for _, sender := range []*Node{a, engine} {
			if got, err := sender.GetSensor(ctx, dest, 7); err != nil || got.bits() != 17 {
				t.Fatalf("%s via %s: firmware %+v: %v", sender.Name, transport, got, err)
			}
		}
	}
}

func TestHalfCloseAndDrain(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			address := "127.0.0.1:0"
			dial := DialTCP
			if network == "unix" {
				if runtime.GOOS == "windows" {
					t.Skip("Unix sockets are only tested on other systems")
				}
				address, dial = filepath.Join(t.TempDir(), "m"), DialUnix
			}
			l, err := net.Listen(network, address)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			c, err := dial(t.Context(), l.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			s, err := l.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			s.SetDeadline(time.Now().Add(3 * time.Second))
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			if _, err := s.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
				t.Fatalf("expected the end of the stream, got %v", err)
			}
			if _, err := s.Write([]byte("final bytes")); err != nil {
				t.Fatal(err)
			}
			select {
			case <-closed:
				t.Fatal("closed before peer finished")
			case <-time.After(20 * time.Millisecond):
			}
			s.Close()
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if err := c.Ping(Broadcast); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("write after close: %v", err)
			}
		})
	}
}

func TestRouterLearnsForgetsAndIsolatesSlowPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r Router
		src, slow, fast, link := r.join(false), r.join(false), r.join(false), r.join(true)
		joined := func(p *peer) bool {
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.peers[p]
		}
		announce := func(id uint16, valid byte) {
			a := AddressMessage{Identity: Identity{1, 1, id}, Address: uint32(id), Services: valid}
			r.forward(fast, Message{From: a.Address, To: Broadcast, Data: a.bytes()})
		}
		announce(3, ServiceValid)
		announce(4, ServiceValid)
		if len(link.out) != 2 || len(src.out) != 2 || len(fast.out) != 0 {
			t.Fatal("wrong announcement forwarding")
		}
		for range 2 {
			<-src.out
			<-link.out
		}
		r.forward(src, Message{To: 3, Type: 42})
		if len(fast.out) != 1 || len(slow.out) != 2 || len(link.out) != 0 {
			t.Fatal("known address flooded")
		}
		<-fast.out
		for i := range queueSize + 1 {
			r.forward(src, Message{To: Broadcast, Type: 42, ID: uint32(i)})
			if len(fast.out) != 1 || len(link.out) != 1 {
				t.Fatalf("broadcast %d did not reach healthy peers", i)
			}
			<-fast.out
			<-link.out
		}
		if joined(slow) || !joined(fast) {
			t.Fatal("slow client not isolated")
		}
		announce(3, 0)
		announce(4, 0)
		if !joined(fast) {
			t.Fatal("dropped a client whose nodes ask for a new address")
		}
		time.Sleep(nodeTimeout - time.Second)
		announce(3, ServiceValid)
		r.forward(link, Message{From: 3, To: Broadcast, Data: AddressMessage{Identity: Identity{1, 1, 3}, Address: 3, Services: ServiceValid}.bytes()})
		time.Sleep(time.Second)
		synctest.Wait()
		if joined(src) || !joined(fast) {
			t.Fatal("a client goes when it is silent, not when its node appears on another link")
		}
		time.Sleep(nodeTimeout)
		synctest.Wait()
		if joined(fast) || !joined(link) {
			t.Fatal("silent client retained, or a permanent link dropped")
		}
		if r.routes.route(3, time.Now()) != nil {
			t.Fatal("route to a silent node retained")
		}
	})
}

// A burst must not cut off a link that keeps reading.
func TestRouterPassesBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var router Router
		var ends [2]net.Conn
		done := make(chan error, 2)
		for i := range ends {
			var side net.Conn
			side, ends[i] = net.Pipe()
			t.Cleanup(func() { ends[i].Close() })
			go func() { done <- router.Bridge(ctx, NewStream(side)) }()
		}
		synctest.Wait()
		b, err := Message{From: 1, To: Broadcast, Type: 42}.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		const burst = 2000
		go func() { _, _ = ends[0].Write(bytes.Repeat(b, burst)) }()
		for i := range burst {
			if m := readMessage(t, ends[1]); m.Type != 42 {
				t.Fatalf("message %d: %+v", i, m)
			}
		}
		cancel()
		for range ends {
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("bridge ended with %v", err)
			}
		}
	})
}

func TestRouterKeepsStreamDecodersSeparate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var router Router
	done := make(chan error, 1)
	go func() { done <- router.Serve(ctx, l) }()
	defer func() { cancel(); <-done }()
	dial := func() net.Conn {
		t.Helper()
		c, err := new(net.Dialer).DialContext(ctx, "tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		deadline, _ := ctx.Deadline()
		c.SetDeadline(deadline)
		return c
	}
	observer := dial()
	defer observer.Close()
	a := dial()
	defer a.Close()
	b := dial()
	defer b.Close()
	// A completed first message ensures each stream has been accepted.
	send := func(c net.Conn, b []byte) {
		t.Helper()
		if _, err := c.Write(b); err != nil {
			t.Fatal(err)
		}
	}
	msg := func(id uint32) []byte {
		b, err := Message{From: id, To: Broadcast, Type: 42, ID: id}.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	send(a, append(msg(1), msg(3)[:8]...))
	if got := readMessage(t, observer); got.ID != 1 {
		t.Fatalf("first frame: %+v", got)
	}
	send(b, msg(2))
	if got := readMessage(t, observer); got.ID != 2 {
		t.Fatalf("second client: %+v", got)
	}
	send(a, msg(3)[8:])
	if got := readMessage(t, observer); got.ID != 3 {
		t.Fatalf("lost first client's partial frame: %+v", got)
	}
}
