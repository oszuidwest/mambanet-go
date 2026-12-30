// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func readMessage(t *testing.T, r io.Reader) Message {
	t.Helper()
	// One byte at a time, so that the rest stays for the next call.
	b, err := bufio.NewReader(iotest.OneByteReader(r)).ReadBytes(0xff)
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// wiredNode returns a node that has an address and a link, and the other end of it.
func wiredNode(t *testing.T) (*Node, net.Conn) {
	l, r := net.Pipe()
	n := testNode()
	n.conn = NewStream(l)
	t.Cleanup(func() { _ = n.conn.Close(); _ = r.Close() })
	return n, r
}

func TestRequestRetryAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := wiredNode(t)
		end := make(chan error, 1)
		began := time.Now()
		go func() { _, err := n.GetSensor(t.Context(), 2, 7); end <- err }()
		var first Message
		for i := range 15 {
			m := readMessage(t, r)
			if i == 0 {
				first = m
			}
			if m.ID == 0 || m.ID != first.ID || m.From != 4 || m.To != 2 || m.Ack || !bytes.Equal(m.Data, first.Data) {
				t.Fatalf("attempt %d: %+v", i, m)
			}
			if time.Since(began) != time.Duration(i)*time.Second {
				t.Fatalf("attempt %d at %v", i, time.Since(began))
			}
		}
		if err := <-end; !errors.Is(err, ErrNoReply) || time.Since(began) != 15*time.Second {
			t.Fatalf("ended at %v: %v", time.Since(began), err)
		}
		if len(n.pending) != 0 {
			t.Fatal("timed out request still pending")
		}
	})
}

func TestRequestMatchesPeerObjectActionAndID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := wiredNode(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		type result struct {
			v   Value
			err error
		}
		done := make(chan result, 2)
		for range 2 {
			go func() { v, err := n.GetSensor(ctx, 2, 7); done <- result{v, err} }()
		}
		a, b := readMessage(t, r), readMessage(t, r)
		if a.ID == b.ID {
			t.Fatal("concurrent requests shared one ID")
		}
		reply := func(m Message, num uint16, action ObjectAction) {
			m.Data, _ = ObjectMessage{num, action, UintValue(19, 1)}.MarshalBinary()
			if _, err := n.Handle(m, time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		m := Message{From: 2, To: 4, Type: TypeObject, Ack: true, ID: b.ID}
		reply(m, 8, SensorResponse)
		reply(m, 7, ActuatorResponse)
		for _, change := range []func(*Message){
			func(m *Message) { m.Ack = false }, func(m *Message) { m.ID = 0 },
			func(m *Message) { m.To = Broadcast }, func(m *Message) { m.From = 3 },
		} {
			bad := m
			change(&bad)
			reply(bad, 7, SensorResponse)
		}
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("unrelated response completed a request")
		}
		reply(m, 7, SensorResponse)
		if got := <-done; got.err != nil || got.v.bits() != 19 {
			t.Fatalf("matching reply: %+v", got)
		}
		cancel()
		if got := <-done; !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled request: %+v", got)
		}
		if len(n.pending) != 0 {
			t.Fatal("canceled request still pending")
		}
	})
}

// Two writes to one object: the first must not come back after the second.
func TestNewWriteReplacesOldOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := wiredNode(t)
		done := make(chan error, 2)
		var last Message
		for i := range uint32(2) {
			go func() { _, err := n.SetActuator(t.Context(), 2, 1024, StateValue(1-i, 1)); done <- err }()
			last = readMessage(t, r)
			// One that cannot go out at all must not stop the one before.
			ended, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := n.SetActuator(ended, 2, 1024, StateValue(1, 1)); !errors.Is(err, context.Canceled) {
				t.Fatalf("with a context that has ended: %v", err)
			}
		}
		if err := <-done; !errors.Is(err, ErrReplaced) {
			t.Fatalf("first write: %v", err)
		}
		if m := readMessage(t, r); m.ID != last.ID || !bytes.Equal(m.Data, last.Data) {
			t.Fatalf("repeated %+v, want %+v", m, last)
		}
		n.Reset()
		if err := <-done; !errors.Is(err, ErrNoAddress) {
			t.Fatalf("after reset: %v", err)
		}
		if _, err := n.SetActuator(t.Context(), 2, 17, UintValue(1, 4)); err == nil {
			t.Fatal("clock set with repeats")
		}
	})
}

// A request that ends while another write has the link must not be sent any more,
// and must leave the link alone.
func TestEndedRequestStaysOffTheLink(t *testing.T) {
	for name, stop := range map[string]func(*Node, Message, context.CancelFunc){
		"cancel": func(_ *Node, _ Message, cancel context.CancelFunc) { cancel() },
		"reset":  func(n *Node, _ Message, _ context.CancelFunc) { n.Reset() },
		"reply": func(n *Node, m Message, _ context.CancelFunc) {
			data, _ := ObjectMessage{1024, ActuatorResponse, StateValue(1, 1)}.MarshalBinary()
			_, _ = n.Handle(Message{To: 4, From: 2, ID: m.ID, Type: TypeObject, Ack: true, Data: data}, time.Now())
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n, r := wiredNode(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { _, err := n.SetActuator(ctx, 2, 1024, StateValue(1, 1)); done <- err }()
				first := readMessage(t, r)
				go n.conn.Ping(Broadcast)
				time.Sleep(1100 * time.Millisecond) // the repeat now waits behind the ping
				stop(n, first, cancel)
				if err := <-done; (err == nil) != (name == "reply") {
					t.Fatalf("request ended with %v", err)
				}
				if m := readMessage(t, r); m.Type != TypeAddress {
					t.Fatalf("got %+v instead of the ping", m)
				}
				go n.conn.Ping(Broadcast)
				if m := readMessage(t, r); m.Type != TypeAddress {
					t.Fatalf("sent an ended request %+v", m)
				}
			})
		})
	}
}

// Both sides start by sending. Neither may wait for the other to stop.
func TestTwoRunsOnOnePipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		l, r := net.Pipe()
		done := make(chan error, 2)
		for i, side := range []net.Conn{l, r} {
			nodes := make([]*Node, 50)
			for j := range nodes {
				nodes[j] = &Node{Identity: Identity{1, uint16(i + 1), uint16(j + 1)}}
			}
			go func() { done <- NewStream(side).Run(ctx, nil, nodes...) }()
		}
		for range 2 {
			if err := <-done; !errors.Is(err, context.DeadlineExceeded) || ctx.Err() == nil {
				t.Errorf("stopped early: %v", err)
			}
		}
	})
}

// More changes at once than any queue holds.
func TestManyReadingsForLocalNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, r := net.Pipe()
		defer r.Close()
		go func() { _, _ = io.Copy(io.Discard, r) }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		n := &Node{Identity: Identity{1, 1, 1}, Server: &AddressServer{Store: &testStore{}}, Objects: make([]Object, queueSize+1)}
		for i := range n.Objects {
			n.Objects[i] = Object{Frequency: 2, Sensor: Range{Type: State, Size: 1, Max: 1}}
		}
		done := make(chan error, 1)
		go func() { done <- NewStream(l).Run(ctx, nil, n, &Node{Identity: Identity{1, 1, 2}}) }()
		synctest.Wait()
		for i := range n.Objects {
			if err := n.UpdateSensor(uint16(FirstObject+i), StateValue(1, 1)); err != nil {
				t.Fatal(err)
			}
		}
		if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

// The loop of Run is held up by a slow link while a request for a local node waits.
func TestEndedLocalRequestDoesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, r := net.Pipe()
		defer r.Close()
		c := NewStream(l)
		set := 0
		a := &Node{Identity: Identity{1, 1, 1}, Server: &AddressServer{Store: &testStore{}}}
		b := &Node{Identity: Identity{1, 1, 2}, Objects: []Object{{Actuator: Range{Type: State, Size: 1, Max: 1}}}, OnActuator: func(uint16, Value) { set++ }}
		done := make(chan error, 1)
		go func() { done <- c.Run(t.Context(), nil, a, b) }()
		for range 6 {
			readMessage(t, r)
		}
		synctest.Wait()
		address, _, _ := b.Address()
		if err := NewStream(r).Ping(ServerAddress); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
		defer cancel()
		if _, err := a.SetActuator(ctx, address, FirstObject, StateValue(1, 1)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		readMessage(t, r) // the answer to the ping
		synctest.Wait()
		if set != 0 {
			t.Errorf("set %d times after the request had failed", set)
		}
		// This time the request survives the wait. Its first reply must
		// stop the retry that queued up behind it.
		if err := NewStream(r).Ping(ServerAddress); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		result := make(chan error, 1)
		go func() {
			_, err := a.SetActuator(t.Context(), address, FirstObject, StateValue(1, 1))
			result <- err
		}()
		time.Sleep(1200 * time.Millisecond)
		readMessage(t, r)
		err := <-result
		synctest.Wait()
		if err != nil || set != 1 {
			t.Errorf("next request set it %d times: %v", set, err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		for range 50 {
			if err := c.Ping(address); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("sent after Close: %v", err)
			}
		}
		if err := <-done; err == nil {
			t.Error("Run ended without a reason")
		}
	})
}

type slowWriter struct {
	net.Conn
	replied chan struct{}
}

func (w slowWriter) Write(b []byte) (int, error) {
	n, err := w.Conn.Write(b)
	if m, _ := ParseMessage(b); m.Type == TypeObject {
		<-w.replied
	}
	return n, err
}

// The reply counts, even if the link is gone when the request looks for it.
func TestReplyBeforeEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for range 30 {
			l, r := net.Pipe()
			w := slowWriter{l, make(chan struct{})}
			c := NewStream(w)
			a := &Node{Identity: Identity{1, 1, 1}, Server: &AddressServer{}}
			ran, done := make(chan error, 1), make(chan error, 1)
			go func() { ran <- c.Run(t.Context(), nil, a) }()
			for range 3 {
				readMessage(t, r)
			}
			go func() { _, err := a.GetSensor(t.Context(), 2, 7); done <- err }()
			m := readMessage(t, r)
			data, _ := ObjectMessage{7, SensorResponse, UintValue(99, 1)}.MarshalBinary()
			if err := NewStream(r).Send(Message{To: m.From, From: 2, Type: TypeObject, ID: m.ID, Ack: true, Data: data}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			r.Close()
			synctest.Wait()
			close(w.replied)
			if err := <-done; err != nil {
				t.Fatalf("lost a reply: %v", err)
			}
			if err := <-ran; !errors.Is(err, io.EOF) {
				t.Fatalf("Run ended with %v", err)
			}
		}
	})
}

type halfWriter struct {
	io.ReadWriteCloser
	written int
}

func (w *halfWriter) Write(b []byte) (int, error) {
	w.written += len(b) / 2
	return len(b) / 2, io.ErrUnexpectedEOF
}

func TestHalfFrameEndsStream(t *testing.T) {
	l, r := net.Pipe()
	defer r.Close()
	w := &halfWriter{ReadWriteCloser: l}
	c := NewStream(w)
	if err := c.Ping(Broadcast); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	before := w.written
	if err := c.Ping(Broadcast); !errors.Is(err, net.ErrClosed) || w.written != before {
		t.Fatalf("wrote on after half a frame: %v", err)
	}
}

func TestDiscoveryChangesAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, r := net.Pipe()
		c := NewStream(l)
		defer r.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var changes [][2]uint32
		c.OnNodeChange = func(old, next AddressMessage) {
			_ = c.Nodes()
			changes = append(changes, [2]uint32{old.Address, next.Address})
		}
		ended := make(chan error, 1)
		go func() { ended <- c.Run(ctx, nil) }()
		tell := func(a AddressMessage) {
			b, _ := Message{From: a.Address, To: Broadcast, Data: a.bytes()}.MarshalBinary()
			if _, err := r.Write(b[:7]); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Write(b[7:]); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		a := AddressMessage{Identity: Identity{1, 2, 3}, Address: 5, Services: ServiceValid}
		tell(a)
		tell(a)
		a.Address = 9
		tell(a)
		a.Engine = 42
		tell(a)
		if n, err := c.WaitNode(ctx, a.Identity); n != a || err != nil {
			t.Fatalf("moved node: %+v, %v", n, err)
		}
		snapshot := c.Nodes()
		delete(snapshot, 9)
		// Another node takes its address: first one leaves, then the other arrives.
		b := AddressMessage{Identity: Identity{1, 2, 4}, Address: 9, Services: ServiceValid}
		tell(b)
		tell(a)
		e := AddressMessage{Identity: Identity{1, 4, 5}, Address: 42, Services: ServiceValid | ServiceEngine}
		tell(e)
		time.Sleep(3 * time.Second)
		tell(e)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if len(c.Nodes()) != 2 {
			t.Fatal("refreshed engine disappeared early")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if nodes := c.Nodes(); len(nodes) != 1 || nodes[9] != a {
			t.Fatalf("after engine timeout: %+v", nodes)
		}
		time.Sleep(103 * time.Second)
		synctest.Wait()
		if len(c.Nodes()) != 0 {
			t.Fatal("ordinary node still present at 110 seconds")
		}
		if got := fmt.Sprint(changes); got != "[[0 5] [5 9] [9 9] [9 0] [0 9] [9 0] [0 9] [0 42] [42 0] [9 0]]" {
			t.Fatalf("change events %s", got)
		}
		cancel()
		if _, err := c.WaitNode(ctx, a.Identity); err == nil {
			t.Fatal("waiting for absent node survived cancellation")
		}
		if err := <-ended; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

type testStore struct {
	saved []AddressMessage
	err   error
}

func (s *testStore) Load() ([]AddressMessage, error) { return s.saved, nil }
func (s *testStore) Save(a AddressMessage) error     { s.saved = append(s.saved, a); return s.err }

func TestStoreErrorEndsRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, r := net.Pipe()
		go func() { _, _ = io.Copy(io.Discard, r) }()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		full := errors.New("disk full")
		server := &Node{Identity: Identity{1, 15, 1}, Server: &AddressServer{Store: &testStore{err: full}}}
		if err := NewStream(l).Run(ctx, nil, server, &Node{Identity: Identity{1, 1, 1}}); !errors.Is(err, full) {
			t.Fatalf("Run ended with %v", err)
		}
	})
}

func TestServerWaitsForClaims(t *testing.T) {
	s := &Node{Identity: Identity{1, 15, 1}, Server: &AddressServer{}}
	a := &Node{Identity: Identity{1, 1, 1}, address: 1, valid: true}
	b := &Node{Identity: Identity{1, 1, 2}}
	ping := s.Tick(start)[1]
	if out, err := s.Handle(b.Tick(start)[0], start); err != nil || len(out) != 0 {
		t.Fatalf("assigned before ping replies: %+v, %v", out, err)
	}
	answer, err := a.Handle(ping, start)
	if err != nil || len(answer) != 1 {
		t.Fatalf("ping reply: %+v, %v", answer, err)
	}
	if out, err := s.Handle(answer[0], start.Add(time.Second)); err != nil || len(out) != 0 {
		t.Fatalf("rejected existing claim: %+v, %v", out, err)
	}
	retry := start.Add(askEvery)
	out, err := s.Handle(b.Tick(retry)[0], retry)
	if err != nil || len(out) != 1 {
		t.Fatalf("retry: %+v, %v", out, err)
	}
	if got, err := ParseAddress(out[0].Data); err != nil || got.Identity != b.Identity || got.Address != 2 || got.Services&ServiceValid == 0 {
		t.Fatalf("assignment: %+v, %v", got, err)
	}
}

func TestAddressServer(t *testing.T) {
	store := &testStore{}
	server := &Node{Identity: Identity{1, 15, 1}, Server: &AddressServer{Store: store}}
	hello := server.Tick(start)
	if ping, err := ParseAddress(hello[1].Data); err != nil || ping != (AddressMessage{Action: AddressPing}) {
		t.Fatalf("server does not ask who is there: %+v (%v)", ping, err)
	}
	if a, err := ParseAddress(hello[0].Data); err != nil || a.Services != ServiceValid|ServiceServer || a.Address != ServerAddress {
		t.Fatalf("server announcement %+v: %v", a, err)
	}
	ask := func(a AddressMessage, seconds int, want int) AddressMessage {
		t.Helper()
		out, err := server.Handle(Message{To: Broadcast, From: a.Address, Data: a.bytes()}, start.Add(time.Duration(seconds)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if want < 0 {
			if len(out) != 0 {
				t.Fatalf("unexpected answer to %+v: %+v", a, out)
			}
			return AddressMessage{}
		}
		if len(out) != 1 || out[0].From != ServerAddress || out[0].To != Broadcast {
			t.Fatalf("assignment for %+v: %+v", a, out)
		}
		got, err := ParseAddress(out[0].Data)
		if err != nil || got.Action != AddressAssign || got.Identity != a.Identity || got.Address != uint32(want) || (got.Services&ServiceValid != 0) != (want > 0) {
			t.Fatalf("assignment %+v: %v, want address %d", got, err, want)
		}
		return got
	}
	existing := AddressMessage{Identity: Identity{2, 1, 1}, Address: 2, Services: ServiceValid, Engine: 7}
	ask(existing, 0, -1)
	a := AddressMessage{Identity: Identity{2, 1, 2}, Services: ServiceEngine}
	if v := ask(a, 0, 1); v.Services != ServiceEngine|ServiceValid {
		t.Fatalf("lost service flags: %+v", v)
	}
	ask(a, 5, -1)
	ask(a, 6, 1)
	b := AddressMessage{Identity: Identity{2, 1, 3}}
	ask(b, 6, 3)
	b.Services, b.Address = ServiceValid, 2
	ask(b, 7, 0)
	b.Unique = 4
	ask(b, 7, 0)
	server.Server = &AddressServer{Store: store}
	existing.Services, existing.Address, existing.Engine = 0, 0, 0
	if got := ask(existing, 8, 2); got.Engine != 7 {
		t.Fatalf("forgot engine: %+v", got)
	}
	if _, err := server.Handle(Message{Data: AddressMessage{Identity: Identity{2, 0, 1}}.bytes()}, start); err == nil {
		t.Fatal("accepted zero in identity")
	}
}

func TestBadStoredAssignments(t *testing.T) {
	good := AddressMessage{Identity: Identity{2, 1, 1}, Address: 1}
	for name, bad := range map[string]AddressMessage{
		"no address":       {Identity: Identity{2, 1, 2}},
		"zero in identity": {Identity: Identity{2, 0, 2}, Address: 2},
		"same address":     {Identity: Identity{2, 1, 2}, Address: 1},
		"same device":      {Identity: good.Identity, Address: 2},
	} {
		s := &AddressServer{Store: &testStore{saved: []AddressMessage{good, bad}}}
		if _, err := s.handle(AddressMessage{Identity: Identity{2, 1, 3}}, start); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSensorReportingIntervals(t *testing.T) {
	for f, skip := range map[byte]int{2: 1, 3: 2, 4: 4, 5: 20, 6: 100, 7: 200} {
		t.Run(fmt.Sprint(f), func(t *testing.T) {
			n, _ := wiredNode(t)
			n.Objects[80].Frequency = f
			n.next = start.Add(time.Minute)
			update := func(v uint32) {
				b := UintValue(v, 2)
				if err := n.UpdateSensor(1104, b); err != nil {
					t.Fatal(err)
				}
				b.Data[1] = 0
			}
			update(1)
			if got := n.Tick(start.Add(time.Millisecond)); len(got) != 1 { // a late tick must not delay the next one
				t.Fatalf("first tick: %d messages", len(got))
			}
			update(2)
			update(3)
			tick := 50 * time.Millisecond
			if out := n.Tick(start.Add(time.Duration(skip) * tick)); len(out) != 0 {
				t.Fatal("sent within hold period")
			}
			out := n.Tick(start.Add(time.Duration(skip+1) * tick))
			if len(out) != 1 {
				t.Fatalf("got %d reports, want one", len(out))
			}
			o, err := ParseObject(out[0].Data)
			if err != nil || o.bits() != 3 || o.Action != SensorChanged {
				t.Fatalf("latest reading %+v: %v", o, err)
			}
			update(4)
			ask(t, n, 1, ObjectMessage{1104, SetFrequency, StateValue(0, 1)})
			if got := n.Tick(start.Add(24 * time.Second)); len(got) != 0 {
				t.Fatal("sent a pending reading after disabling reports")
			}
			update(5)
			if got := n.Tick(start.Add(25 * time.Second)); len(got) != 0 {
				t.Fatal("sent a disabled reading")
			}
			if v := value(t, n, 1104, GetSensor); v.bits() != 5 {
				t.Fatalf("forgot last reading %+v", v)
			}
		})
	}
}

func TestEngineAndStandardObjects(t *testing.T) {
	n := testNode()
	n.Engine = true
	n.Hardware, n.HardwareMinor, n.FirmwareMinor, n.FPGA, n.FPGAMinor = 5, 6, 8, 9, 10
	n.SetServiceRequest(true)
	for number, want := range map[uint16]uint32{5: 5, 6: 6, 7: 2, 8: 8, 9: 9, 10: 10, 11: 1, 12: 0, 16: 1} {
		if v := value(t, n, number, GetSensor); v.bits() != want || len(v.Data) != 1 {
			t.Errorf("object %d returned %+v", number, v)
		}
	}
	var clock time.Time
	n.OnTime = func(v time.Time) { clock = v }
	ask(t, n, 1, ObjectMessage{17, SetActuator, UintValue(123, 4)})
	if clock.Unix() != 123 || value(t, n, 17, GetActuator).bits() != 123 {
		t.Fatal("timestamp not set on node")
	}
	for i := range 3 {
		out := n.Tick(start.Add(time.Duration(i) * time.Second))
		if len(out) != 1 {
			t.Fatalf("second %d: %d engine announcements", i, len(out))
		}
		if a, err := ParseAddress(out[0].Data); err != nil || a.Services != ServiceEngine|ServiceValid {
			t.Fatalf("engine announcement %+v: %v", a, err)
		}
	}
}

func TestEncoderSendsRepeatedStepsAndNeverReplays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := wiredNode(t)
		n.Objects[8].Event = true
		n.Objects[8].Frequency = 7
		steps := []int32{1, 1, -1, -1, 1}
		done := make(chan error, 1)
		go func() {
			for _, step := range steps {
				if err := n.UpdateSensor(1032, SintValue(step, 1)); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		for i, want := range steps {
			m := readMessage(t, r)
			o, err := ParseObject(m.Data)
			if err != nil || o.Action != SensorChanged || o.Number != 1032 || !bytes.Equal(o.Data, SintValue(want, 1).Data) {
				t.Fatalf("step %d: %+v, want %d (%v)", i, o, want, err)
			}
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if v := value(t, n, 1032, GetSensor); v.Type != Error {
			t.Fatalf("replayed encoder step %+v", v)
		}
		ask(t, n, 1, ObjectMessage{1032, SetFrequency, StateValue(0, 1)})
		if err := n.UpdateSensor(1032, SintValue(1, 1)); err != nil {
			t.Fatalf("sent a step after disabling reports: %v", err)
		}
	})
}

func TestStreamInterruptsBlockedWrite(t *testing.T) {
	for name, secure := range map[string]bool{"write": false, "TLS handshake": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l, r := net.Pipe()
				defer r.Close()
				if secure {
					// The peer reads but never answers, so a write waits for a read.
					go func() { _, _ = io.Copy(io.Discard, r) }()
					l = tls.Client(l, &tls.Config{ServerName: "localhost"})
				}
				c := NewStream(l)
				began := time.Now()
				if err := c.Ping(Broadcast); !errors.Is(err, context.DeadlineExceeded) || time.Since(began) != writeTimeout {
					t.Fatalf("blocked write ended after %s: %v", time.Since(began), err)
				}
				_ = c.Close()
			})
		})
	}
}

func TestLocalNodesAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, r := net.Pipe()
		defer r.Close()
		wire := make(chan uint32, 100)
		go func() {
			_ = NewStream(r).read(func(m Message) error {
				if m.To != Broadcast {
					wire <- m.To
				}
				return nil
			})
		}()
		c := NewStream(l)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := &Node{Identity: Identity{1, 15, 2}, Server: &AddressServer{}}
		a := &Node{Identity: Identity{1, 1, 1}}
		b := &Node{Identity: Identity{1, 2, 1}, Name: "Desk"}
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx, nil, server, a, b) }()
		synctest.Wait()
		addr, err := c.WaitNode(ctx, b.Identity)
		if err != nil {
			t.Fatal(err)
		}
		if v, err := a.GetActuator(ctx, addr.Address, 1); err != nil || v.Text() != "Desk" {
			t.Fatalf("local name %+v: %v", v, err)
		}
		if len(wire) != 0 {
			t.Fatal("sent a message for a node on this connection, which a gateway returns")
		}
		pending := make(chan error, 1)
		go func() { _, err := a.GetActuator(t.Context(), 55, 1); pending <- err }()
		synctest.Wait()
		if len(wire) != 1 || <-wire != 55 {
			t.Fatal("request for another node not sent")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run stopped with %v", err)
		}
		if err := <-pending; !errors.Is(err, net.ErrClosed) && !errors.Is(err, ErrNoAddress) {
			t.Fatalf("pending request stopped with %v", err)
		}
	})
}
