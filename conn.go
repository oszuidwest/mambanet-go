// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// Port is the default TCP and UDP port.
	Port = 34848
	// LocalPort is a fixed UDP source port. Give each program its own.
	LocalPort    = 34849
	writeTimeout = 2 * time.Second
	// queueSize is well above the hundreds of values an engine sends when it finds a node.
	queueSize = 4096
)

// Conn carries complete messages on one link. Its methods are safe for
// concurrent use. Set callbacks before Run and return promptly from them.
type Conn struct {
	// OnNodeChange receives snapshots. A zero old or new address means
	// arrival or departure respectively. Repeated announcements are silent.
	OnNodeChange func(old, next AddressMessage)

	conn      io.ReadWriteCloser
	packet    bool
	used      atomic.Bool
	writing   chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error

	mu      sync.Mutex
	nodes   table[struct{}]
	changed chan struct{}
	served  []*Node       // the nodes of Run
	local   []delivery    // for the served nodes
	wake    chan struct{} // tells the loop of Run to look at local
}

// A delivery waits for the loop of Run. It lapses when the context of its sender ends.
type delivery struct {
	Message
	sender context.Context
}

// NewStream takes ownership of a full duplex byte stream such as a [net.Pipe].
// Close must interrupt concurrent reads and writes and return promptly.
func NewStream(stream io.ReadWriteCloser) *Conn {
	return &Conn{
		conn: stream, writing: make(chan struct{}, 1), done: make(chan struct{}),
		changed: make(chan struct{}), wake: make(chan struct{}, 1),
	}
}

// Dial opens UDP to a host with an optional port. Always reuse a fixed
// localPort with an Axum. Its gateway can crash when it runs out of slots
// for new clients. Use 0 only for tests.
func Dial(ctx context.Context, address string, localPort int) (*Conn, error) {
	d := net.Dialer{LocalAddr: &net.UDPAddr{Port: localPort}}
	return dial(ctx, &d, "udp", address)
}

// DialTCP opens TCP to a host with an optional port. Use UDP with an
// Axum. Losing a TCP connection can kill its gateway with SIGPIPE.
func DialTCP(ctx context.Context, address string) (*Conn, error) {
	return dial(ctx, &net.Dialer{}, "tcp", address)
}

// DialUnix connects to a Unix stream socket.
func DialUnix(ctx context.Context, path string) (*Conn, error) {
	return dial(ctx, &net.Dialer{}, "unix", path)
}

func dial(ctx context.Context, d *net.Dialer, network, address string) (*Conn, error) {
	if _, _, err := net.SplitHostPort(address); network != "unix" && err != nil {
		address = net.JoinHostPort(address, strconv.Itoa(Port))
	}
	rw, err := d.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	c := NewStream(rw)
	c.packet = network == "udp"
	return c, nil
}

// Close stops writes. On TCP and Unix sockets it then says so to the peer and
// drains the remaining data for at most a second before closing the socket.
// The Axum's gateway dies when it writes to a client that is gone.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		close(c.done)
		switch c.conn.(type) {
		case *net.TCPConn, *net.UnixConn:
			s := c.conn.(interface {
				net.Conn
				CloseWrite() error
			})
			_ = s.SetWriteDeadline(time.Now())
			c.writing <- struct{}{}
			_ = s.CloseWrite()
			<-c.writing
			if s.SetReadDeadline(time.Now().Add(time.Second)) == nil {
				_, _ = io.Copy(io.Discard, s)
			}
		}
		c.closeErr = c.conn.Close()
	})
	return c.closeErr
}

// Send serializes writes and puts each message in its own datagram on UDP.
func (c *Conn) Send(messages ...Message) error {
	for _, m := range messages {
		if err := c.send(context.Background(), m); err != nil {
			return err
		}
	}
	return nil
}

// send writes m to the link and queues it for the served nodes that must see it too.
// It never waits for the loop of Run, which also sends. A message for a served node
// stays here. The Axum's gateway would return it, and one press of a button would
// then count twice.
func (c *Conn) send(ctx context.Context, m Message) error {
	if err := c.ended(ctx); err != nil {
		return err
	}
	if err := m.validate(); err != nil {
		return err
	}
	b, err := m.MarshalBinary()
	if err != nil {
		return err
	}
	c.mu.Lock()
	served := c.served
	c.mu.Unlock()
	local := slices.ContainsFunc(served, func(n *Node) bool {
		addr, _, ok := n.Address()
		return ok && addr == m.To
	})
	if !local {
		if err := c.write(ctx, b); err != nil {
			return err
		}
	}
	if local || m.To == Broadcast && len(served) > 0 {
		m.Data = bytes.Clone(m.Data)
		c.mu.Lock()
		c.local = append(c.local, delivery{m, ctx})
		c.mu.Unlock()
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// ended tells why nothing may be sent any more. Look before each step: a select
// picks at random when it can also go on.
func (c *Conn) ended(ctx context.Context) error {
	select {
	case <-c.done:
		return net.ErrClosed
	default:
		return ctx.Err()
	}
}

// write waits for its turn as long as ctx allows. After that only writeTimeout counts:
// giving up one request must not cut off a frame and with it the link of all nodes.
func (c *Conn) write(ctx context.Context, b []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return net.ErrClosed
	case c.writing <- struct{}{}:
	}
	if err := c.ended(ctx); err != nil {
		<-c.writing
		return err
	}
	late := time.AfterFunc(writeTimeout, func() { _ = c.Close() })
	_, err := c.conn.Write(b)
	inTime := late.Stop()
	<-c.writing
	if !inTime {
		return context.DeadlineExceeded
	}
	if err != nil && !c.packet {
		_ = c.Close() // the other side may have half a frame
	}
	return err
}

// read keeps partial messages only on byte streams.
func (c *Conn) read(visit func(Message) error) error {
	var d Decoder
	size := 2048
	if c.packet {
		size = 65536
	}
	buf := make([]byte, size)
	for {
		if err := c.ended(context.Background()); err != nil {
			return err
		}
		n, err := c.conn.Read(buf)
		if c.packet {
			d.buf = d.buf[:0]
		}
		for _, m := range d.Feed(buf[:n]) {
			if e := visit(m); e != nil {
				return e
			}
		}
		if err != nil {
			return err
		}
	}
}

// Run validates and resets the nodes, then serves them until cancellation
// or failure. It closes the connection on exit. Callbacks run in order on
// a separate goroutine so they can make requests. A full callback queue
// ends Run with an error. received, if set, sees incoming wire messages.
func (c *Conn) Run(ctx context.Context, received func(Message), nodes ...*Node) error {
	if !c.used.CompareAndSwap(false, true) {
		return errors.New("mambanet: connection is already in use")
	}
	defer func() { _ = c.Close() }()
	if err := ctx.Err(); err != nil {
		return err
	}
	ids := make(map[Identity]bool)
	for _, n := range nodes {
		if err := n.Validate(); err != nil {
			return err
		}
		if ids[n.Identity] {
			return fmt.Errorf("mambanet: duplicate identity %v", n.Identity)
		}
		ids[n.Identity] = true
	}
	defer func() {
		for _, n := range nodes {
			n.detach(c)
		}
	}()
	for _, n := range nodes {
		if !n.attach(c) {
			return fmt.Errorf("mambanet: node %v already running", n.Identity)
		}
	}
	return c.run(ctx, received, nodes)
}

func (c *Conn) run(ctx context.Context, received func(Message), nodes []*Node) error {
	ctx, cancel := context.WithCancelCause(ctx)
	// This also interrupts a blocked read or write.
	context.AfterFunc(ctx, func() { _ = c.Close() })
	c.mu.Lock()
	c.served = nodes
	c.mu.Unlock()
	input := make(chan Message, queueSize)
	var end error // why input was closed
	callbacks := make(chan func(), queueSize)
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(input)
		end = c.read(func(m Message) error {
			select {
			case input <- m:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	})
	wg.Go(func() {
		// Finish accepted events even if the last read also returned EOF.
		for f := range callbacks {
			f()
		}
	})
	defer func() {
		close(callbacks)
		cancel(nil)
		_ = c.Close()
		wg.Wait()
		c.mu.Lock()
		c.served, c.local = nil, nil
		c.nodes = table[struct{}]{}
		c.mu.Unlock()
	}()
	post := func(f func()) {
		select {
		case callbacks <- f:
		default:
			cancel(errors.New("mambanet: callback queue full"))
		}
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	err := c.tick(nodes, time.Now())
	for err == nil && ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case m, ok := <-input:
			if !ok {
				err = end
				continue
			}
			err = c.dispatch(nodes, m, post)
			if received != nil {
				post(func() { received(m) })
			}
		case <-c.wake:
			c.mu.Lock()
			local := c.local
			c.local = nil
			c.mu.Unlock()
			for _, d := range local {
				if err == nil && d.sender.Err() == nil { // else its request ended while this waited
					err = c.dispatch(nodes, d.Message, post)
				}
			}
		case <-ticker.C:
			now := time.Now()
			c.discover(AddressMessage{}, now, post) // forgets silent nodes
			err = c.tick(nodes, now)
		}
	}
	cancel(err) // an earlier reason stays
	return context.Cause(ctx)
}

func (c *Conn) tick(nodes []*Node, now time.Time) error {
	for _, n := range nodes {
		if err := c.Send(n.Tick(now)...); err != nil {
			return err
		}
	}
	return nil
}

func (c *Conn) dispatch(nodes []*Node, m Message, post func(func())) error {
	now := time.Now()
	if m.Type == TypeAddress {
		a, _ := ParseAddress(m.Data)
		if !a.usable() {
			return nil
		}
		c.discover(a, now, post)
	}
	for _, n := range nodes {
		out, err := n.handle(m, now, post)
		if err != nil && m.Type == TypeAddress {
			return err // from the AddressStore, because the message is usable
		}
		if err := c.Send(out...); err != nil {
			return err
		}
	}
	return nil
}
