// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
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
	served  []*Node      // the nodes of Run
	input   chan arrival // set together with served
	backlog []Message    // from the served nodes to each other, only for the loop of Run
}

// An arrival is a message for the loop of Run, or the reason that no more will come.
type arrival struct {
	Message
	local context.Context // of a local sender; nil for a message from the link
	err   error
}

// NewStream takes ownership of a full duplex byte stream such as a [net.Pipe].
// Close must interrupt concurrent reads and writes and return promptly.
func NewStream(stream io.ReadWriteCloser) *Conn {
	return &Conn{conn: stream, writing: make(chan struct{}, 1), done: make(chan struct{}), changed: make(chan struct{})}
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

// send is for every goroutine but the loop of Run, which would wait for itself here.
func (c *Conn) send(ctx context.Context, m Message) error {
	local, err := c.transmit(ctx, m)
	if err != nil || !local {
		return err
	}
	m.Data = bytes.Clone(m.Data)
	select {
	case c.input <- arrival{Message: m, local: ctx}:
		return nil
	case <-c.done:
		return net.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// transmit writes m to the link and tells whether a served node must see it too.
// A message for a served node stays here. The Axum's gateway would return it, and
// one press of a button would then count twice.
func (c *Conn) transmit(ctx context.Context, m Message) (local bool, err error) {
	if err := c.ended(ctx); err != nil {
		return false, err
	}
	if err := m.validate(); err != nil {
		return false, err
	}
	b, err := m.MarshalBinary()
	if err != nil {
		return false, err
	}
	c.mu.Lock()
	served := c.served
	c.mu.Unlock()
	for _, n := range served {
		if addr, _, ok := n.Address(); ok && addr == m.To {
			return true, nil
		}
	}
	local = m.To == Broadcast && (len(served) > 1 || len(served) == 1 && m.Type == TypeAddress)
	return local, c.write(ctx, b)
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
	err := writeFrame(c.conn, b, c.packet)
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

func writeFrame(w io.Writer, b []byte, packet bool) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(b) || packet && n != len(b) {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// read has one decoder for the whole link. It starts again at each start byte.
func (c *Conn) read(visit func(Message) error) error {
	var d Decoder
	size := 2048
	if c.packet {
		size = 65536
	}
	buf := make([]byte, size)
	for {
		select {
		case <-c.done:
			return net.ErrClosed
		default:
		}
		n, err := c.conn.Read(buf)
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
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	c.mu.Lock()
	c.served, c.input = nodes, make(chan arrival, queueSize)
	c.mu.Unlock()
	callbacks := make(chan func(), queueSize)
	var wg sync.WaitGroup
	wg.Go(func() {
		pass := func(a arrival) error {
			select {
			case c.input <- a:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// The end comes after the messages that were read before it.
		_ = pass(arrival{err: c.read(func(m Message) error { return pass(arrival{Message: m}) })})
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
		c.served = nil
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
	sweep := time.Now()
	err := c.tick(ctx, nodes, sweep)
	for err == nil && ctx.Err() == nil {
		if len(c.backlog) > 0 {
			m := c.backlog[0]
			c.backlog = c.backlog[1:]
			err = c.dispatch(ctx, nodes, m, post)
			continue
		}
		select {
		case <-ctx.Done():
		case a := <-c.input:
			if a.err != nil {
				err = a.err
				continue
			}
			if a.local != nil && a.local.Err() != nil {
				continue // the request ended while this waited
			}
			err = c.dispatch(ctx, nodes, a.Message, post)
			if a.local == nil && received != nil {
				post(func() { received(a.Message) })
			}
		case <-ticker.C:
			now := time.Now()
			if now.Sub(sweep) >= time.Second {
				c.discover(AddressMessage{}, now, post)
				sweep = now
			}
			err = c.tick(ctx, nodes, now)
		}
	}
	cancel(err) // an earlier reason stays
	return context.Cause(ctx)
}

// reply sends what a served node has to say from within the loop of Run.
func (c *Conn) reply(ctx context.Context, messages []Message) error {
	for _, m := range messages {
		local, err := c.transmit(ctx, m)
		if err != nil {
			return err
		}
		if local {
			c.backlog = append(c.backlog, m)
		}
	}
	return nil
}

func (c *Conn) tick(ctx context.Context, nodes []*Node, now time.Time) error {
	for _, n := range nodes {
		if err := c.reply(ctx, n.Tick(now)); err != nil {
			return err
		}
	}
	return nil
}

func (c *Conn) dispatch(ctx context.Context, nodes []*Node, m Message, post func(func())) error {
	now := time.Now()
	if m.Type == TypeAddress {
		a, _ := ParseAddress(m.Data)
		if !a.usable() {
			return nil
		}
		if a.Action == AddressInfo {
			c.discover(a, now, post)
		}
	}
	for _, n := range nodes {
		out, err := n.handle(m, now, post)
		if err != nil {
			if n.Server != nil && m.Type == TypeAddress {
				return err
			}
			continue
		}
		if err := c.reply(ctx, out); err != nil {
			return err
		}
	}
	return nil
}
