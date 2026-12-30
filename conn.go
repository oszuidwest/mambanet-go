// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"time"
)

const (
	// Port is the UDP port of a MambaNet gateway.
	Port = 34848
	// LocalPort is a port to send from. Any other fixed port will do, as long as
	// every program on the same computer has its own.
	LocalPort = 34849
)

// Conn is a UDP connection with a MambaNet gateway, such as the one in the rack of an
// Axum. Its methods are safe for concurrent use.
//
// There is no TCP: a TCP client that disappears without saying goodbye can take the
// gateway of the Axum down with it.
type Conn struct {
	conn    net.Conn
	running sync.Mutex
}

// Dial opens a connection with the gateway at address, a host with or without a
// port. Nothing is sent yet.
//
// Always use the same localPort, such as LocalPort. The gateway of the Axum has 999 places for
// addresses and ports that send something. It does not free a place where no node got
// an address, and it crashes when there is none left. With 0 the system chooses a new
// port each time; only use that for tests.
func Dial(ctx context.Context, address string, localPort int) (*Conn, error) {
	if _, _, err := net.SplitHostPort(address); err != nil {
		address = net.JoinHostPort(address, strconv.Itoa(Port))
	}
	d := net.Dialer{LocalAddr: &net.UDPAddr{Port: localPort}}
	conn, err := d.DialContext(ctx, "udp", address)
	if err != nil {
		return nil, err
	}
	return &Conn{conn: conn}, nil
}

// Close closes the connection.
func (c *Conn) Close() error { return c.conn.Close() }

// Send sends messages, each in a datagram of its own. The gateway of the Axum joins what it
// receives into one stream for all clients, so half a message would also damage the
// next message of another client.
func (c *Conn) Send(messages ...Message) error {
	for _, m := range messages {
		b, err := m.MarshalBinary()
		if err != nil {
			return err
		}
		if _, err := c.conn.Write(b); err != nil {
			return err
		}
	}
	return nil
}

// Run keeps nodes on the network until ctx ends or the connection fails, and always
// returns an error. It starts with Reset, so every run asks for new addresses. Only
// one Run at a time is possible, with all nodes of the connection.
//
// UDP does not tell when the other side is gone. The engine of an Axum announces itself
// every second; use received, which may be nil, to see every message and decide.
func (c *Conn) Run(ctx context.Context, received func(Message), nodes ...*Node) error {
	if !c.running.TryLock() {
		return errors.New("mambanet: connection is already running")
	}
	defer c.running.Unlock()
	for _, n := range nodes {
		if err := n.Validate(); err != nil {
			return err
		}
	}
	for _, n := range nodes {
		n.Reset()
	}
	// Wakes up Read when ctx ends.
	stop := context.AfterFunc(ctx, func() { _ = c.conn.SetReadDeadline(time.Now()) })
	defer stop()
	buf := make([]byte, 2048)
	for {
		err := c.step(ctx, buf, received, nodes)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return err
		}
	}
}

// step sends what is due, and waits at most a second for a datagram.
func (c *Conn) step(ctx context.Context, buf []byte, received func(Message), nodes []*Node) error {
	if err := c.conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	// Checked after setting the deadline, which can undo the one that ends Read.
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, n := range nodes {
		if err := c.Send(n.Tick(time.Now())...); err != nil {
			return err
		}
	}
	size, err := c.conn.Read(buf)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return nil
	}
	if err != nil {
		return err
	}
	var d Decoder
	for _, m := range d.Feed(buf[:size]) {
		for _, n := range nodes {
			out, err := n.Handle(m, time.Now())
			if err != nil {
				continue // damaged, or not something we know
			}
			if err := c.Send(out...); err != nil {
				return err
			}
		}
		if received != nil {
			received(m)
		}
	}
	return nil
}
