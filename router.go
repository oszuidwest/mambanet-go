// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"
)

const maxLinks = 1024

// Router joins links into one network. Run Serve, ServeUDP and Bridge
// concurrently on the same Router. The zero value is ready to use.
// Use a loop-free topology. MambaNet has no hop count.
type Router struct {
	mu     sync.Mutex
	peers  map[*peer]bool
	routes table[*peer]
	active int
}

type peer struct {
	out  chan []byte
	done chan struct{}
	idle *time.Timer // drops a silent client; nil for a permanent link
}

// Count closing clients too. A flood of short connections must not
// leave an unbounded number of sockets draining in the background.
func (r *Router) join(permanent bool) *peer {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active >= maxLinks {
		return nil
	}
	if r.peers == nil {
		r.peers = make(map[*peer]bool)
	}
	p := &peer{out: make(chan []byte, queueSize), done: make(chan struct{})}
	if !permanent {
		// Without nodes it stays: its node may be asking for a new address.
		p.idle = time.AfterFunc(nodeTimeout, func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.drop(p)
		})
	}
	r.peers[p] = true
	r.active++
	return p
}

func (r *Router) leave(p *peer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.drop(p)
	r.active--
}

func (r *Router) drop(p *peer) {
	if !r.peers[p] {
		return
	}
	delete(r.peers, p)
	close(p.done)
	if p.idle != nil {
		p.idle.Stop()
	}
	for addr, route := range r.routes.byAddr {
		if route.peer == p {
			r.routes.remove(addr)
		}
	}
}

// forward passes on a message that came in from src and was valid.
func (r *Router) forward(src *peer, m Message) {
	b, err := m.MarshalBinary()
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.peers[src] {
		return
	}
	if src.idle != nil {
		src.idle.Reset(nodeTimeout)
	}
	now := time.Now()
	if m.Type == TypeAddress {
		a, _ := ParseAddress(m.Data)
		r.routes.learn(a, src, now, func(_, _ AddressMessage) {})
	}
	if dest := r.routes.route(m.To, now); dest != nil {
		if dest != src {
			r.enqueue(dest, b)
		}
		return
	}
	// Flood unknown destinations as well as broadcasts.
	for p := range r.peers {
		if p != src {
			r.enqueue(p, b)
		}
	}
}

// enqueue drops a link that is a whole queue behind. Waiting for it would delay the others.
func (r *Router) enqueue(p *peer, b []byte) {
	select {
	case p.out <- b:
	default:
		r.drop(p)
	}
}

func (p *peer) write(ctx context.Context, send func([]byte) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.done:
			return net.ErrClosed
		case b := <-p.out:
			if err := send(b); err != nil {
				return err
			}
		}
	}
}

// attend runs accept until ctx ends or accept fails. It closes c, which ends accept,
// and waits for everything that accept started.
func attend(ctx context.Context, c io.Closer, accept func(context.Context, *sync.WaitGroup) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { <-ctx.Done(); _ = c.Close() })
	cancel(accept(ctx, &wg))
	return context.Cause(ctx)
}

// Serve accepts TCP or Unix stream clients. It owns the listener and
// closes all accepted connections when ctx ends or Accept fails.
func (r *Router) Serve(ctx context.Context, l net.Listener) error {
	return attend(ctx, l, func(ctx context.Context, wg *sync.WaitGroup) error {
		for {
			rw, err := l.Accept()
			if err != nil {
				return err
			}
			p := r.join(false)
			if p == nil {
				_ = rw.Close()
				continue
			}
			wg.Go(func() { _ = r.bridge(ctx, p, NewStream(rw)) })
		}
	})
}

// Bridge attaches one persistent link, such as an Ethernet interface or a
// connection to another router. It owns and closes c.
func (r *Router) Bridge(ctx context.Context, c *Conn) error {
	if !c.used.CompareAndSwap(false, true) {
		return errors.New("mambanet: connection is already in use")
	}
	p := r.join(true)
	if p == nil {
		_ = c.Close()
		return errors.New("mambanet: router is full")
	}
	return r.bridge(ctx, p, c)
}

func (r *Router) bridge(ctx context.Context, p *peer, c *Conn) error {
	defer r.leave(p)
	ctx, cancel := context.WithCancelCause(ctx)
	context.AfterFunc(ctx, func() { _ = c.Close() })
	var wg sync.WaitGroup
	wg.Go(func() { cancel(p.write(ctx, func(b []byte) error { return c.write(ctx, b) })) })
	cancel(c.read(func(m Message) error {
		if m.validate() == nil {
			r.forward(p, m)
		}
		return ctx.Err()
	}))
	wg.Wait()
	_ = c.Close()
	return context.Cause(ctx)
}

// ServeUDP owns the socket. Each source address and port is a separate
// client. Only complete, valid messages can register or refresh one.
func (r *Router) ServeUDP(ctx context.Context, s *net.UDPConn) error {
	return attend(ctx, s, func(ctx context.Context, wg *sync.WaitGroup) error {
		clients := make(map[netip.AddrPort]*peer)
		var mu sync.Mutex
		client := func(addr netip.AddrPort) *peer {
			mu.Lock()
			defer mu.Unlock()
			if p := clients[addr]; p != nil {
				return p
			}
			p := r.join(false)
			if p == nil {
				return nil
			}
			clients[addr] = p
			wg.Go(func() {
				defer r.leave(p)
				_ = p.write(ctx, func(b []byte) error {
					_, err := s.WriteToUDPAddrPort(b, addr)
					return err
				})
				mu.Lock()
				delete(clients, addr)
				mu.Unlock()
			})
			return p
		}
		// Read the entire datagram even on systems that report truncation
		// as a socket error.
		buf := make([]byte, 65536)
		for {
			n, addr, err := s.ReadFromUDPAddrPort(buf)
			if err != nil {
				return err
			}
			for _, m := range new(Decoder).Feed(buf[:n]) {
				if m.validate() != nil {
					continue
				}
				if p := client(addr); p != nil {
					r.forward(p, m)
				}
			}
		}
	})
}
