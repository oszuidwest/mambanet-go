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
	out       chan Message
	done      chan struct{}
	last      time.Time
	permanent bool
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
	p := &peer{out: make(chan Message, queueSize), done: make(chan struct{}), last: time.Now(), permanent: permanent}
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
	for addr, route := range r.routes.byAddr {
		if route.peer == p {
			r.routes.remove(addr)
		}
	}
}

// expire forgets nodes and clients that are silent. A client without nodes stays:
// its node may be asking for a new address.
func (r *Router) expire(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.routes.expire(now, func(reservation[*peer]) {})
	for p := range r.peers {
		if !p.permanent && now.Sub(p.last) >= nodeTimeout {
			r.drop(p)
		}
	}
}

func (r *Router) sweep(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			r.expire(now)
		}
	}
}

func (r *Router) forward(src *peer, m Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.peers[src] {
		return
	}
	src.last = time.Now()
	if m.Type == TypeAddress {
		a, _ := ParseAddress(m.Data)
		r.routes.learn(a, src, src.last, func(reservation[*peer], reservation[*peer]) {})
	}
	if dest := r.routes.byAddr[m.To].peer; dest != nil {
		if dest != src {
			r.enqueue(dest, m)
		}
		return
	}
	// Flood unknown destinations as well as broadcasts.
	for p := range r.peers {
		if p != src {
			r.enqueue(p, m)
		}
	}
}

// enqueue drops a link that is a whole queue behind. Waiting for it would delay the others.
func (r *Router) enqueue(p *peer, m Message) {
	select {
	case p.out <- m:
	default:
		r.drop(p)
	}
}

func (p *peer) write(ctx context.Context, send func(Message) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.done:
			return net.ErrClosed
		case m := <-p.out:
			if err := send(m); err != nil {
				return err
			}
		}
	}
}

// attend serves one listener, socket or link: it runs accept, forgets silent nodes
// meanwhile and closes c at the end.
func (r *Router) attend(ctx context.Context, c io.Closer, accept func(context.Context, *sync.WaitGroup) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { r.sweep(ctx); _ = c.Close() })
	cancel(accept(ctx, &wg))
	return context.Cause(ctx)
}

// Serve accepts TCP or Unix stream clients. It owns the listener and
// closes all accepted connections when ctx ends or Accept fails.
func (r *Router) Serve(ctx context.Context, l net.Listener) error {
	return r.attend(ctx, l, func(ctx context.Context, wg *sync.WaitGroup) error {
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
	return r.attend(ctx, c, func(ctx context.Context, _ *sync.WaitGroup) error {
		p := r.join(true)
		if p == nil {
			return errors.New("mambanet: router is full")
		}
		return r.bridge(ctx, p, c)
	})
}

func (r *Router) bridge(ctx context.Context, p *peer, c *Conn) error {
	defer r.leave(p)
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		cancel(p.write(ctx, func(m Message) error { return c.send(ctx, m) }))
	}()
	cancel(c.read(func(m Message) error {
		if m.validate() == nil {
			r.forward(p, m)
		}
		return ctx.Err()
	}))
	<-done
	_ = c.Close()
	return context.Cause(ctx)
}

// ServeUDP owns the socket. Each source address and port is a separate
// client. Only complete, valid messages can register or refresh one.
func (r *Router) ServeUDP(ctx context.Context, s *net.UDPConn) error {
	return r.attend(ctx, s, func(ctx context.Context, wg *sync.WaitGroup) error {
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
				_ = p.write(ctx, func(m Message) error {
					b, err := m.MarshalBinary()
					if err == nil {
						_, err = s.WriteToUDPAddrPort(b, addr)
					}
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
