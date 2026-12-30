// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"context"
	"errors"
	"net"
	"time"
)

const (
	nodeTimeout   = 110 * time.Second
	engineTimeout = 4 * time.Second
	maxNodes      = queueSize // so that all of them can leave at once
)

// A reservation connects a protocol address to a peer on one link.
type reservation[T any] struct {
	AddressMessage
	peer  T
	until time.Time
}

// Index both ways. A returning device can have a different address.
type table[T any] struct {
	byAddr map[uint32]reservation[T]
	byID   map[Identity]uint32
}

func (t *table[T]) remove(addr uint32) AddressMessage {
	entry := t.byAddr[addr].AddressMessage
	delete(t.byID, entry.Identity)
	delete(t.byAddr, addr)
	return entry
}

// learn forgets who has been silent for too long and adds a valid announcement.
// change hears who left an address before it hears who has it now. An address of
// zero means absent, also on both sides. The caller holds its lock throughout.
func (t *table[T]) learn(a AddressMessage, peer T, now time.Time, change func(old, next AddressMessage)) {
	for addr, entry := range t.byAddr {
		if !now.Before(entry.until) {
			change(t.remove(addr), AddressMessage{})
		}
	}
	if a.Action != AddressInfo || !a.usable() {
		return
	}
	old := t.remove(t.byID[a.Identity])
	if a.Services&ServiceValid == 0 {
		change(old, AddressMessage{})
		return
	}
	change(t.remove(a.Address), AddressMessage{})
	if len(t.byAddr) >= maxNodes {
		return
	}
	if t.byAddr == nil {
		t.byAddr = make(map[uint32]reservation[T])
		t.byID = make(map[Identity]uint32)
	}
	ttl := nodeTimeout
	if a.Services&ServiceEngine != 0 {
		ttl = engineTimeout
	}
	t.byAddr[a.Address] = reservation[T]{a, peer, now.Add(ttl)}
	t.byID[a.Identity] = a.Address
	change(old, a)
}

// route returns the peer that leads to addr, or the zero peer if nobody knows.
func (t *table[T]) route(addr uint32, now time.Time) (peer T) {
	if entry := t.byAddr[addr]; now.Before(entry.until) {
		peer = entry.peer
	}
	return peer
}

// Nodes returns a snapshot of the latest valid announcements, keyed by address.
func (c *Conn) Nodes() map[uint32]AddressMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[uint32]AddressMessage, len(c.nodes.byAddr))
	for addr, n := range c.nodes.byAddr {
		out[addr] = n.AddressMessage
	}
	return out
}

// WaitNode waits for a valid announcement from id, including a local node.
// Use a context with a deadline if the device might be absent.
func (c *Conn) WaitNode(ctx context.Context, id Identity) (AddressMessage, error) {
	if !id.valid() {
		return AddressMessage{}, errors.New("mambanet: invalid identity")
	}
	for {
		c.mu.Lock()
		n := c.nodes.byAddr[c.nodes.byID[id]]
		changed := c.changed
		c.mu.Unlock()
		if n.Address != 0 {
			return n.AddressMessage, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return AddressMessage{}, ctx.Err()
		case <-c.done:
			return AddressMessage{}, net.ErrClosed
		}
	}
}

// Ping requests an announcement from addr or from everyone at Broadcast.
// It also works before the sender has an address.
func (c *Conn) Ping(addr uint32) error {
	if addr == 0 || addr > Broadcast {
		return errors.New("mambanet: invalid ping address")
	}
	return c.Send(Message{To: addr, Type: TypeAddress, Data: AddressMessage{Action: AddressPing}.bytes()})
}

// discover must get a post that only queues: it holds the lock that Nodes needs.
func (c *Conn) discover(a AddressMessage, now time.Time, post func(func())) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes.learn(a, struct{}{}, now, func(old, next AddressMessage) {
		if old == next {
			return
		}
		close(c.changed)
		c.changed = make(chan struct{})
		if c.OnNodeChange != nil {
			post(func() { c.OnNodeChange(old, next) })
		}
	})
}
