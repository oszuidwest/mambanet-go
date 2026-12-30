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

func (t *table[T]) remove(addr uint32) reservation[T] {
	entry := t.byAddr[addr]
	delete(t.byID, entry.Identity)
	delete(t.byAddr, addr)
	return entry
}

// learn reports who had to leave the address and then who has it now. A zero
// address means absent. The caller holds its lock throughout the update.
func (t *table[T]) learn(a AddressMessage, peer T, now time.Time, change func(reservation[T], reservation[T])) {
	if a.Action != AddressInfo || !a.usable() {
		return
	}
	prev := t.byID[a.Identity]
	if a.Services&ServiceValid == 0 {
		if prev != 0 {
			change(t.remove(prev), reservation[T]{})
		}
		return
	}
	if t.byAddr == nil {
		t.byAddr = make(map[uint32]reservation[T])
		t.byID = make(map[Identity]uint32)
	}
	old := t.remove(prev)
	if other := t.remove(a.Address); other.Address != 0 {
		change(other, reservation[T]{})
	}
	if len(t.byAddr) >= maxNodes {
		return
	}
	ttl := nodeTimeout
	if a.Services&ServiceEngine != 0 {
		ttl = engineTimeout
	}
	next := reservation[T]{a, peer, now.Add(ttl)}
	t.byAddr[a.Address] = next
	t.byID[a.Identity] = a.Address
	change(old, next)
}

func (t *table[T]) expire(now time.Time, lost func(reservation[T])) {
	for addr, entry := range t.byAddr {
		if !now.Before(entry.until) {
			lost(t.remove(addr))
		}
	}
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
	change := func(old, next reservation[struct{}]) {
		if old.AddressMessage == next.AddressMessage {
			return
		}
		close(c.changed)
		c.changed = make(chan struct{})
		if c.OnNodeChange != nil {
			post(func() { c.OnNodeChange(old.AddressMessage, next.AddressMessage) })
		}
	}
	if a.valid() {
		c.nodes.learn(a, struct{}{}, now, change)
	} else {
		c.nodes.expire(now, func(old reservation[struct{}]) { change(old, reservation[struct{}]{}) })
	}
}
