// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"errors"
	"sync"
	"time"
)

// ServerAddress is reserved for the address server.
const ServerAddress = 0x1ffff

// AddressStore keeps assignments across runs. Save replaces the entry for
// the given identity. Calls are serialized and must return promptly.
type AddressStore interface {
	Load() ([]AddressMessage, error)
	Save(AddressMessage) error
}

// AddressServer assigns the first free address starting at 1. Give one Node
// on the network a Server. The zero value keeps assignments in memory. It gives
// out no new address until five seconds after it first hears a node, to learn
// which are taken.
type AddressServer struct {
	Store    AddressStore
	mu       sync.Mutex
	assigned map[Identity]AddressMessage
	used     map[uint32]bool
	seen     map[Identity]time.Time
	ready    time.Time
}

func (s *AddressServer) init(now time.Time) error {
	if s.assigned != nil {
		return nil
	}
	var entries []AddressMessage
	if s.Store != nil {
		var err error
		if entries, err = s.Store.Load(); err != nil {
			return err
		}
	} else {
		s.ready = now.Add(5 * time.Second)
	}
	assigned := make(map[Identity]AddressMessage)
	used := map[uint32]bool{ServerAddress: true}
	for _, a := range entries {
		a.Services |= ServiceValid
		a.Action = AddressAssign
		if !a.usable() || used[a.Address] || assigned[a.Identity].Address != 0 || len(assigned) >= maxNodes {
			return errors.New("mambanet: invalid or duplicate stored assignment")
		}
		assigned[a.Identity] = a
		used[a.Address] = true
	}
	s.assigned, s.used, s.seen = assigned, used, make(map[Identity]time.Time)
	return nil
}

func (s *AddressServer) handle(a AddressMessage, now time.Time) ([]Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.init(now); err != nil {
		return nil, err
	}
	a.Action = AddressAssign
	id := a.Identity
	old, known := s.assigned[id]
	valid := a.Services&ServiceValid != 0
	switch {
	case valid:
		// A stale device must give up its claim before it can request another.
		if known && old.Address != a.Address || !known && s.used[a.Address] {
			a.Address = 0
			a.Services &^= ServiceValid
			return assignment(a), nil
		}
	case known:
		if last, ok := s.seen[id]; ok && now.Sub(last) <= 5*time.Second {
			return nil, nil
		}
		a = old
	case now.Before(s.ready):
		return nil, nil // the node asks again after askEvery
	default:
		a.Address = 1
		for s.used[a.Address] {
			a.Address++
		}
		a.Engine = 0
		a.Services |= ServiceValid
	}
	if !known && len(s.assigned) >= maxNodes {
		return nil, nil
	}
	if a != old {
		if s.Store != nil {
			if err := s.Store.Save(a); err != nil {
				return nil, err
			}
		}
		s.assigned[id] = a
		s.used[a.Address] = true
	}
	s.seen[id] = now
	if valid {
		return nil, nil
	}
	return assignment(a), nil
}

func assignment(a AddressMessage) []Message {
	return []Message{{From: ServerAddress, To: Broadcast, Type: TypeAddress, Data: a.bytes()}}
}
