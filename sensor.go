// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"bytes"
	"errors"
	"time"
)

type reading struct {
	value   Value
	pending bool
	next    time.Time
}

// UpdateSensor stores a reading and reports it through the running connection.
// Frequency 0 disables reports, 1 sends each update immediately and 2 through
// 7 keep only the latest reading until Tick. Like object.c, Tick skips 1, 2,
// 4, 20, 100 or 200 ticks of 50 ms after a send, then sends on the next tick.
//
// libmbn uses the same slot for every type. A button release could replace
// a press there and two encoder steps could become one. Mark such objects
// Event. They send synchronously at every nonzero frequency and never replay
// an operation in response to GetSensor. The wire type alone cannot tell an
// encoder step from an absolute signed reading.
//
// Concurrent calls for the same object may go out in either order.
func (n *Node) UpdateSensor(number uint16, v Value) error {
	n.mu.Lock()
	m, err := n.sensorMessage(number, v)
	c := n.conn
	if err == nil && c == nil {
		err = errors.New("mambanet: node is not running")
	}
	if err != nil {
		n.mu.Unlock()
		return err
	}
	f := n.currentFrequency(number)
	event := n.object(number).Event
	if !event {
		if n.sensors == nil {
			n.sensors = make(map[uint16]reading)
		}
		r := n.sensors[number]
		r.value = Value{v.Type, bytes.Clone(v.Data)}
		r.pending = f > 1
		n.sensors[number] = r
	}
	n.mu.Unlock()
	if f == 1 || event && f != 0 {
		return c.Send(m)
	}
	return nil
}

func (n *Node) flush(now time.Time, out []Message) []Message {
	for number, r := range n.sensors {
		if !r.pending {
			continue
		}
		f := n.currentFrequency(number)
		if f == 0 || f > 1 && now.Before(r.next) {
			continue
		}
		m, err := n.sensorMessage(number, r.value)
		if err != nil {
			continue
		}
		out = append(out, m)
		skipped := [...]int{0, 0, 1, 2, 4, 20, 100, 200}
		r.next = now.Add(time.Duration(skipped[f])*50*time.Millisecond + 25*time.Millisecond) // half a tick early, because ticks can be late
		r.pending = false
		n.sensors[number] = r
	}
	return out
}
