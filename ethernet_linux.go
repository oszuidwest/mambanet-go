// SPDX-License-Identifier: GPL-2.0-only

package mambanet

import (
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

// OpenEthernet uses raw Ethernet frames with EtherType 0x8820 on Linux.
// The process needs permission to open a packet socket.
func OpenEthernet(name string) (*Conn, error) {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return nil, err
	}
	if len(iface.HardwareAddr) != 6 {
		return nil, errors.New("mambanet: expected a six-byte Ethernet address")
	}
	// ETH_P_ALL also delivers traffic from other programs on this host.
	proto := binary.NativeEndian.Uint16([]byte{0, syscall.ETH_P_ALL})
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, int(proto))
	if err != nil {
		return nil, err
	}
	if err = syscall.Bind(fd, &syscall.SockaddrLinklayer{Protocol: proto, Ifindex: iface.Index}); err != nil {
		_ = syscall.Close(fd)
		return nil, err
	}
	c := NewStream(&ethernetLink{file: os.NewFile(uintptr(fd), name), src: mac(iface.HardwareAddr)})
	c.packet = true
	return c, nil
}

type ethernetLink struct {
	file   *os.File
	src    mac
	mu     sync.Mutex
	routes table[mac]
	sweep  time.Time
}

func (l *ethernetLink) Close() error { return l.file.Close() }

// receive reads one Ethernet frame. Some networks return our own broadcasts, which
// would look like another way to the same node. Those are skipped, but not what
// other programs on this host send: that has the same source and is outgoing.
func (l *ethernetLink) receive(b []byte) (n int, err error) {
	raw, err := l.file.SyscallConn()
	if err != nil {
		return 0, err
	}
	for {
		var from syscall.Sockaddr
		wait := raw.Read(func(fd uintptr) bool {
			n, from, err = syscall.Recvfrom(int(fd), b, 0)
			return !errors.Is(err, syscall.EAGAIN)
		})
		if wait != nil {
			return 0, wait
		}
		if err != nil {
			return 0, err
		}
		if ll, ok := from.(*syscall.SockaddrLinklayer); ok && ll.Pkttype != syscall.PACKET_OUTGOING && mac(ll.Addr[:6]) == l.src {
			continue
		}
		return n, nil
	}
}

func (l *ethernetLink) Read(buf []byte) (int, error) {
	var frame [14 + maxFrame]byte
	for {
		n, err := l.receive(frame[:])
		if err != nil {
			return 0, err
		}
		data, src := ethernetPayload(frame[:n])
		m, err := ParseMessage(data)
		if err != nil {
			continue
		}
		if m.Type == TypeAddress {
			a, _ := ParseAddress(m.Data)
			l.mu.Lock()
			now := time.Now()
			if !now.Before(l.sweep) {
				l.routes.expire(now, func(reservation[mac]) {})
				l.sweep = now.Add(time.Second)
			}
			l.routes.learn(a, src, now, func(reservation[mac], reservation[mac]) {})
			l.mu.Unlock()
		}
		return copy(buf, data), nil
	}
}

func (l *ethernetLink) Write(b []byte) (int, error) {
	m, err := ParseMessage(b)
	if err != nil {
		return 0, err
	}
	l.mu.Lock()
	route := l.routes.byAddr[m.To]
	l.mu.Unlock()
	var dst mac
	if time.Now().Before(route.until) {
		dst = route.peer
	}
	if err := writeFrame(l.file, ethernetFrame(l.src, dst, b), true); err != nil {
		return 0, err
	}
	return len(b), nil
}
