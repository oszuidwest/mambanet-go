// SPDX-License-Identifier: GPL-2.0-only

// Package mambanet implements D&R's MambaNet control protocol for studio equipment.
//
// A [Node] has objects with sensors, actuators or both. Any node can query or
// command another. An engine links them by responding to sensor changes.
// An [AddressServer] assigns addresses and a [Router] joins network links.
//
// [Conn.Run] serves nodes over UDP, TCP, Unix sockets, byte streams and,
// on Linux, Ethernet. Use UDP and a fixed local port with an
// Axum. A broken TCP connection can stop the console's gateway.
//
// For manual operation use [Node.Tick], [Node.Handle] and one [Decoder]
// per byte stream. [ParseMessage] reads a single complete frame.
package mambanet
