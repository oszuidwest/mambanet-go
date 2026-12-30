# mambanet-go

[![CI](https://github.com/oszuidwest/mambanet-go/actions/workflows/ci.yml/badge.svg)](https://github.com/oszuidwest/mambanet-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/oszuidwest/mambanet-go.svg)](https://pkg.go.dev/github.com/oszuidwest/mambanet-go)

MambaNet is D&R's open, multi-master control protocol for studio equipment.
A node can be a panel, a machine or a program. Any node can ask another
what objects it has, read their sensors and set their actuators. An engine
links objects. For example, it can light a lamp on one panel when someone
presses a button on another.

The default link is layer 2 Ethernet. The same messages also travel over
UDP, TCP and Unix sockets. MambaNet also exists on CAN and RS-232, which
this package does not support. See the [D&R white paper](http://www.mambanet.org/MambaNet%20-%20Whitepaper%20-%20IBC2008.pdf).

```sh
go get github.com/oszuidwest/mambanet-go
```

Go 1.26 or later, standard library only. Import `github.com/oszuidwest/mambanet-go` as `mambanet`.

| Link | Open a connection | Systems |
| --- | --- | --- |
| UDP | `Dial(ctx, host, LocalPort)` | Linux, macOS, Windows |
| TCP | `DialTCP(ctx, host)` | Linux, macOS, Windows |
| Unix stream | `DialUnix(ctx, path)` | Systems with Unix sockets |
| Ethernet, type `0x8820` | `OpenEthernet("eth0")` | Linux with packet socket permission |
| Other byte stream | `NewStream(rw)` | Any with a full duplex `io.ReadWriteCloser` |

TCP and UDP default to port 34848. **Use UDP with a fixed local port for
an Axum. A lost TCP connection can stop its gateway.**

Closing the stream you give to `NewStream` must interrupt its reads and writes.

## A button

Set the fields before starting the node. In these examples `ctx` controls
the lifetime of the program. The manufacturer and product numbers are
examples. Give each device its own permanent identity.

```go
button := &mambanet.Node{
    Identity: mambanet.Identity{Manufacturer: 0x7fff, Product: 1, Unique: 1},
    Name: "Button", Firmware: 1,
    Objects: []mambanet.Object{{
        Description: "Press", Frequency: 1, Event: true,
        Sensor: mambanet.Range{Type: mambanet.State, Size: 1, Max: 1},
    }},
}
c, err := mambanet.Dial(ctx, "192.0.2.10", mambanet.LocalPort)
if err != nil { return err }
defer c.Close()
go func() { log.Print(c.Run(ctx, nil, button)) }()
if _, err := c.WaitNode(ctx, button.Identity); err != nil { return err }

// Call on each edge, with 1 for press and 0 for release.
edge := func(state uint32) error {
    return button.UpdateSensor(mambanet.FirstObject, mambanet.StateValue(state, 1))
}
```

`Run` validates all nodes before sending, requests an address starting at
zero and retries every six seconds. It answers requests and announces
each ordinary node every 30 seconds. When the connection fails or the
context ends, `Run` closes the link. Requests and events that were still
under way are lost then. Open a new connection to reconnect.

`UpdateSensor` keeps the latest reading. Frequency 0 disables reports,
1 sends immediately and 2 through 7 limit the rate. Mark buttons and
encoder steps with `Event: true`. Each enabled event goes out immediately,
even when a receiver sets a slower rate. Events are never replayed as
readings. A sensor with no known reading returns an error.

## An engine linking two nodes

Run the engine on its own connection. This example links the button to a
one-byte state actuator on a second node. Both addresses come from the
current list. The button broadcasts while its default engine is zero.

```go
engine := &mambanet.Node{
    Identity: mambanet.Identity{Manufacturer: 0x7fff, Product: 3, Unique: 1},
    Name: "Lights", Engine: true,
}
lampID := mambanet.Identity{Manufacturer: 0x7fff, Product: 2, Unique: 1}
engine.OnSensor = func(from uint32, number uint16, v mambanet.Value) {
    nodes := c.Nodes()
    if nodes[from].Identity != button.Identity || number != mambanet.FirstObject {
        return
    }
    ctx, cancel := context.WithTimeout(ctx, 2*time.Second) // a dead lamp holds up other callbacks
    defer cancel()
    for addr, node := range nodes {
        if node.Identity == lampID {
            if _, err := engine.SetActuator(ctx, addr, mambanet.FirstObject, v); err != nil {
                log.Print(err)
            }
        }
    }
}
if err := c.Ping(mambanet.Broadcast); err != nil { return err }
return c.Run(ctx, nil, engine)
```

Engines announce every second and expire after four seconds. Other nodes
expire after 110 seconds. `OnNodeChange` receives the old and new entries.
A zero address marks the missing side of an arrival or departure.
Callbacks run in order and may make requests. Return promptly. If the
queue of 4096 callbacks fills, `Run` returns an error.

Use `GetInfo`, `GetSensor`, `GetActuator`, `SetActuator`, `GetFrequency` and
`SetFrequency` on a running node. `GetEngine` and `SetEngine` use actuator
14 for the node's default engine. D&R reserves the separate per-object
engine commands, so there are no methods for them. An acknowledgement must
match the peer, message ID, object and response action. Requests send up to
15 times at one-second intervals. Use a context deadline for a shorter wait.
A lost reply can cause a command to run twice. Repeating `SetActuator`
or `SetFrequency` on the same remote object replaces any pending call
to that method. The older call returns `ErrReplaced`.

Nodes on the same connection reach each other inside the program. Only
broadcasts and messages for other nodes go out on the link.

## A network without an Axum

Start one address server on the network. A pipe connects it directly to
the router. Replace the example address with the local interface address.

```go
socket, err := net.ListenUDP("udp", &net.UDPAddr{
    IP: net.IPv4(192, 0, 2, 10), Port: mambanet.Port,
})
if err != nil { return err }
server := &mambanet.Node{
    Identity: mambanet.Identity{Manufacturer: 0x7fff, Product: 4, Unique: 1},
    Name: "Addresses", Server: &mambanet.AddressServer{},
}
var router mambanet.Router
a, b := net.Pipe()
ctx, cancel := context.WithCancel(ctx)
defer cancel()
done := make(chan error, 3)
go func() { done <- router.ServeUDP(ctx, socket) }()
go func() { done <- router.Bridge(ctx, mambanet.NewStream(a)) }()
go func() { done <- mambanet.NewStream(b).Run(ctx, nil, server) }()
err = <-done
cancel()
<-done
<-done
return err
```

Use `router.Serve(ctx, listener)` with a TCP or Unix `net.Listener` and
`router.Bridge(ctx, conn)` with any other link. Run each on the same
router in a separate goroutine. Connect links without loops. The router
learns valid announcements and floods broadcasts and unknown destinations.
It drops links that fall 4096 messages behind and clients that stay
silent for 110 seconds. It accepts up to 1024 links and clients.

The server reserves `0x1ffff` and assigns the first free address starting
at 1. Assignments never expire. At startup the server pings all nodes
and reserves addresses as replies arrive. Use `AddressServer.Store` to keep
assignments across restarts, including those of offline nodes. Without it
the server gives out no new address until five seconds after it first hears
a node. If it still misses a reply, two nodes can share an address for a
while, and both act on a command for it. Store errors stop `Run`.
Each address table and the server hold up to 4096 entries and ignore
new entries when full. Use a trusted network. Messages are unauthenticated.

## Before you connect to an Axum

> [!WARNING]
> An Axum may be on air. Test outside broadcast hours first. Enable UDP
> in the console's web interface under IP/Clock configuration.

- **Use a fixed local UDP port.** The console gateway has 999 slots for
  source addresses and ports. It can keep slots for clients that never
  got an address and crash when full. Give each program its own fixed
  port. Reuse it after restarts.
- **Avoid TCP.** A vanished client can kill the gateway with SIGPIPE.
  `Close` stops writes, half-closes TCP and Unix sockets and drains
  incoming data for up to a second. A crash or cable failure can still take the gateway down.
- **Send whole messages.** The gateway shares a decoder between UDP
  clients. `Conn.Send` puts each message in its own datagram.
- **Keep identities stable.** The console stores each node and counts
  address requests. Two nodes with the same identity fight over an address.
  Keep manufacturer and product below `0x8000`. The console can assign
  an address to a higher number such as `0xffff` yet fail to link the
  device. D&R assigns manufacturer numbers. `0x7fff` is not reserved.
- **Change `Firmware` when you change `Objects`.** The console caches
  object descriptions by manufacturer, product and major firmware version.
- **Release what you press.** A release after 750 ms or more can undo
  a toggle. The engine can also treat a sensor reply as an operation.
  Only supply actual readings.

## Wire format and testing

Use `ParseMessage`, `ParseAddress`, `ParseObject` and `ParseObjectInfo` for
captures. Use one `Decoder` per stream.

The tests compare messages and numbers with libmbn 1.10. This was also run
by hand:

- A node over UDP, TCP and a Unix socket against the original gateway,
  address server, learner and engine.
- Nodes built on libmbn over UDP, TCP, a Unix socket and raw Ethernet
  against this router, address server and engine.

All of that ran on one computer, without an Axum console.

## License

[GPL-2.0-only](LICENSE). Based on libmbn and the Axum programs, copyright
2009 D&R Electronica Weesp B.V. This is an independent implementation.
Axum and MambaNet are names of D&R.
