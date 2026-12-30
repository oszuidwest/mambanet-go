# mambanet-go

[![CI](https://github.com/oszuidwest/mambanet-go/actions/workflows/ci.yml/badge.svg)](https://github.com/oszuidwest/mambanet-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/oszuidwest/mambanet-go.svg)](https://pkg.go.dev/github.com/oszuidwest/mambanet-go)

A Go package for MambaNet, the open protocol that D&R designed to control studio equipment.

A device or program on a MambaNet network has one or more nodes, and a node has objects that other nodes can ask about. An object can have a sensor, which the node reports to the network, and an actuator, which other nodes can set. For a button with a lamp in it, the sensor is the button and the actuator is the lamp.

An engine is a node that links objects. It can light a lamp on one panel when someone presses a button on another, for example. D&R's [white paper](http://www.mambanet.org/MambaNet%20-%20Whitepaper%20-%20IBC2008.pdf) has more about the ideas behind the protocol.

## Installation

```sh
go get github.com/oszuidwest/mambanet-go
```

It needs Go 1.26 or later and only uses the standard library. The package name is `mambanet`.

## Links

| Link | Open a connection | Systems |
| --- | --- | --- |
| UDP | `Dial(ctx, host, LocalPort)` | Linux, macOS, Windows |
| TCP | `DialTCP(ctx, host)` | Linux, macOS, Windows |
| Unix stream | `DialUnix(ctx, path)` | Systems with Unix sockets |
| Ethernet, type `0x8820` | `OpenEthernet("eth0")` | Linux with packet socket permission |
| Other full duplex byte stream | `NewStream(rw)` | Any, if closing `rw` interrupts its reads and writes |

TCP and UDP use port 34848 unless `host` includes another one. The last argument of `Dial` is the local UDP port, and each program on a computer needs its own. MambaNet can also run over CAN and RS-232, but this package doesn't support those.

For a D&R Axum console, use UDP with a fixed local port. A lost TCP connection can crash its gateway, and so can a program that uses a new port every time. Read [Connecting to an Axum](docs/axum.md) before you connect to one, because it may be on air.

To read captured messages without a connection, use `ParseMessage` or a `Decoder`.

## A node with a button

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

Give each node its own permanent `Identity`. D&R assigns the manufacturer numbers. The `0x7fff` here is only an example.

`Run` asks for an address every six seconds until the node gets one. Once the node has an address, it announces itself every 30 seconds and answers requests as they arrive. `Run` closes the connection when `ctx` ends or the link fails. To reconnect, open a new connection and call `Run` on that. A request that failed because of this may already have been carried out, and events aren't sent again.

Other nodes can change how often a sensor is reported. At a slower rate only the latest value is sent, so a release could replace a press. That's why the button has `Event: true`, which sends every change immediately unless reports are turned off. `GetSensor` returns an error for an event, and for a sensor that has no reading yet.

## An engine

The engine runs on a separate connection `c` and sends the state of the button to a lamp on another node. The first custom object of that node has a `State` actuator of one byte.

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

A node sends its sensor changes to its default engine, or to everyone as long as it has none. The engine checks the sender's identity and looks up the lamp's current address, because an address can change.

`Nodes` lists the nodes that have announced themselves on this connection. The `Ping` before `Run` asks all nodes to do that right away. An engine announces itself every second and is removed after four seconds without an announcement. Any other node is removed after 110 seconds. Set `OnNodeChange` on the connection to hear when nodes come and go.

Callbacks can make requests. They run one at a time, in order, so a slow one holds up the others. If the queue of 4096 callbacks fills up, `Run` returns an error.

A running node can read the sensors and actuators of other nodes, set their actuators, and change their reporting frequency and default engine. Such a request is sent up to 15 times, one second apart, until there is a reply. Use a context with a deadline if that takes too long. When a reply gets lost, the other node can carry out the same command twice.

If a node starts another `SetActuator` for the same object while an earlier one is still waiting, the earlier one returns `ErrReplaced`. `SetFrequency` works the same way.

You can give `Run` more than one node. Messages between those nodes stay inside the program, except broadcasts, which also go out on the link.

## Running your own network

Every network needs one address server, which gives the nodes their addresses. A router passes messages between links. This program runs both and connects UDP clients to the address server through a pipe. Replace `192.0.2.10` with the address of your own network interface.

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

`router.Serve` accepts TCP and Unix socket clients, and `router.Bridge` adds any other link, such as an Ethernet interface. The links must not form a loop, because MambaNet has no hop count.

The router learns from the announcements which link leads to which node. Broadcasts and messages for unknown nodes go to all other links. It accepts up to 1024 links and clients, and drops a link that is 4096 messages behind or a client that has been silent for 110 seconds.

The address server gives out the first free address, starting at 1, and addresses never expire. `AddressServer.Store` keeps them across restarts, including those of offline nodes. If the store returns an error, `Run` stops.

When it starts, the server asks all nodes which addresses they have. Without a store it gives out no new addresses until five seconds after it first hears a node. If it still misses a reply, two nodes can have the same address for a while, and both act on a command for it.

The server, the router and each connection have an address table for up to 4096 nodes. New nodes aren't added while a table is full. Messages aren't authenticated, so use a network you trust.

## Testing

The tests compare messages and numbers with those of libmbn 1.10, D&R's own library. We also tried these setups by hand:

- a node from this package against D&R's gateway, address server, learner and engine, over UDP, TCP and a Unix socket
- nodes built on libmbn against the router, address server and engine from this package, over UDP, TCP, a Unix socket and raw Ethernet

All of that ran on one computer.

## License

[GPL-2.0-only](LICENSE). Based on libmbn and the Axum programs, copyright 2009 D&R Electronica Weesp B.V. This is an independent implementation. MambaNet and Axum are names of D&R.
