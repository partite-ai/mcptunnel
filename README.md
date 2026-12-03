# mcptunnel

An MCP server behind a firewall can serve a Partite mesh without opening a port.
The relay connects out to mesh and pulls work down that connection.

Mesh queues each tool call. If the relay is offline the call waits, and the agent
run resumes when the answer arrives.

The protocol is written up in
[`mcp_tunnel_protocol.md`](https://github.com/partite-ai/mesh/blob/main/mcp_tunnel_protocol.md)
in the mesh repository.

## Install

With Homebrew, on macOS or Linux:

```sh
brew install partite-ai/tap/mcp-relay
```

On Windows, download `partite-mcp-relay-windows-amd64.zip` or
`partite-mcp-relay-windows-arm64.zip` from the
[latest release](https://github.com/partite-ai/mcptunnel/releases/latest). Each
release also has archives for macOS and Linux.

To build it with Go 1.26 or later:

```sh
go install github.com/partite-ai/mcptunnel/cmd/partite-mcp-relay@latest
```

A Go program that serves its own MCP server uses the packages instead:

```sh
go get github.com/partite-ai/mcptunnel
```

## What is here

| Package | What it is |
|---|---|
| `protocol` | the tunnel protocol: sessions, polling, leases, responses |
| `relay` | serving a tunnel's calls from an MCP server |
| `.` | an `mcp.Transport`, for a Go program serving its own `mcp.Server` |
| `cmd/partite-mcp-relay` | the relay binary |

## The relay

The relay works with any language. Your application serves MCP with the SDK for
that language, and the relay runs next to it. A Go application can skip the relay
— see the last section.

You configure a credential. It resolves to one connection and one subscription.

```
export PARTITE_RELAY_TOKEN=prt_tk_...

# Launch a server as a child process and speak stdio to it.
partite-mcp-relay -- python my_server.py

# Or forward to an MCP route your application already serves.
partite-mcp-relay -forward http://127.0.0.1:3000/mcp
```

Without a mesh URL the relay uses the Partite cloud endpoint. For a self-hosted
mesh, pass `-mesh` or set `PARTITE_MESH_URL`.

### More than one attachment

An attachment is one credential and the server it fronts. One relay can run
several, and each reconnects on its own. Use a config file for more than one:

```yaml
# Set mesh.url for a self-hosted mesh. Leave it out to use the cloud endpoint.
defaults:
  pool: 16

attachments:
  - credential: ${PARTITE_RELAY_TOKEN}
    forward:
      url: http://127.0.0.1:8080/mcp
      headers:
        X-Partite-Relay-Secret: ${RELAY_SHARED_SECRET}

  - credential: ${PARTITE_RELAY_TOKEN_2}
    spawn:
      command: python
      args: [my_server.py]
      pool: 8
      passEnv: [PYTHONPATH]
      env:
        PYTHONUNBUFFERED: "1"
```

`${VAR}` reads from the environment, so credentials stay out of the file. An
unset variable is an error.

### Targets

**forward** sends each call to an MCP endpoint over HTTP. Use it when your
application already runs an HTTP server: mount MCP as another route, and the
relay reaches it over loopback.

Protect that route. The relay's requests arrive on loopback, everything else
through your ingress, and the relay sends a shared secret you configure. Check
both in middleware. Nothing arriving through the tunnel can set those headers.

**spawn** launches an MCP server as a child process and speaks stdio to it.
Neither the child nor the relay listens on a port.

### The environment of a spawned server

A spawned child does not inherit the relay's environment. It gets `PATH`,
`HOME`, the temporary directory, the locale, and the Windows equivalents.
`passEnv` adds a variable from the relay's environment; `env` sets a fixed value.

### How many at once

`pool` sets how many workers the relay runs. Each holds one connection to your
server and serves one call at a time, so `pool` is also how many calls run at
once. The relay takes a call from mesh only when a worker is free.

Any worker serves any call, and nothing is kept between calls.

If your server keeps state per conversation, set `stateful: true`. The relay then
keeps one connection per conversation and runs that conversation's calls one at a
time; `pool` no longer applies. Two things the protocol will not enforce for you:

- Run one relay for the subscription. Relays compete for messages, so two of them
  serving one conversation means two connections with different state.
- Set `idleTimeout` longer than a conversation lasts. Nothing announces the end
  of a conversation, so `idleTimeout` is what closes the connection. The next
  call gets a fresh one.

### When a call takes too long

`callTimeout` bounds one tool call. Mesh renews the lease while the relay works,
so without it a tool that never returns holds its worker for good. At the bound
the caller gets an error and the connection is replaced.

A tool can also run twice. If the relay is cut off mid-call, mesh gives the call
to another relay. Make tools that must not run twice idempotent.

### Deployment

Run the relay next to the application: on a workstation, or as a sidecar
container sharing the pod's network namespace. Same shape as `cloud-sql-proxy`.

`-health ADDR` serves `/healthz` and `/readyz` on the relay. `/readyz` is ready
while every attachment holds a session.

On `SIGTERM` the relay stops taking work, finishes what it holds, hands back the
rest, and disconnects.

### When mesh cannot see a tool

```
# What the relay would declare, without contacting mesh.
partite-mcp-relay inventory -- python my_server.py

# Connect once, report what mesh accepted, and exit.
partite-mcp-relay check -forward http://127.0.0.1:3000/mcp
```

## In-process, for Go

A Go application can serve its own `mcp.Server` over a tunnel, with no relay
process and no port:

```go
server := mcp.NewServer(&mcp.Implementation{Name: "my-app", Version: "1"}, nil)
mcp.AddTool(server, &mcp.Tool{Name: "search", Description: "Search"}, handleSearch)

tunnel := protocol.NewClient("", os.Getenv("PARTITE_RELAY_TOKEN"))
defer tunnel.Close(context.Background())

if err := server.Run(ctx, mcptunnel.NewTransport(tunnel)); err != nil {
    log.Fatal(err)
}
```

`NewTransport` is an ordinary `mcp.Transport`. It lists the server's tools,
declares them to mesh, and passes down the queued calls. `WithMaxConcurrent` sets
how many run at once; the default is eight.

Use the `relay` package for a server this program does not host.

## License

[Apache License 2.0](LICENSE.md)
