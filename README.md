# mcptunnel

A tunnel lets an MCP server behind a firewall serve a Partite mesh without
opening a port to the internet. The relay makes outbound connections to mesh and
pulls work down them. Nothing dials in.

Two things follow from that:

- **Outbound only.** You do not open a port, add an HTTP connector, or
  authenticate anything arriving from outside.
- **Queued, not dialled.** Mesh puts a tool call on a queue instead of sending
  it to a live connection. If the relay is offline the call waits: mesh suspends
  the agent run and resumes it when the answer arrives, rather than failing the
  call.

The protocol is written up in `mcp_tunnel_protocol.md` in the mesh repository.

## What is here

| Package | What it is |
|---|---|
| `.` | the tunnel protocol, and an `mcp.Transport` for serving an `mcp.Server` over it |
| `cmd/partite-mcp-relay` | the relay: a binary that fronts an MCP server |

## The relay

Use the relay for any language. Your application serves MCP with the official
SDK for that language, and the relay runs next to it. A Go application can skip
the relay and serve a tunnel itself — see the last section.

The only thing you configure is a credential. It resolves to one connection and
one subscription, so you never write a connection id or a subscription id
anywhere.

```
export PARTITE_RELAY_TOKEN=ptk_...

# Launch a server as a child process and speak stdio to it.
partite-mcp-relay -- python my_server.py

# Or forward to an MCP route your application already serves.
partite-mcp-relay -forward http://127.0.0.1:3000/mcp
```

If you leave the mesh URL unset, the relay uses the Partite cloud endpoint. For
a self-hosted mesh, pass `-mesh` or set `PARTITE_MESH_URL`.

### More than one attachment

An **attachment** is one credential plus the server it fronts. One relay can run
several of them at once, and each reconnects on its own without disturbing the
others. That is how one relay on a workstation fronts two applications, or one
relay on a bastion fronts several internal services.

Use a config file when you need more than one:

```yaml
# Set mesh.url for a self-hosted mesh. Leave it out to use the cloud endpoint.
defaults:
  pool: 16
  lease: 30s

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
```

`lease` is how long mesh holds a message for this relay before offering it to
another one. The relay renews it while a tool is still running, so the default
suits most servers.

Write `${VAR}` for anything secret and the relay reads it from the environment,
so credentials stay out of the file. If a variable you reference is unset, the
relay stops and names it rather than substituting an empty string. An empty
credential would otherwise fail much later as a 401, and a 401 does not tell you
that you forgot to export a variable.

### Targets

A target is how the relay reaches the server it fronts. There are two.

**forward** sends each message to an MCP endpoint over HTTP. Use this when your
application already runs an HTTP server: mount MCP as one more route on it, and
the relay reaches that route over loopback. You do not open a new port, and you
do not have to authenticate traffic from outside, because none of it arrives
from outside.

Do protect that route. The relay runs next to your application, so its requests
arrive on loopback while everything else arrives through your ingress. A few
lines of middleware can check both: that the request came from loopback, and
that it carries the shared secret you configured the relay to send. Headers you
configure always override anything mesh sends, so nobody can forge them through
the tunnel.

**spawn** launches an MCP server as a child process and speaks stdio to it, the
way any MCP client launches a local server. Neither the child nor the relay
listens on a port.

### How many instances

Both targets keep a pool of running instances, and `pool` sets how many.

One instance serves one message at a time, so `pool` is also how many messages
the relay serves at once. There is one setting rather than two, so the two
cannot contradict each other.

By default an instance is not tied to anything. Any free instance serves any
message, and no instance holds anything between messages, so nothing can leak
from one conversation into another. Instances are reused rather than retired, so
there is nothing to time out. This is the right default: an MCP server built to
the 2026-07-28 spec is stateless.

If the server you are fronting does keep state per conversation, set
`stateful: true` on the target. The relay then keeps one instance per
conversation, and sends every message from that conversation to it.

Two conditions come with that, and the protocol does enforce either:

- **Run exactly one relay for the subscription.** Relays on a subscription
  compete for messages. If two of them serve the same conversation, you get two
  instances holding two different versions of its state.
- **Set `idleTimeout` longer than a conversation lasts.** Nothing tells the
  relay that a conversation has ended, so `idleTimeout` is the only thing that
  ever reclaims one of these instances, and it applies to stateful targets only.
  Reaping an instance mid-conversation does not fail anything: the next message
  simply gets a fresh one, which has lost whatever the old one was holding.

One more thing to know: a tool can run twice. If your relay is cut off from mesh
while it is still working, mesh gives the same call to another relay, and the
tool runs a second time against live state. Running a single relay does not
prevent this. Make any tool that must not run twice idempotent itself.

### Deployment

On a workstation, run the relay next to the application. In Kubernetes, run it
as a sidecar container in the same pod, sharing the network namespace so
loopback reaches the application. It is the same shape as a service mesh proxy
or `cloud-sql-proxy`.

Pass `-health ADDR` to serve `/healthz` and `/readyz` for a probe. `/readyz`
reports ready only while every attachment is connected to mesh. This is a port
on the relay, not a new port on your application.

On `SIGTERM` the relay stops taking new work, finishes what it is already
serving, hands back anything it did not finish so another relay picks it up
straight away, and disconnects cleanly.

### When mesh cannot see a tool

```
# Print what the relay would declare, without contacting mesh. If your tool is
# missing here, the problem is in your server rather than in the wiring.
partite-mcp-relay inventory -- python my_server.py

# Connect once, report what mesh accepted, and exit.
partite-mcp-relay check -forward http://127.0.0.1:3000/mcp
```

## In-process, for Go

A Go application can serve its own `mcp.Server` over a tunnel directly. It does
not need a relay process and it does not listen on a port:

```go
server := mcp.NewServer(&mcp.Implementation{Name: "my-app", Version: "1"}, nil)
mcp.AddTool(server, &mcp.Tool{Name: "search", Description: "Search"}, handleSearch)

tunnelServer := &mcptunnel.Server{
    Client: &mcptunnel.Client{Token: os.Getenv("PARTITE_RELAY_TOKEN")},
    MCP:    server,
}
if err := tunnelServer.Run(ctx); err != nil {
    log.Fatal(err)
}
```

It lists its own tools each time it connects, so mesh learns them without
asking. That list is required: mesh turns away a relay that connects without
one. Instances are pooled exactly as the binary pools them, using the
`Stateful`, `Pool` and `IdleTimeout` fields on `Server`.