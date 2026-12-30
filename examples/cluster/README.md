# Distributed cluster example

Starts two ReachCache `Node`s in one process with `StaticResolver`, serving a
group named `items` and demonstrating owner-only routing, one-hop forwarding,
access through non-owner nodes, `Set`/`Delete`, and per-node `Stats`.

```bash
go run ./examples/cluster
```

The example uses `AllowInsecure: true` for local development. Production nodes
must configure TLS and `AuthToken` (or explicitly opt into insecure mode).

To use etcd instead of static membership:

```go
discovery, err := reachcache.NewEtcdResolver(reachcache.EtcdResolverConfig{
    Endpoints: []string{"127.0.0.1:2379"},
    TLS: &reachcache.EtcdTLSConfig{
        CAFile:     "etcd-ca.pem",
        CertFile:   "etcd-client.crt",
        KeyFile:    "etcd-client.key",
        ServerName: "etcd.example.internal",
    },
    Username: "reachcache",
    Password: "secret",
})
if err != nil {
    return err
}
// Pass discovery as NodeConfig.Discovery.
```

The node registers itself on `Start` and deregisters on `Close`; each node
should own its own `Resolver` instance.
