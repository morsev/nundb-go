# nundb-go

Zero-dependency, pure-Go client driver for [NunDB](https://github.com/mateusfreira/nun-db).

## Features
- **Zero external dependencies** (Go stdlib only, zero CGO)
- **Dual transport**: raw TCP (`:3014`, persistent connection) and HTTP (`:3013`, auto-detected from `http://` / `https://`)
- **Strict Read-Only mode** (`nundb.WithReadOnly(true)`) that rejects any mutating command locally before touching the network
- **Full core protocol**: `Auth`, `UseDB`, `CreateDB`, `Keys` (globbing), `Get`, `GetSafe`, `Set`, `SetSafe`, `Remove`, `Increment`, `Snapshot`, `ListDBs`, and real-time `Watch`
- **Context-aware timeouts** and command-injection sanitization

## Install

```bash
go get github.com/morsev/nundb-go
```

## Usage

```go
ctx := context.Background()

client, err := nundb.Dial(ctx, "127.0.0.1:3014",
    nundb.WithAuth("admin", "secret"),
    nundb.WithDatabase("app", "db-token"),
    nundb.WithReadOnly(true),
)
if err != nil {
    log.Fatal(err)
}
defer client.Close()

keys, _ := client.Keys(ctx, "users:*")
val, _ := client.Get(ctx, "users:1")
```
