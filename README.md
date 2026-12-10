# ember

**A Redis-compatible server in ~2,500 lines of readable, commented Go.**
It speaks the real Redis protocol, so `redis-cli`, `redis-benchmark` and ordinary client libraries work with it unchanged.

[![CI](https://github.com/yourname/ember/actions/workflows/ci.yml/badge.svg)](https://github.com/yourname/ember/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/go-1.22+-00ADD8)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

```
$ redis-cli -p 6380
127.0.0.1:6380> SET greeting "hello world" EX 60
OK
127.0.0.1:6380> GET greeting
"hello world"
127.0.0.1:6380> LPUSH tasks write test ship
(integer) 3
127.0.0.1:6380> LRANGE tasks 0 -1
1) "ship"
2) "test"
3) "write"
127.0.0.1:6380> INCR tasks
(error) WRONGTYPE Operation against a key holding the wrong kind of value
```

Redis is one of the most used databases in the world, and its core ideas fit in a weekend: a text protocol, one thread, a hash map, and a log file. ember builds those ideas from scratch, one small package per idea, so you can read the whole thing in an evening and see *why* Redis is designed the way it is.

> 📖 **Подробный разбор на русском:** [docs/ru/how-it-works.md](docs/ru/how-it-works.md)

## Features

- **RESP2 protocol**: multi-bulk commands from client libraries and inline commands from `telnet`/`nc`, plus pipelining
- **Strings, lists, hashes, sets**: 60+ commands, with Redis's error messages and edge cases (`WRONGTYPE`, overflow checks, negative indexes)
- **Key expiration** with both of Redis's strategies: *lazy* (on access) and *active* (a probabilistic background sweep)
- **AOF persistence** with `always` / `everysec` / `no` fsync policies, automatic recovery from a torn last write, and `BGREWRITEAOF` compaction
- **Pub/Sub** with channels and glob patterns (`SUBSCRIBE`, `PSUBSCRIBE`, `PUBLISH`)
- **Tests**: unit and integration tests that run under the race detector, including a 20-client stress test

## Quick start

```bash
git clone https://github.com/yourname/ember && cd ember
go run ./cmd/ember                  # listens on :6380, writes appendonly.aof
```

In another terminal:

```bash
redis-cli -p 6380 PING              # PONG
redis-benchmark -p 6380 -t set,get -q
```

Or with Docker:

```bash
docker build -t ember . && docker run -p 6380:6380 ember
```

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `:6380` | listen address (not 6379, so it does not clash with a real Redis) |
| `-appendonly` | `true` | log every write to an append-only file |
| `-aof` | `appendonly.aof` | path of that file |
| `-appendfsync` | `everysec` | `always`, `everysec` or `no` |

## Architecture

```mermaid
flowchart LR
    C1[redis-cli] -- RESP over TCP --> G1
    C2[your app] -- RESP over TCP --> G2
    subgraph ember
        G1[goroutine per connection<br/>parse · reply] --> L{{global lock<br/>= Redis's single thread}}
        G2[goroutine per connection<br/>parse · reply] --> L
        L --> DB[(keyspace<br/>map + TTL map)]
        L --> AOF[append-only file]
        CR[cron every 100 ms<br/>active expiration] --> L
        G1 -. PUBLISH .-> PS[pub/sub<br/>own lock]
    end
```

```
cmd/ember/          main: flags, signals, graceful shutdown
internal/resp/      the wire protocol: parsing commands, encoding replies
internal/server/    connections, command table, all command handlers, pub/sub
internal/store/     keyspace, TTLs, lazy + active expiration, list deque
internal/aof/       append-only file: append, fsync policies, load, rewrite
internal/glob/      the * ? [a-z] pattern matching used by KEYS and PSUBSCRIBE
```

## Interesting bits

A few design decisions that are easy to miss and that the code explains in comments:

- **One lock instead of one thread.** Every command runs while holding a single mutex, which gives exactly Redis's guarantee: commands never interleave. Parsing and network I/O still run in parallel goroutines outside the lock. ([server.go](internal/server/server.go))
- **Pipelining for free.** After a command, replies are flushed only if the client has nothing more buffered, so 1,000 pipelined commands produce one `write()` instead of 1,000. ([server.go](internal/server/server.go))
- **The AOF never stores relative time.** `SET k v EX 10` is logged as `SET k v PXAT <absolute ms>`. Otherwise replaying the file tomorrow would resurrect the key for another 10 seconds. ([commands.go](internal/server/commands.go))
- **Randomness is not replayed.** `SPOP` picks a random member, so replaying it would pop a *different* one. It is logged as `SREM key <what was actually popped>`, which is what Redis does too. ([types.go](internal/server/types.go))
- **Expiration is lazy *and* active.** Expired keys are deleted when touched; a background job also samples 20 keys with a TTL every 100 ms and repeats while more than 25% of them have expired, so keys nobody reads don't leak memory. ([db.go](internal/store/db.go))
- **Crash safety.** If the process dies mid-write, the AOF ends with half a command. On startup it is cut back to the last complete command; garbage in the *middle* of the file is reported as corruption instead. ([aof.go](internal/aof/aof.go))
- **O(1) LPUSH.** Lists are a ring-buffer deque, not a slice, because prepending to a slice is O(n) and `redis-benchmark` pushes 100,000 items into one list. ([deque.go](internal/store/deque.go))

## Benchmarks

`redis-benchmark`, 50 clients, 100,000 requests per test, AOF with `everysec` on both servers. Measured on a small 2-vCPU cloud VM against Redis 7.0.15, so treat them as a rough comparison, not a claim:

| Command | ember | Redis 7.0 |
|---|---:|---:|
| SET | 105k req/s | 116k req/s |
| GET | 133k req/s | 116k req/s |
| INCR | 134k req/s | 127k req/s |
| LPUSH | 155k req/s | 127k req/s |
| RPOP | 138k req/s | 121k req/s |
| HSET | 134k req/s | 131k req/s |
| SET, pipelined ×16 | 769k req/s | 1.09M req/s |
| GET, pipelined ×16 | 1.42M req/s | 1.87M req/s |

Without pipelining both servers mostly wait on network round trips, and ember spreads socket I/O over both cores with goroutines while Redis does I/O on one thread by default, so they come out roughly even. Pipelining removes the round trips and shows the real per-command cost: there Redis is about 1.3–1.4× faster. Redis also uses far less memory per key. Reproduce with `make bench`.

## Supported commands

| Group | Commands |
|---|---|
| Strings | `GET` `SET` (with `NX` `XX` `GET` `EX` `PX` `EXAT` `PXAT` `KEEPTTL`) `SETNX` `GETDEL` `MGET` `MSET` `INCR` `DECR` `INCRBY` `DECRBY` `APPEND` `STRLEN` |
| Lists | `LPUSH` `RPUSH` `LPOP` `RPOP` (with count) `LLEN` `LRANGE` `LINDEX` |
| Hashes | `HSET` `HGET` `HDEL` `HGETALL` `HEXISTS` `HLEN` `HKEYS` `HVALS` `HINCRBY` |
| Sets | `SADD` `SREM` `SMEMBERS` `SISMEMBER` `SCARD` `SPOP` |
| Keys | `DEL` `UNLINK` `EXISTS` `TYPE` `KEYS` `RENAME` `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `TTL` `PTTL` `PERSIST` |
| Pub/Sub | `PUBLISH` `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` |
| Server | `PING` `ECHO` `QUIT` `SELECT 0` `INFO` `DBSIZE` `FLUSHDB` `FLUSHALL` `BGREWRITEAOF` `CONFIG GET` `CLIENT` `COMMAND` |

## What is simplified compared to Redis

ember is for learning, not for production. Knowingly left out or simplified:

- **RESP2 only.** Clients that try RESP3 (`HELLO 3`) get an error and fall back to RESP2 automatically.
- **`BGREWRITEAOF` is not in the background.** Redis forks a child process and keeps serving; ember holds the lock while it writes the new file.
- **No output buffer limits.** A very slow pub/sub subscriber slows down the publisher.
- **One database, no auth, no transactions, no replication, no cluster, no sorted sets, no RDB snapshots.**
- **Memory**: plain Go maps and strings, no compact encodings such as listpack or intset.

## Ideas for contributions

Each of these is a self-contained, well-scoped piece of work. Good first issues:

- [ ] `MULTI` / `EXEC` / `DISCARD` transactions (the global lock makes this surprisingly small)
- [ ] Sorted sets: `ZADD`, `ZRANGE`, `ZSCORE` (a skip list is a fun data structure to write)
- [ ] `SCAN` with a cursor, the non-blocking alternative to `KEYS`
- [ ] Blocking `BLPOP` / `BRPOP`
- [ ] RESP3 and the `HELLO` command
- [ ] Automatic AOF rewrite when the file doubles in size
- [ ] `AUTH` with a password from a flag
- [ ] Write deadlines for slow pub/sub subscribers

## Development

```bash
make test     # go vet + all tests with the race detector
make run      # start the server on :6380
make bench    # redis-benchmark against a running server
```

## License

[MIT](LICENSE)
