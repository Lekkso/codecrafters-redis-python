# Redis From Scratch (Python)

A Redis-compatible in-memory database server written from scratch in Python, with no third-party dependencies.

Built while working through the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis) challenge. The goal is to understand how Redis works internally: TCP networking, an event-driven server, the RESP wire protocol, replication, and the data structures and semantics behind the commands.

It works with the standard `redis-cli`.

## Supported commands

| Area | Commands |
|---|---|
| Connection | `PING`, `ECHO` |
| Strings | `SET` (with `EX` / `PX`), `GET`, `INCR` |
| Lists | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP` (with optional count), `BLPOP` |
| Sorted sets | `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM` |
| Transactions | `MULTI`, `EXEC`, `DISCARD` |
| Optimistic locking | `WATCH`, `UNWATCH` |
| Replication | `INFO`, `REPLCONF`, `PSYNC`, `WAIT` |
| Persistence | `CONFIG GET`, `KEYS` (loads keys from an RDB file at startup) |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |

Startup flags: `--port`, `--replicaof "<host> <port>"`, `--dir`, `--dbfilename`.

Details worth knowing:

- **Expiry:** keys set with `EX` (seconds) or `PX` (milliseconds) expire lazily, checked when the key is read. `INCR` treats an expired key as missing.
- **`LRANGE`** supports negative indices, like Redis.
- **Sorted sets:** members are ordered by score, and members with equal scores by name. `ZRANGE` takes start and stop indices, including negative ones.
- **`BLPOP`** blocks the client until an element arrives or the timeout passes. A timeout of `0` waits forever. Waiting clients are served in FIFO order.
- **Transactions:** commands sent after `MULTI` are queued per connection and answered with `QUEUED`. `EXEC` runs them in order and returns all replies as one array. `DISCARD` throws the queue away.
- **Optimistic locking:** `WATCH` records the version of each watched key. If any of them is modified before `EXEC`, even if it is set back to its old value, `EXEC` aborts and returns a null array. Watches are cleared by `EXEC`, `DISCARD` and `UNWATCH`, and `WATCH` inside `MULTI` is rejected.
- **Replication:** start a server with `--replicaof` and it connects to the master, completes the handshake (`PING`, `REPLCONF`, `PSYNC`), receives the RDB snapshot, and then applies the stream of write commands the master propagates. The master forwards `SET`, `INCR`, `RPUSH`, `LPUSH`, `LPOP`, `ZADD` and `ZREM`. Replicas never reply to the master except for `REPLCONF GETACK`, and they count the bytes they process so offsets can be compared. `WAIT` asks replicas to acknowledge their offset and replies with how many caught up before the timeout.
- **RDB loading:** on startup the server reads the file at `--dir` / `--dbfilename` (a missing file means an empty database). String keys and values are loaded, including keys with second or millisecond expiry timestamps.
- **Pub/Sub:** a client with active subscriptions is in subscribed mode and may only run subscription commands and `PING` (which replies with `["pong", ""]`). `PUBLISH` pushes the message straight to every subscriber and returns how many received it.
- **Errors** are returned as proper RESP errors (wrong arity, non-integer values, `EXEC without MULTI`, etc.).

## How it works

The server is a single-threaded event loop built on Python's `selectors` module. There are no threads and no `asyncio`.

1. The listening socket and every client socket are non-blocking and registered with one selector. Each registration carries a callback (`on_new_client`, `on_client_data` or `on_master_data`).
2. `sel.select()` wakes up when a socket is readable, and the matching callback runs.
3. Each connection has its own input buffer. `parse_command` decodes one RESP array from the front of the buffer and reports how many bytes it used, or that the command is incomplete. `process_buffer` keeps running complete commands, so pipelined commands, commands split across reads and large values all work. Parsing reads by the length labels (`$3`), not by splitting on `\r\n`, so values containing line breaks are safe.
4. `dispatch` handles the commands that depend on per-connection state first (transactions, `WATCH`, subscriptions, `REPLCONF`, `PSYNC`, `WAIT`), then queues everything else if the client is inside a transaction, and otherwise passes the command to `execute`.
5. `execute` looks the command up in a dispatch table (`HANDLERS`) and returns an encoded RESP reply. A bad number where an integer is expected becomes a RESP error instead of a crash. Successful write commands on a master are propagated to every replica here.
6. Blocking commands never block the loop. `BLPOP` and `WAIT` register the client in a waiting list with an optional deadline. A later `RPUSH` / `LPUSH` (or a replica's `ACK`) completes the request, and the `select()` timeout is computed from the nearest deadline so timed-out requests get a reply on time.
7. Every write bumps a per-key version counter (`touch`). `WATCH` snapshots those versions, and `EXEC` compares them to decide whether to abort.
8. A replica registers its connection to the master with the selector as well, and runs the commands it receives through the same code path, without sending replies.
9. A client that disconnects is cleaned up in one place (`drop_client`): its buffer, transaction, watches, subscriptions, parked `BLPOP` and `WAIT` entries and replica registration are removed before the socket closes. Unexpected errors inside a callback are logged and do not take the server down.

Everything lives in memory in plain dicts. Strings are stored as `(value, expiry_deadline)` tuples lists as Python lists, and sorted sets as member-to-score dicts that are sorted when read.

## Running it

Requires Python (see `.python-version` and `pyproject.toml` for the version) and [`uv`](https://docs.astral.sh/uv/), which `your_program.sh` uses to run the project.

```bash
git clone https://github.com/Lekkso/codecrafters-redis-python.git
cd codecrafters-redis-python
./your_program.sh
```

On Windows, run the script from Git Bash or WSL, or start the server directly with `python app/main.py`.

The server listens on `localhost:6379` by default. In another terminal:

```bash
redis-cli
127.0.0.1:6379> SET greeting hello EX 10
OK
127.0.0.1:6379> RPUSH queue a b c
(integer) 3
127.0.0.1:6379> BLPOP queue 0
1) "queue"
2) "a"
127.0.0.1:6379> WATCH greeting
OK
127.0.0.1:6379> MULTI
OK
127.0.0.1:6379(TX)> INCR counter
QUEUED
127.0.0.1:6379(TX)> EXEC
1) (integer) 1
```

To try replication, start a second server as a replica:

```bash
./your_program.sh --port 6380 --replicaof "localhost 6379"
```

Writes sent to the master on 6379 then show up on the replica on 6380.

## Known limitations

This is a learning project, and these are the gaps I know about:

- **`sendall` on non-blocking sockets** is not handled for very large replies or clients that vanish mid-write.
- **`BLPOP` takes a single key.** Inside `MULTI` on an empty list, `EXEC` parks the client and also returns an error, where Redis returns a null array immediately. Elements handed to a waiting `BLPOP` client are not propagated to replicas.
- **No type checking between strings, lists and sorted sets.** There is no `WRONGTYPE` error, and each type lives in its own dict.
- **Sorted sets** are re-sorted on every `ZRANK` and `ZRANGE` (real Redis uses a skip list). `ZADD` options such as `NX` / `XX` and `ZRANGE ... WITHSCORES` are not supported.
- **Expiry is lazy only.** Expired keys that are never read again stay in memory, and expiry does not count as a modification for `WATCH`.
- **Empty lists are not removed** after their last element is popped.
- **Replication** supports full resynchronisation only, with an empty RDB snapshot. There is no partial resync after a replica reconnects.
- **RDB support is read-only.** Only string values are loaded, `KEYS` ignores its pattern and returns every key, and there is no `SAVE` or periodic snapshotting.
- **Pub/Sub** has no pattern subscriptions (`PSUBSCRIBE`).
- **Small gaps:**
  - `PING` ignores an argument outside subscribed mode.
  - `MULTI` inside `MULTI` resets the queue instead of returning an error.
  - `UNWATCH` inside `MULTI` runs immediately instead of being queued.
  - `LPOP key count` on a missing key returns an empty array instead of a null array, and negative counts are not rejected.
- **No persistence of new data.** Data written while the server runs is lost when it stops.

## Roadmap

CodeCrafters extensions, in the order the challenge lists them:

- [x] Base stages: `PING`, `ECHO`, `SET` / `GET`, expiry, concurrent clients
- [x] Lists
- [x] Transactions (`INCR`, `MULTI`, `EXEC`, `DISCARD`)
- [x] Optimistic locking (`WATCH`, `UNWATCH`)
- [x] Replication
- [x] RDB persistence
- [x] Pub/Sub
- [x] Sorted sets
- [ ] Authentication
- [ ] Streams

My own improvements:

- [x] Buffered request parsing (pipelining, large values)
- [ ] Tests (socket-level, with `pytest`)
- [ ] Split the code into modules

## What I'm learning

- TCP socket programming and non-blocking I/O
- Event loops and how a single thread can serve many clients
- Parsing a binary wire protocol (RESP) and a binary file format (RDB)
- Implementing blocking operations without blocking the server
- Time-based features like key expiry and command timeouts
- Optimistic concurrency control with per-key version counters
- Leader-follower replication: handshakes, command propagation and offsets

---

[CodeCrafters challenge](https://codecrafters.io/challenges/redis)