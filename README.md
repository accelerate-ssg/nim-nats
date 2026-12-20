# natsc

NATS for Nim on the official C client, [nats.c](https://github.com/nats-io/nats.c) 3.15.0: core
NATS, JetStream key-value buckets and object stores, over TLS with JWT or NKey credentials.

Every call blocks, and no Nim code runs on a nats.c thread. Made for `--threads:on --mm:orc`, Nim
2.4.4 or later. The package is called `natsc` because `nats` on Nimble is another project.

## Install

nats.c is built from source at a pinned commit. You need git, cmake, make, a C and a C++ compiler,
and the OpenSSL 3 headers (`libssl-dev` on Debian, `openssl@3` from Homebrew).

Working in this repository:

```
nimble natsclib          # builds nats.c into vendor/, where the compiler finds it
```

In a program that depends on the package, build nats.c into the program's own folder:

```
nimble install <path or URL of this repository>
sh "$(nimble path natsc)/natsc/build-natsc.sh" vendor/natsc
nim c --threads:on --mm:orc -d:natscPrefix=$PWD/vendor/natsc app.nim
```

| Flag | Meaning |
|---|---|
| `-d:natscPrefix=DIR` | Where `build-natsc.sh` put nats.c. Default: `vendor/natsc-<os>-<cpu>` in this repository |
| `-d:natscOpenssl=DIR` | OpenSSL's prefix. Default: Homebrew's `openssl@3` on macOS, the system's elsewhere. For `build-natsc.sh` itself, set `OPENSSL_PREFIX` |

nats.c is linked statically, OpenSSL dynamically. A Debian trixie runtime image needs `libssl3t64`,
and `ca-certificates` if the servers' certificates come from a public CA.

## Use

```nim
import natsc, std/options

let nc = connect(ConnectOptions(
  servers: @["nats://n1:4222", "nats://n2:4222", "nats://n3:4222"],
  tls: TlsOptions(caFile: "/etc/nats/ca.pem"),
  credentials: Credentials(credsFile: "/etc/nats/builder.creds")))
let js = nc.jetStream(timeoutMs = 5000)
```

**Core NATS**

```nim
nc.publish("hint.example.com", "blob 2c26b46b")

let hints = nc.subscribe("hint.>")
let m = hints.next(timeoutMs = 1000)          # Option[Message]
if m.isSome: echo m.get.subject, " ", m.get.data

echo nc.request("status", "").data            # raises NoResponders if nobody listens
```

**JetStream publish**

```nim
let ack = js.publish("orders.new", "...", PublishOptions(msgId: "order-17"))
js.publish("orders.17", "...", PublishOptions(expectLastSubjectSeq: some(ack.sequence)))
```

**Key-value**

```nim
let kv = js.createKeyValue(KvConfig(bucket: "deploy", replicas: 3))   # or js.keyValue("deploy")

kv.create("ref.example.com.production", "build-1")                    # KeyExists if it has a value
let now = kv.latest("ref.example.com.production").get                 # from the leader
kv.compareAndSwapSettled(now.key, "build-2", now.revision)            # StaleRevision if it lost

var w = kv.watch("ref.>")
for e in w.readCurrent():                                             # everything, up to date
  echo e.key, (if e.deleted: " removed" else: " = " & e.value)
while true:
  let e = w.next(timeoutMs = 1000)                                    # then every change
  if e.kind == weEntry: echo e.entry.key

echo kv.purgeDeletes(olderThanMs = 30 * 24 * 3600 * 1000), " removed"  # a scheduled job: old delete markers
```

**Object Store**

```nim
let site = js.createObjectStore(ObjectStoreConfig(bucket: "site-example_com", replicas: 3))

if not site.exists("blob/2c26b46b"): site.putFile("blob/2c26b46b", "public/index.html")
site.getToFile("blob/2c26b46b", "/srv/www/index.html", waitForMs = 2000)

var r = site.openObject("blob/2c26b46b")                              # or chunk by chunk
var chunk: string
while r.read(chunk): discard                                          # use it only after the loop ends
```

## Rules for the caller

**Handles**

1. A handle (`Connection`, `JetStream`, `KeyValue`, `Watch` and so on) has one owner and closes
   itself when it goes out of scope. Copying one does not compile. Pass it as a parameter, or to
   threads as `ptr` to an object that outlives them.
2. `Connection`, `JetStream`, `KeyValue` and `ObjectStore` may be used by several threads at once. A
   `Subscription`, `Watch`, `ObjectReader` or `ObjectWriter` belongs to one thread.
3. Call `releaseThread()` last in every thread that used the package.
4. At the end, join the threads, let every handle go, then call `shutdownLibrary()`. Keep handles in
   a `proc`, not in module-level variables, or they are still open at that point.

**Writes to a key**

5. An error other than `StaleRevision` or `NotPermitted` does not mean the write did not happen. It
   can be applied later, and until then every read shows the old value. Use
   `compareAndSwapSettled` and `deleteSettled`, which find out.
6. The value has to be unique to the attempt, such as a build id. That is how an earlier attempt is
   recognised.
7. After `UndecidedWrite`, or after a restart in the middle of a write, repeat the same call with
   `retrying = true` before writing anything else to that key.

**Watches**

8. Use `readCurrent`, not the `weInitDone` marker, to decide that a watch is up to date. If it raises,
   throw the entries away and open a new watch.
9. Treat a key as removed when its delete marker arrives, not because it is missing. Within one watch,
   never apply a revision lower than one already applied. What a new watch delivers through
   `readCurrent` replaces what the program knew before, even where its revisions are lower: a bucket
   restored from a backup starts again at lower ones.
10. An open watch carries on by itself after a lost server, within about 10 seconds. Neither `next` nor
    `reconnects` shows that it is behind, so do not wait for a sign. Opening a watch can fail just after
    a server is lost: retry.

**Objects**

11. A failed `put` may have left nothing, a whole object, or a record without its content. Put it
    again until it succeeds. `exists` is true only when all chunks are there; `info` and `list` look
    at the record alone. Reading an object without its content raises `IncompleteObject`.
12. A failed `delete` should be repeated; `NotFound` then means it is done.
13. `get`, `info` and kv `get` may be answered by a replica that is a moment behind. Give `waitForMs`
    when reading something just announced. `latest` and `list` ask the leader. Reading an object that
    was replaced a moment ago can return the version before, or cost an extra second.

**Errors**

14. When a server is lost, expect up to about 12 seconds of `NoResponders` or `RequestTimeout` while a new
    leader is chosen. Opening a watch or an object can fail like this even while writes work,
    most often when the lost server led JetStream itself. Give `get`, `getToFile` and `openObject` a
    `waitForMs` of 15 seconds or more where that matters.
15. A missing permission shows only after the timeout, as `NotPermitted`. The server does not answer
    such a request, so the cause is taken from the connection's last error. If another thread's error
    came in between, it stays a `RequestTimeout`.

**Old delete markers**

16. Give `purgeDeletes` an age longer than any follower, or any server of the cluster, can be away, and
    than any program may still repeat an unsettled write. The age counts from the time the server stored
    the marker to this machine's clock, so that clock has to be right. A server that comes back without
    having seen the marker can show the old value again, also through `readCurrent`. A follower that was
    away longer gets no marker: that the key is missing is then all that is left of the deletion, and
    rule 9 does not help it.
17. To a purged key applies what applies to one never written: `latest` finds nothing, `create` and a
    compare-and-swap from 0 work, the marker's revision is stale. If `purgeDeletes` raises, call it
    again. It removes only markers and, with history, the older revisions beneath them.

## Errors

All derive from `NatsError`, which carries `status` (from nats.c) and `jsErr` (from the server).

| Type | When |
|---|---|
| `RequestTimeout` | no answer in time |
| `NoResponders` | nobody listens; for JetStream, no leader right now |
| `NotFound` | no such key, object or bucket |
| `StaleRevision` | a compare-and-swap lost |
| `KeyExists` | `create` found a value |
| `UndecidedWrite` | the write is neither confirmed nor refused |
| `CorruptObject` | content does not match its digest |
| `IncompleteObject` | recorded, but chunks are missing |
| `ObjectReplaced` | an `ObjectReader`'s version was replaced or deleted; `get` and `getToFile` go on with the new one |
| `NotPermitted` | the user may not publish or subscribe there |
| `ConnectFailed`, `ConnectionClosed` | no server accepted; closed for good |
| `InvalidName` | bad subject, key, bucket or object name |

## Defaults that differ from nats.c

| | natsc | nats.c |
|---|---|---|
| Reconnect attempts | for ever | 60 per server, then closed for good |
| Same authentication error twice | keeps trying (`giveUpOnAuthError`) | closed for good |
| Ping interval | 5 s | 2 minutes |
| Heartbeat of a watch | 1 s: carried on within 10 s of losing a server | 5 s: took up to 20 s |
| Background errors | silent, see `lastError` (`printAsyncErrors`) | printed to stderr |
| Unacknowledged chunks in a put | 64, waits for room as long as a request may take | waits 200 ms, then fails |

Server certificates and host names are always checked; there is no option to turn that off.
Credentials files are read again at every reconnect, so they can be replaced while running.

## Permissions

What a read-only user needs, for a bucket `B` and a store `S` (tested with exactly these):

```
subscribe  _INBOX.>
publish    $JS.API.STREAM.INFO.KV_B            $JS.API.STREAM.INFO.OBJ_S
           $JS.API.STREAM.MSG.GET.KV_B         $JS.API.STREAM.MSG.GET.OBJ_S
           $JS.API.DIRECT.GET.KV_B[.>]         $JS.API.DIRECT.GET.OBJ_S[.>]
           $JS.API.CONSUMER.CREATE.KV_B[.>]    $JS.API.CONSUMER.CREATE.OBJ_S[.>]
           $JS.API.CONSUMER.DELETE.KV_B.>      $JS.API.CONSUMER.DELETE.OBJ_S.>
           $JS.FC.>
```

A job that calls `purgeDeletes` needs, for the bucket, the same without `DIRECT.GET`, plus
`$JS.API.STREAM.PURGE.KV_B` (tested). It need not be allowed to write values, but that permission also
lets it empty the whole bucket.

`STREAM.MSG.GET` is what `latest`, `readCurrent` and `list` use to ask the leader. Writing needs
`$KV.B.>` and, for objects, `$O.S.>` and `$JS.API.STREAM.PURGE.OBJ_S` (from the source, not tested
as a restricted user).

## What is not covered

- JetStream domains and mirrored buckets. `keyValue` refuses a mirror.
- Streams and consumers in general, the micro services API, STAN.
- Per-key expiry, key history, links between objects, changing an object's description.
- Headers on core NATS messages, and reading headers.
- Asynchronous use. nats.c could call back, but on threads of its own.
- Windows, and musl (Alpine).

## Tests

```
./test.sh                      # on this machine
./test.sh --linux arm64        # with GCC in a Debian trixie container; also amd64
./test.sh t_kv t_watch         # some of them
./test.sh --no-cluster         # build everything, run only what needs no server or Docker
linux/run.sh clean             # remove the Linux containers afterwards
```

The first two start three JetStream servers in Docker, run everything and stop the servers. All of
it goes over TLS with JWT users; the keys are made on first use and stay in `tests/cluster/pki`.
Docker needs about 1.5 GB free: on a full disk the servers turn JetStream off.

| Test | What it covers |
|---|---|
| build | handles cannot be copied; a program outside the tree uses the installed package |
| `t_names` | name rules, unset handles |
| `t_core` | publish, subscribe, queue groups, request and reply, dropped messages, drain |
| `t_secure` | TLS and refusals, every kind of credentials, credentials changed while running, a read-only user |
| `t_kv` | every write and its typed failures, settled writes, publish expectations |
| `t_purge` | old and young delete markers, writers and lost servers meanwhile, memory |
| `t_objects` | sizes, files, pieces, list and delete, corrupt and hollow objects |
| `t_watch` | order, patterns, each server killed in turn, stale and early markers |
| `t_outage` | one and two servers down, what becomes of failed writes |
| `t_soak`, `t_soak_chaos` | 8 threads on shared handles for 2 minutes; 90 seconds with a server killed |


GitHub Actions runs all of it on Linux (amd64 and arm64) and `--no-cluster` on macOS (arm64 and
Intel), where the runners have no Docker.

## Licence

MIT, see `LICENSE`. nats.c is fetched at build time and linked statically, so a program built with this
package also contains nats.c, which is under the Apache License 2.0.
