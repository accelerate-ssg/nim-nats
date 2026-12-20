## JetStream key-value buckets.
##
## All writes are published here rather than through nats.c's kvStore_Put, _Update
## and _Delete: those pass no place for the JetStream error code (kv.c:765,
## kv.c:937) and so cannot tell a lost compare-and-swap from any other error. The
## subject they would build is `$KV.<bucket>.<key>`, except for JetStream domains
## and mirrored buckets, which this module does not support.
##
## Nor is kvStore_PurgeDeletes used, see `purgeDeletes`.
import std/[options, os, times]
import raw, errors, jetstream

type
  KvConfig* = object
    bucket*: string
    description*: string
    history* = 1                ## revisions kept per key, at most 64. More than 1 can make a watch's marker early.
    replicas* = 1
    maxValueSize*: int          ## bytes; 0 for no limit
    maxBytes*: int64            ## whole bucket; 0 for no limit
    ttlMs*: int64               ## values expire after this; 0 for never
    storage*: Storage
  Entry* = object
    key*, value*: string
    revision*: uint64
    deleted*: bool              ## a delete marker; `value` is empty
    timeNs*: int64              ## when the server stored it, nanoseconds since 1970
  KeyValue* = object
    ## Owns a bucket handle. Cannot be copied. Safe to use from several threads.
    kv: ptr kvStore
    js: JetStream
  WatchEventKind* = enum
    weEntry                     ## a value or a delete marker
    weInitDone                  ## the marker: initial values sent. Not proof of being current, see `readCurrent`
    weTimeout                   ## nothing within the time given
  WatchEvent* = object
    kind*: WatchEventKind
    entry*: Entry
  Watch* = object
    ## Owns a watch. Cannot be copied. One thread should read it.
    w: ptr kvWatcher
    js: JetStream
    bucket, pattern: string
    marker: bool
    last: uint64

proc close*(k: var KeyValue) =
  ## Also happens when `k` goes out of scope.
  let p = k.kv
  k.kv = nil
  if p != nil: kvStore_Destroy(p)
  k.js.close()
proc `=destroy`*(k: KeyValue) =
  if k.kv != nil: kvStore_Destroy(k.kv)
  `=destroy`(k.js)
proc `=wasMoved`*(k: var KeyValue) {.inline.} =
  k.kv = nil
  `=wasMoved`(k.js)
proc `=copy`*(a: var KeyValue, b: KeyValue) {.error: "a KeyValue has one owner".}
proc `=dup`*(k: KeyValue): KeyValue {.error: "a KeyValue has one owner".}

proc close*(w: var Watch) =
  ## Also happens when `w` goes out of scope.
  let p = w.w
  w.w = nil
  if p != nil: kvWatcher_Destroy(p)
  w.js.close()
proc `=destroy`*(w: Watch) =
  if w.w != nil: kvWatcher_Destroy(w.w)
  `=destroy`(w.js)
  `=destroy`(w.bucket)
  `=destroy`(w.pattern)
proc `=wasMoved`*(w: var Watch) {.inline.} =
  w.w = nil
  `=wasMoved`(w.js)
  `=wasMoved`(w.bucket)
  `=wasMoved`(w.pattern)
proc `=copy`*(a: var Watch, b: Watch) {.error: "a Watch has one owner".}
proc `=dup`*(w: Watch): Watch {.error: "a Watch has one owner".}

const api = ["$JS.API."]

proc handle(k: KeyValue): ptr kvStore =
  if k.kv == nil: fail(NATS_ILLEGAL_STATE, "the bucket handle is closed")
  k.kv
proc bucket*(k: KeyValue): string = $kvStore_Bucket(k.handle)
proc subject(k: KeyValue, key: string): string = "$KV." & k.bucket & "." & key

proc createKeyValue*(j: JetStream, cfg: KvConfig): KeyValue =
  ## Create the bucket. Fine if it exists with the same configuration.
  checkBucket(cfg.bucket)
  if cfg.history notin 1..64: invalid("history must be 1 to 64")
  var c: kvConfig
  check kvConfig_Init(addr c), "bucket options"
  c.bucket = cstring(cfg.bucket)
  c.description = orNil(cfg.description)
  c.history = uint8(cfg.history)
  c.replicas = cfg.replicas.clen
  c.maxValueSize = cfg.maxValueSize.clen
  c.maxBytes = cfg.maxBytes
  c.ttl = toNs(cfg.ttlMs)
  c.storage = toC(cfg.storage)
  result.js = j.again
  check js_CreateKeyValue(addr result.kv, result.js.handle, addr c), "create bucket " & cfg.bucket, j.conn, api

proc keyValue*(j: JetStream, bucket: string): KeyValue =
  ## Open an existing bucket, or raise `NotFound`.
  checkBucket(bucket)
  var si: ptr jsStreamInfo
  var ec: JsErrCode
  let s = js_GetStreamInfo(addr si, j.handle, cstring("KV_" & bucket), nil, addr ec)
  if s != NATS_OK: fail(s, "bucket " & bucket, ec, j.conn, api)
  let mirrored = si.config.mirror != nil
  jsStreamInfo_Destroy(si)
  if mirrored: invalid("bucket " & bucket & " is a mirror, which natsc does not support")
  result.js = j.again
  check js_KeyValue(addr result.kv, result.js.handle, cstring(bucket)), "bucket " & bucket, j.conn, api

proc deleteKeyValue*(j: JetStream, bucket: string) =
  ## Delete the bucket and everything in it.
  checkBucket(bucket)
  check js_DeleteKeyValue(j.handle, cstring(bucket)), "delete bucket " & bucket, j.conn, api

# ---- reading

proc toEntry(e: ptr kvEntry): Entry =
  let op = kvEntry_Operation(e)
  Entry(key: $kvEntry_Key(e), value: copyBytes(kvEntry_Value(e), kvEntry_ValueLen(e)),
        revision: kvEntry_Revision(e), deleted: op == kvOp_Delete or op == kvOp_Purge,
        timeNs: kvEntry_Created(e))

proc get*(k: KeyValue, key: string): Entry =
  ## The key's value, or `NotFound` if it has none. Any replica may answer, so this
  ## keeps working when quorum is lost but can be a moment behind a write just made.
  checkKey(key)
  var e: ptr kvEntry
  check kvStore_Get(addr e, k.handle, cstring(key)), "get " & key, k.js.conn, api
  defer: kvEntry_Destroy(e)
  toEntry(e)

proc latest*(k: KeyValue, key: string): Option[Entry] =
  ## The key's newest revision as its leader has it, delete markers included
  ## (kvStore_Get hides those, kv.c). None if the key was never written.
  checkKey(key)
  let m = k.js.lastMsg("KV_" & k.bucket, k.subject(key))
  if m == nil: return none(Entry)
  defer: natsMsg_Destroy(m)
  let gone = m.header("KV-Operation") in ["DEL", "PURGE"] or
             m.header("Nats-Marker-Reason") in ["MaxAge", "Purge", "Remove"]
  some(Entry(key: key, value: copyBytes(natsMsg_GetData(m), natsMsg_GetDataLength(m)),
             revision: natsMsg_GetSequence(m), deleted: gone, timeNs: natsMsg_GetTime(m)))

proc lastRevision(j: JetStream, bucket, pattern: string): uint64 =
  let m = j.lastMsg("KV_" & bucket, "$KV." & bucket & "." & pattern)
  if m == nil: return 0
  defer: natsMsg_Destroy(m)
  natsMsg_GetSequence(m)

proc lastRevision*(k: KeyValue, pattern = ">"): uint64 =
  ## Newest revision among the matching keys, from the leader. 0 if there is none.
  checkPattern(pattern)
  k.js.lastRevision(k.bucket, pattern)

# ---- writing

proc put*(k: KeyValue, key: string, value: openArray[char]): uint64 {.discardable.} =
  ## Set the key whatever it holds. Returns the new revision.
  checkKey(key)
  k.js.publish(k.subject(key), value).sequence

proc compareAndSwap*(k: KeyValue, key: string, value: openArray[char], last: uint64): uint64 {.discardable.} =
  ## Set the key if `last` is still its newest revision; 0 means it was never
  ## written. Raises `StaleRevision` if not.
  ##
  ## Any other error leaves the outcome open: the write may be applied later, and
  ## until then every read shows the old value. Use `compareAndSwapSettled` unless
  ## the caller deals with that.
  checkKey(key)
  k.js.publish(k.subject(key), value, PublishOptions(expectLastSubjectSeq: some(last))).sequence

proc create*(k: KeyValue, key: string, value: openArray[char]): uint64 {.discardable.} =
  ## Set the key if it has no value, or raise `KeyExists`. A deleted key has none.
  var last = 0'u64
  for attempt in 1..10:
    try: return k.compareAndSwap(key, value, last)
    except StaleRevision: discard
    let now = k.latest(key)
    if now.isNone: last = 0     # its marker has just been purged
    elif now.get.deleted: last = now.get.revision
    else: break
  let e = newException(KeyExists, "create " & key & ": the key has a value")
  e.status = NATS_ERR
  e.jsErr = JSStreamWrongLastSequenceErr
  raise e

proc publishMarker(k: KeyValue, key: string, last: Option[uint64], purge: bool): uint64 =
  checkKey(key)
  var o = PublishOptions(expectLastSubjectSeq: last, headers: @[("KV-Operation", if purge: "PURGE" else: "DEL")])
  if purge: o.headers.add ("Nats-Rollup", "sub")
  k.js.publish(k.subject(key), "", o).sequence

proc delete*(k: KeyValue, key: string): uint64 {.discardable.} =
  ## Put a delete marker on the key. Watches deliver it. Returns its revision.
  k.publishMarker(key, none(uint64), purge = false)

proc delete*(k: KeyValue, key: string, last: uint64): uint64 {.discardable.} =
  ## The same, if `last` is still the key's newest revision. As for
  ## `compareAndSwap`, an error other than `StaleRevision` leaves the outcome open.
  k.publishMarker(key, some(last), purge = false)

proc purge*(k: KeyValue, key: string): uint64 {.discardable.} =
  ## Like `delete`, and drops the key's older revisions. The marker stays.
  k.publishMarker(key, none(uint64), purge = true)

template settle(k: KeyValue, key: string, timeoutMs: int, retrying: bool, write, ours: untyped): uint64 =
  ## Repeat a conditional write until it is certain what became of it.
  let until = deadline(timeoutMs)
  var unsure = retrying
  var rev = 0'u64
  while rev == 0:
    var err: ref NatsError
    try:
      rev = write
    except StaleRevision as e:
      if not unsure: raise
      # The key has moved. Perhaps it was an earlier attempt of ours.
      try:
        let now {.inject.} = k.latest(key)
        if now.isSome and ours: rev = now.get.revision
        else: raise e
      except RequestTimeout as t: err = t
      except NoResponders as t: err = t
    except RequestTimeout as e: unsure = true; err = e
    except UndecidedWrite as e: unsure = true; err = e
    except NoResponders as e:
      if e.jsErr == JSClusterNotAvailErr: unsure = true
      err = e
    except NatsError as e:
      # A connection lost while waiting for the answer says nothing about the write.
      if e.status == NATS_CONNECTION_DISCONNECTED or e.status == NATS_IO_ERROR or
         e.status == NATS_STALE_CONNECTION: unsure = true; err = e
      else: raise
    if rev == 0:
      if until.passed:
        if not unsure: raise err
        let e = newException(UndecidedWrite, "write to " & key & " still undecided after " & $timeoutMs & " ms: " & err.msg)
        e.status = err.status
        e.jsErr = err.jsErr
        raise e
      sleep 50
  rev

proc compareAndSwapSettled*(k: KeyValue, key: string, value: string, last: uint64,
                            timeoutMs = 30_000, retrying = false): uint64 {.discardable.} =
  ## Compare-and-swap that finds out what happened when an attempt got no answer.
  ## It repeats the same write until the server's reply is definite. If that is
  ## "stale", it checks whether the value there is this one and then returns its
  ## revision; if not, `StaleRevision`.
  ##
  ## - `value` must be unique to this attempt, for example carry a build id.
  ## - Pass `retrying = true` when an earlier call with the same arguments may have
  ##   got through, as after a restart.
  ## - Raises `UndecidedWrite` if the time runs out first. The write may still be
  ##   applied, so call again with `retrying = true` before writing anything else.
  settle(k, key, timeoutMs, retrying, k.compareAndSwap(key, value, last),
    not now.get.deleted and now.get.value == value and now.get.revision > last)

proc deleteSettled*(k: KeyValue, key: string, last: uint64, timeoutMs = 30_000, retrying = false): uint64 {.discardable.} =
  ## `delete` with an expected revision, settled like `compareAndSwapSettled`.
  settle(k, key, timeoutMs, retrying, k.delete(key, last),
    now.get.deleted and now.get.revision > last)

# ---- watching

proc openWatch(k: KeyValue, pattern: string, heartbeatMs: int, metaOnly = false): Watch =
  checkPattern(pattern)
  var o: kvWatchOptions
  check kvWatchOptions_Init(addr o), "watch options"
  o.heartbeat = toNs(heartbeatMs)
  o.metaOnly = metaOnly
  result = Watch(js: k.js.again, bucket: k.bucket, pattern: pattern)
  check kvStore_Watch(addr result.w, k.handle, cstring(pattern), addr o), "watch " & pattern, k.js.conn, api

proc watch*(k: KeyValue, pattern = ">", heartbeatMs = 1000): Watch =
  ## Watch one key, a pattern such as `ref.*.production`, or everything. Delivers
  ## the newest value of every matching key, delete markers included, then the
  ## marker, then every change. It carries on by itself after a lost server.
  ##
  ## `heartbeatMs` is how often an idle stream shows life, which is how a watch
  ## notices that its server is gone. nats.c uses 5 seconds and then needs up to 20
  ## to carry on, without any sign on the connection if that is to another server.
  k.openWatch(pattern, heartbeatMs)

proc next*(w: var Watch, timeoutMs: int): WatchEvent =
  ## The next event. A lost connection shows as `weTimeout`, not as an error.
  if w.w == nil: fail(NATS_ILLEGAL_STATE, "the watch is closed")
  var e: ptr kvEntry
  let s = kvWatcher_Next(addr e, w.w, max(1, timeoutMs))
  if s == NATS_TIMEOUT: return WatchEvent(kind: weTimeout)
  check s, "watch " & w.pattern
  if e == nil:
    w.marker = true
    return WatchEvent(kind: weInitDone)
  defer: kvEntry_Destroy(e)
  result = WatchEvent(kind: weEntry, entry: toEntry(e))
  w.last = result.entry.revision

proc readUntilCurrent(w: var Watch, timeoutMs: int, each: proc(e: Entry)) =
  let until = deadline(timeoutMs)
  var target = 0'u64
  var asked = false             # whether target is the leader's answer
  while not asked or not w.marker or w.last < target:
    if not asked:
      try:
        target = w.js.lastRevision(w.bucket, w.pattern)
        asked = true
        continue
      except RequestTimeout, NoResponders:   # no leader for the moment
        if until.passed: raise
    let e = w.next(int(min(until.left, if asked: 1000 else: 50)))
    case e.kind
    of weEntry: each(e.entry)
    of weInitDone: discard
    of weTimeout:
      if until.passed:
        fail(NATS_TIMEOUT, "watch " & w.pattern & " not current: at revision " & $w.last & " of " & $target)
      # The revision aimed for may have expired or been purged meanwhile.
      asked = false

proc readCurrent*(w: var Watch, timeoutMs = 10_000): seq[Entry] =
  ## Read until the watch is current, and return the entries in revision order; a
  ## later entry for a key replaces an earlier one. Call it right after `watch`,
  ## then go on with `next`.
  ##
  ## The marker alone does not prove that. It comes after a number of messages
  ## (kv.c:1188), so a replica that is still catching up gives an old snapshot, and
  ## a reset half way on a bucket with history an incomplete one. So this also
  ## reads up to the newest revision the stream's leader reports.
  ##
  ## A purge leaves no message, so this cannot tell that a server which was away
  ## missed one: see the age in `purgeDeletes`.
  ##
  ## Raises `RequestTimeout` if that takes too long. Then close the watch, throw
  ## the entries away and open a new one.
  var all: seq[Entry]
  w.readUntilCurrent(timeoutMs, proc(e: Entry) = all.add e)
  all

# ---- old delete markers

proc oldMarkers*(k: KeyValue, olderThanMs: int64, timeoutMs = 60_000): seq[Entry] =
  ## For `purgeDeletes`: the keys whose newest revision is a marker of that age.
  let t = getTime()
  let now = t.toUnix * 1_000_000_000 + t.nanosecond
  var found: seq[Entry]
  var w = k.openWatch(">", 1000, metaOnly = true)
  w.readUntilCurrent(timeoutMs, proc(e: Entry) =
    # no time known counts as new
    if e.deleted and e.timeNs > 0 and (now - e.timeNs) div 1_000_000 >= olderThanMs: found.add e)
  found

proc purgeMarker*(k: KeyValue, marker: Entry): bool =
  ## For `purgeDeletes`: remove this marker and what is older on its key. Whether it was there.
  k.js.purgeSubject("KV_" & k.bucket, k.subject(marker.key), before = marker.revision + 1) > 0

proc purgeDeletes*(k: KeyValue, olderThanMs: int64, timeoutMs = 60_000): int {.discardable.} =
  ## Remove the delete markers (of `delete` and `purge`) that the server stored
  ## `olderThanMs` ago or earlier, by this machine's clock. Returns how many were
  ## removed. The key is then as if it had never been written.
  ##
  ## A value is never removed: each key is purged on the server only up to the
  ## marker's revision, and a value written meanwhile has a higher one. Other
  ## programs may write and watch at the same time.
  ##
  ## If it raises, some markers may be gone already; call it again. `timeoutMs` is
  ## for all of it.
  ##
  ## The age has to be longer than any follower, or server of the cluster, can be
  ## away: whoever missed the marker never hears of the deletion, and such a server
  ## can show the old value again for a moment, also through `readCurrent`.
  ##
  ## Not kvStore_PurgeDeletes: it never frees the entries that are not markers
  ## (kv.c:998), and it purges the key whatever that holds by then (kv.c:1036).
  if olderThanMs < 0: invalid("the age of delete markers must not be negative")
  let until = deadline(timeoutMs)
  for m in k.oldMarkers(olderThanMs, timeoutMs):
    if until.passed: fail(NATS_TIMEOUT, "purge delete markers, " & $result & " removed")
    if k.purgeMarker(m): inc result
