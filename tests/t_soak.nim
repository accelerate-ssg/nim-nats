## The real handles shared by threads: a watch, key writers, object writers.
## SOAK_SECONDS (default 120); CHAOS=1 kills and revives a server on the way.
import std/atomics
import common
const Writers = 3
type Shared = object
  kv: KeyValue
  store: ObjectStore
  c: Connection
type Arg = tuple[s: ptr Shared, id: int]
let seconds = parseInt(getEnv("SOAK_SECONDS", "120"))
let chaos = getEnv("CHAOS") == "1"
var stop, stopWatch: Atomic[bool]
var kvOk, kvErr, objOk, objErr, reads, wrong, watched, disorder, hints: Atomic[int]
var finalRev, seenRev: array[Writers, Atomic[uint64]]

proc watcher(s: ptr Shared) {.thread.} =
  block:
    var w = s.kv.watch()
    var last = 0'u64
    while not stopWatch.load:
      let e = w.next(200)
      if e.kind != weEntry: continue
      discard watched.fetchAdd(1)
      if e.entry.revision <= last: discard disorder.fetchAdd(1)
      last = e.entry.revision
      seenRev[parseInt(e.entry.key.split('-')[^1])].store last
  releaseThread()

proc listener(s: ptr Shared) {.thread.} =
  block:
    let sub = s.c.subscribe("hint.>")
    while not stopWatch.load:
      if sub.next(200).isSome: discard hints.fetchAdd(1)
  releaseThread()

proc keyWriter(a: Arg) {.thread.} =
  block:
    let key = "ref.example.com.env-" & $a.id
    var rev = 0'u64
    var i = 0
    while not stop.load:
      inc i
      try:
        rev = a.s.kv.compareAndSwapSettled(key, "build-" & $i & "-" & repeat('d', i mod 4000), rev)
        finalRev[a.id].store rev
        discard kvOk.fetchAdd(1)
      except NatsError as e:
        if kvErr.fetchAdd(1) < 5:
          {.gcsafe.}: log "  key write: " & e.msg
      if i mod 50 == 0: a.s.c.publish("hint.example.com", $i)
      sleep 2
  releaseThread()

proc objectWriter(a: Arg) {.thread.} =
  block:
    var i = 0
    while not stop.load:
      inc i
      let big = a.id == 0
      let name = "blob/" & $a.id & "-" & $(i mod 200)
      let data = $i & repeat(char(i and 255), if big: 102_400 else: 1024)
      let s = getMonoTime()
      while true:
        try:
          a.s.store.put(name, data, timeoutMs = 5000)
          discard objOk.fetchAdd(1)
          break
        except NatsError as e:
          if objErr.fetchAdd(1) < 5:
            {.gcsafe.}: log "  object put: " & e.msg
          if ms(s) > 60_000: break
          sleep 50
      if i mod 10 == 0:
        discard reads.fetchAdd(1)
        let r = getMonoTime()
        var same = false
        while not same and ms(r) < 20_000:    # a replica may answer with the previous content
          try: same = a.s.store.get(name, waitForMs = 1000) == data
          except NatsError: discard
        if not same: discard wrong.fetchAdd(1)
      sleep(if big: 50 else: 3)
  releaseThread()

proc main() =
  var s: Shared
  s.c = connect(options())
  block:
    let js = s.c.jetStream()    # the bucket handles do not need it to stay
    s.kv = freshKv(js)
    s.store = freshStore(js)
  var w, l: Thread[ptr Shared]
  var ts: array[2 * Writers, Thread[Arg]]
  createThread(w, watcher, addr s)
  createThread(l, listener, addr s)
  for i in 0 ..< Writers:
    createThread(ts[i], keyWriter, (addr s, i))
    createThread(ts[Writers + i], objectWriter, (addr s, i))
  let start = getMonoTime()
  var rss: seq[int]
  var step = 0
  while ms(start) < seconds.float * 1000:
    sleep 5000
    inc step
    rss.add rssKb()
    if step mod 4 == 0:
      log "memory " & $(rss[^1] div 1024) & " MB, keys " & $kvOk.load & "/" & $kvErr.load & ", objects " & $objOk.load & "/" & $objErr.load & ", watched " & $watched.load
    if chaos and step == 3: (log "kill n1, client on " & s.c.connectedUrl; cluster("kill", "1"))
    if chaos and step == 7: (log "revive n1"; cluster("revive", "1"))
  stop.store true
  for t in ts.mitems: joinThread(t)
  proc caught(): bool =
    for i in 0 ..< Writers:
      if seenRev[i].load != finalRev[i].load: return false
    true
  discard eventually(30_000, "the watch saw the last revision of every key"): caught()
  stopWatch.store true
  joinThread(w); joinThread(l)
  expect disorder.load == 0, "in strict revision order, " & $watched.load & " events"
  expect wrong.load == 0, $reads.load & " objects read back right, " & $hints.load & " hints received"
  expect kvErr.load == 0, $kvOk.load & " settled key writes, " & $kvErr.load & " errors"
  if chaos: log "object puts " & $objOk.load & ", " & $objErr.load & " tries failed during the loss"
  else: expect objErr.load == 0, $objOk.load & " object puts, " & $objErr.load & " errors"
  let mid = rss[rss.len div 2]
  expect rss[^1] - mid < 10 * 1024, "memory: first " & $(rss[0] div 1024) & " MB, half way " & $(mid div 1024) & ", last " & $(rss[^1] div 1024)
main()
finish()
