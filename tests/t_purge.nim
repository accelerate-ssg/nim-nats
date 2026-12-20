## Purging old delete markers: what goes, what stays, and races with writers.
import std/[atomics, sequtils, tables]
import common
from natsc/kv import oldMarkers, purgeMarker

const Writers = 3
var stop: Atomic[bool]
var recreated, broken: Atomic[int]

proc live(kv: KeyValue): Table[string, Entry] =
  var w = kv.watch()
  for e in w.readCurrent():
    if e.deleted: result.del e.key else: result[e.key] = e

proc writer(a: tuple[kv: ptr KeyValue, id: int]) {.thread.} =
  ## The only writer of its keys, so it knows what each must hold.
  var n = 0
  while not stop.load:
    inc n
    let key = "race." & $a.id & "." & $(n mod 5)
    try:
      a.kv[].delete(key)
      let rev = a.kv[].create(key, $n)
      let now = a.kv[].latest(key)
      if now.isNone or now.get.value != $n or now.get.revision != rev: broken.atomicInc
      recreated.atomicInc
    except NatsError as e:
      log "    writer: " & $e.name & ": " & e.msg
      broken.atomicInc
  releaseThread()

proc main() =
  let c = connect(options())
  let js = c.jetStream(timeoutMs = 2000)

  for history in [1, 5]:
    log "history = " & $history
    let kv = freshKv(js, history)
    for i in 1..5: kv.put("live." & $i, "value " & $i)
    kv.put("live.1", "newer")
    kv.put("live.empty", "")
    for k in ["old.1", "old.2", "old.3"]: kv.put(k, "x"); kv.delete(k)
    kv.purge("old.4")
    let marker = kv.latest("old.1").get
    let off = int(epochTime() * 1000) - int(marker.timeNs div 1_000_000)
    expect marker.deleted and abs(off) < 2000, "a marker carries the server's time (" & $off & " ms ago)"
    var open = kv.watch()
    let seen = open.readCurrent()
    expect seen.len == 10 and seen.allIt(it.timeNs > 0), "so do entries from a watch"
    sleep 3000
    kv.delete("young.1"); kv.purge("young.2")       # the newest messages of the bucket
    let before = kv.live
    expect kv.purgeDeletes(60_000) == 0, "nothing is older than a minute"
    expect kv.purgeDeletes(1500) == 4, "the four old markers are removed and counted"
    for k in ["old.1", "old.2", "old.3", "old.4"]:
      expect kv.latest(k).isNone, k & ": latest finds nothing, no older value is back"
    expect kv.latest("young.1").get.deleted and kv.latest("young.2").get.deleted, "the young ones are still there"
    expect before.len == 6 and kv.live == before, "values, revisions and times are untouched"
    expect kv.purgeDeletes(1500) == 0, "a second call finds none"
    discard raises(InvalidName, "a negative age"): kv.purgeDeletes(-1)

    discard eventually(2000, "get raises NotFound"): (try: (discard kv.get("old.1"); false) except NotFound: true)
    discard raises(StaleRevision, "compare-and-swap with the purged marker's revision"): kv.compareAndSwap("old.1", "x", marker.revision)
    let made = kv.create("old.1", "again")
    expect made > marker.revision and kv.latest("old.1").get.value == "again", "create on a purged key"
    expect kv.compareAndSwap("old.2", "again", 0) > made, "compare-and-swap from 0 on another"

    # A key written again between the scan and the purge.
    kv.delete("old.3"); kv.delete("old.4")
    sleep 50
    let found = kv.oldMarkers(0).filterIt(it.key == "old.3" or it.key == "old.4")
    expect found.len == 2, "the scan finds both"
    let rev = kv.create("old.3", "just written")
    expect kv.purgeMarker(found[0]) == (history > 1), "the marker " & (if history > 1: "was still in the history" else: "was already gone")
    let now = kv.latest("old.3").get
    expect now.value == "just written" and now.revision == rev, "the new value survives"
    expect kv.purgeMarker(found[1]) and not kv.purgeMarker(found[1]), "purging a marker twice is harmless"

    # The bucket's newest messages go; watches must cope with that.
    kv.delete("live.5")
    sleep 50
    expect kv.purgeDeletes(0) == 3, "markers at the very end of the bucket"
    let t = getMonoTime()
    expect kv.live.len == 8, "a new readCurrent (" & $int(ms(t)) & " ms)"
    kv.put("after", "purge")
    var last: Entry
    let t2 = getMonoTime()
    while last.key != "after" and ms(t2) < 10_000:
      let e = open.next(1000)
      if e.kind == weEntry: last = e.entry
    expect last.value == "purge", "the open watch goes on (" & $int(ms(t2)) & " ms)"

  block:
    log "writers delete and create the same keys meanwhile"
    var kv = freshKv(js)
    for i in 1..20: kv.put("still." & $i, "here")
    let still = kv.live
    var open = kv.watch()
    discard open.readCurrent()
    var threads: array[Writers, Thread[tuple[kv: ptr KeyValue, id: int]]]
    for i in 0 ..< Writers: createThread(threads[i], writer, (addr kv, i))
    var calls, removed = 0
    let s = getMonoTime()
    while ms(s) < 10_000:
      removed += kv.purgeDeletes(0)
      inc calls
    # the narrower race: a marker goes while `create` is at work
    let s2 = getMonoTime()
    while ms(s2) < 5000:
      for id in 0 ..< Writers:
        for n in 0 ..< 5:
          let m = kv.latest("race." & $id & "." & $n)
          if m.isSome and m.get.deleted and kv.purgeMarker(m.get): inc removed
    stop.store true
    joinThreads(threads)
    expect broken.load == 0 and recreated.load > 100 and removed > 0, $recreated.load & " keys recreated, " & $removed & " markers removed, " & $calls & " full calls, " & $broken.load & " values lost or refused"
    let truth = kv.live
    var got = still
    for e in open.readCurrent():
      if e.deleted: got.del e.key else: got[e.key] = e
    expect truth.len == 20 + 5 * Writers and got == truth, "an open watch ends with the same values"
    for k, e in still: (if truth.getOrDefault(k) != e: expect false, k & " changed")

  block:
    log "quorum lost"
    let kv = freshKv(js)
    kv.put("keep", "me")
    for i in 1..5: kv.delete("gone." & $i)
    sleep 1000
    let before = kv.live
    let found = kv.oldMarkers(0)
    let keep = cluster("leader", "KV_" & Bucket)
    expect keep in ["n1", "n2", "n3"], keep & " stays"
    for n in 1..3:
      if "n" & $n != keep: cluster("kill", $n)
    try:
      let n = kv.purgeDeletes(0, timeoutMs = 5000)
      expect false, "a call without quorum returned " & $n
    except NatsError as e:
      expect e of RequestTimeout or e of NoResponders, "a call without quorum raises " & $e.name & ": " & e.msg
    try:
      discard kv.purgeMarker(found[0])
      expect false, "a single purge without quorum returned"
    except NatsError as e:
      expect e of RequestTimeout or e of NoResponders, "a single purge without quorum raises " & $e.name & ": " & e.msg
    cluster("heal")
    discard eventually(60_000, "called again, it finishes"):
      kv.purgeDeletes(0, timeoutMs = 10_000)
      kv.oldMarkers(0).len == 0
    expect kv.live == before, "the value is untouched"

  block:
    log "a server that missed both the marker and its purge"
    let kv = freshKv(js)
    var opened, wrong, told = 0
    for r in 1..3:
      let key = "missed." & $r
      kv.put(key, "x"); kv.put("last", $r)
      sleep 500
      let f = connect(options(only = @[servers[r - 1]]))
      let fjs = f.jetStream(timeoutMs = 2000)
      let fkv = fjs.keyValue(Bucket)
      cluster("kill", $r)
      discard eventually(60_000, "n" & $r & " down: marker written and purged"):
        kv.delete(key)
        kv.purgeDeletes(0, timeoutMs = 10_000)
        kv.latest(key).isNone
      cluster("revive", $r)
      while not f.isConnected: sleep 5
      var ws: seq[Watch]
      for i in 1..10:
        try: ws.add fkv.watch() except NatsError: discard
      for w in ws.mitems:
        var there = false
        try:
          for e in w.readCurrent(20_000): (if e.key == key: there = not e.deleted)
        except RequestTimeout: continue
        inc opened
        if there:
          inc wrong
          var e = w.next(3000)
          while e.kind == weEntry and e.entry.key != key: e = w.next(3000)
          if e.kind == weEntry and e.entry.deleted: inc told
      cluster("wait", "3")
      discard eventually(20_000, "n" & $r & " caught up: a new watch is right"): not fkv.live.hasKey(key)
    log "FINDING  " & $wrong & " of " & $opened & " new watches on the returning server still showed the deleted key after readCurrent; " & $told & " of them were told later"

  block:
    let kv = freshKv(js)
    for i in 1..1000: kv.put("live." & $i, repeat('x', 2000))
    var base, removed = 0
    const calls = 150
    for n in 1..calls:
      kv.delete("gone")
      removed += kv.purgeDeletes(0)
      if n == 30: base = rssKb()
    let now = rssKb()
    expect removed >= calls - 5, $removed & " markers removed in " & $calls & " calls"
    # 120 calls past 1000 values: one lost allocation per value is 120,000 of them
    expect now - base < 8 * 1024, "memory after 30 calls " & $(base div 1024) & " MB, after " & $calls & " " & $(now div 1024) & " MB"
main()
finish()
