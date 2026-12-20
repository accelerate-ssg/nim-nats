## Watches: order, patterns, lost servers, and the marker that cannot be trusted.
import std/[algorithm, tables]
import common
let rounds = parseInt(getEnv("ROUNDS", "6"))

proc fold(es: seq[Entry]): string =
  var t: Table[string, string]
  for e in es: t[e.key] = $e.revision & (if e.deleted: "D" else: "=" & e.value)
  var ks: seq[string]
  for k, v in t: ks.add k & ":" & v
  ks.sort
  ks.join(" ")
proc truth(kv: KeyValue, keys: openArray[string]): string =
  var es: seq[Entry]
  for k in keys: es.add kv.latest(k).get
  fold(es)
proc openWatch(kv: KeyValue): Watch =
  ## Right after a lost server opening one can fail; a follower has to retry.
  let s = getMonoTime()
  while true:
    try: return kv.watch()
    except NatsError:
      if ms(s) > 30_000: raise
      sleep 100
proc mustPut(kv: KeyValue, key, value: string) =
  let s = getMonoTime()
  while true:
    try: (kv.put(key, value); return)
    except NatsError:
      if ms(s) > 30_000: raise
      sleep 50

proc main() =
  let c = connect(options())
  let js = c.jetStream()
  block:
    let kv = freshKv(js)
    block:
      var w = kv.watch()
      expect w.readCurrent().len == 0, "an empty bucket is current at once"
      kv.put("a", "1")
      expect w.next(3000).entry.value == "1", "and changes follow"
    kv.put("a", "2"); kv.put("ref.x.production", "p"); kv.put("ref.x.staging", "s"); kv.delete("ref.x.staging")
    var w = kv.watch()
    var first: seq[Entry]
    while (let e = w.next(3000); e.kind == weEntry): first.add e.entry
    let want = kv.truth(["a", "ref.x.production", "ref.x.staging"])
    expect first.len == 3 and fold(first) == want, "each key once with its newest revision, deletes too, then the marker: " & fold(first)
    expect w.readCurrent().len == 0, "readCurrent after the marker has nothing left to read"
    let r = kv.put("a", "3")
    kv.delete("a")
    let e1 = w.next(3000)
    let e2 = w.next(3000)
    expect e1.entry.revision == r and e2.entry.deleted and e2.entry.revision > r, "changes in order"
    expect w.next(200).kind == weTimeout, "then nothing"
    var one = kv.watch("ref.*.production")
    let o = one.readCurrent()
    expect o.len == 1 and o[0].key == "ref.x.production", "a pattern gives only its keys"
    var none1 = kv.watch("nothing")
    expect none1.readCurrent().len == 0, "a key never written is current at once"
    w.close()
    discard raises(NatsError, "a closed watch"): discard w.next(10)

  # Kill each server in turn. One open watch is on a connection to any server;
  # a follower that only talks to the killed server opens new ones on its return.
  block:
    let kv = freshKv(js)
    var keys: seq[string]
    for i in 1..20:
      keys.add "ref.site" & $i & ".production"
      kv.put(keys[^1], "v0")
    var w = kv.watch()
    var slow = kv.watch(heartbeatMs = 5000)    # nats.c's default
    discard w.readCurrent()
    discard slow.readCurrent()
    var opened, stale, staleHealthy, wrong = 0
    var slowest = 0.0
    var lag, lagSlow: seq[int]

    proc follow(w: var Watch, want: seq[string], what: string): int =
      ## Read up to the last value wanted; everything must come once and in order.
      let s = getMonoTime()
      var got: seq[string]
      var ordered = true
      var last = 0'u64
      while (got.len == 0 or got[^1] != want[^1]) and ms(s) < 60_000:
        let e = w.next(1000)
        if e.kind != weEntry: continue
        if e.entry.revision <= last: ordered = false
        last = e.entry.revision
        if got.len == 0 or got[^1] != e.entry.value: got.add e.entry.value    # a retried put may be stored twice
      result = int(ms(s))
      expect ordered and got == want, what & " carries on, nothing lost or repeated (" & $result & " ms)"

    for r in 1..rounds:
      let n = (r - 1) mod 3 + 1
      let f = connect(options(only = @[servers[n - 1]]))
      let fjs = f.jetStream(timeoutMs = 2000)
      let fkv = fjs.keyValue(Bucket)
      let before = c.reconnects
      cluster("kill", $n)
      var want: seq[string]
      for i, k in keys:
        want.add "r" & $r & "-" & $i
        kv.mustPut(k, want[^1])
      lag.add w.follow(want, "n" & $n & " killed: the open watch")
      lagSlow.add lag[^1] + slow.follow(want, "one with a heartbeat of 5 s")
      log "    the main connection reconnected " & $(c.reconnects - before) & " times"
      # more changes that the dead server does not have
      want.setLen 0
      for i, k in keys:
        want.add "s" & $r & "-" & $i
        kv.mustPut(k, want[^1])
      discard w.follow(want, "then it")
      discard slow.follow(want, "and the other")
      cluster("revive", $n)
      let healthy = r mod 2 == 0
      if healthy: cluster("wait", "3")
      while not f.isConnected: sleep 5
      var ws: seq[Watch]
      for i in 1..10:
        try: ws.add fkv.watch() except NatsError: discard
      let now = kv.truth(keys)                 # nothing is being written
      for bare in ws.mitems:
        var es: seq[Entry]
        var e = bare.next(5000)
        while e.kind == weEntry: (es.add e.entry; e = bare.next(5000))
        if e.kind != weInitDone: continue
        inc opened
        let bad = fold(es) != now
        if bad: (inc stale; if healthy: inc staleHealthy)
        # the same watch, read on until it is current
        let t = getMonoTime()
        for x in bare.readCurrent(20_000): es.add x
        if fold(es) != now: inc wrong
        slowest = max(slowest, ms(t))
      cluster("wait", "3")
    log "FINDING  the open watch carried on after " & $lag & " ms, with a heartbeat of 5 s after " & $lagSlow & " ms"
    log "FINDING  stale at the marker: " & $stale & " of " & $opened & " new watches, " & $staleHealthy & " of them with every server healthy"
    expect opened > 0 and wrong == 0, "after readCurrent all of them were right (slowest " & $int(slowest) & " ms)"

  # All servers gone and back.
  block:
    let kv = freshKv(js)
    kv.put("a", "1")
    var w = kv.watch()
    discard w.readCurrent()
    for n in 1..3: cluster("kill", $n)
    expect w.next(500).kind == weTimeout, "no servers: the watch only times out"
    discard eventually(10_000, "the connection state shows it"): not c.isConnected
    for n in 1..3: cluster("revive", $n)
    cluster("wait", "3")
    kv.mustPut("a", "2")
    let t = getMonoTime()
    var seen = false
    while not seen and ms(t) < 60_000: seen = w.next(1000).entry.value == "2"
    expect seen, "everything back: the open watch carries on (" & $int(ms(t)) & " ms)"

  # A connection lost in the middle of a long snapshot of a bucket with history.
  block:
    let kv = freshKv(js, history = 5)
    const n = 800
    let big = repeat('x', 8000)
    for i in 1..n:
      for v in 1..2: kv.put("k" & $i, $v & big)
    let c2 = connect(options(only = @[servers[0]]))
    let js2 = c2.jetStream()
    let kv2 = js2.keyValue(Bucket)
    var w = kv2.watch()
    var got: Table[string, bool]
    for i in 1..20: got[w.next(5000).entry.key] = true
    cluster("kill", "1"); cluster("revive", "1")
    discard eventually(30_000, "reconnected in mid-snapshot"): c2.isConnected
    cluster("wait", "3")
    var atMarker = 0
    let s = getMonoTime()
    var es: seq[Entry]
    while atMarker == 0 and ms(s) < 60_000:
      let e = w.next(1000)
      if e.kind == weEntry: (got[e.entry.key] = true; es.add e.entry)
      elif e.kind == weInitDone: atMarker = got.len
    log "FINDING  history=5: " & $atMarker & " of " & $n & " keys at the marker"
    for e in w.readCurrent(60_000): got[e.key] = true
    expect got.len == n, "readCurrent has all " & $n
main()
finish()
