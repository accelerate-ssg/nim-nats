## One server down, two down, and what becomes of writes that failed meanwhile.
import common
let rounds = parseInt(getEnv("OUTAGES", "3"))

proc tell(what: string, body: proc()): tuple[error: string, took: float] =
  let s = getMonoTime()
  try: body()
  except NatsError as e: result.error = $e.name & ": " & e.msg
  result.took = ms(s)
  log "    " & alignLeft(what, 34) & align($int(result.took), 6) & " ms  " & (if result.error == "": "ok" else: result.error)

proc main() =
  let c = connect(options())
  let js = c.jetStream(timeoutMs = 2000)
  let kv = freshKv(js)
  let o = freshStore(js)
  var rev = kv.put(Prod, "start")
  o.put("blob/start", "start")

  var reads: seq[string]
  for n in 1..3:
    let meta = cluster("meta")        # places consumers, which reading an object and watching need
    cluster("kill", $n)
    let s = getMonoTime()
    rev = kv.compareAndSwapSettled(Prod, "n" & $n & " down", rev)
    let kvMs = ms(s)
    var tries = 0
    while ms(s) < 60_000:
      inc tries
      try: (o.put("blob/n" & $n, "x", timeoutMs = 3000); break)
      except NatsError: sleep 50
    let wrote = int(ms(s))
    let g = getMonoTime()
    let same = o.get("blob/n" & $n, waitForMs = 30_000) == "x"
    let took = int(ms(g))
    reads.add $took & (if meta == "n" & $n: " (it led JetStream)" else: "")
    expect same, "n" & $n & " down: settled write after " & $int(kvMs) & " ms, object after " & $wrote & " ms and " & $tries & " tries, read back in " & $took & " ms"
    cluster("revive", $n); cluster("wait", "3")

  log "FINDING  with one server down, reading an object took, in ms: " & reads.join(", ")

  # The leader is the only survivor, so it takes writes it cannot commit.
  var later, hollow, deletedLater = 0
  for r in 1..rounds:
    let keep = cluster("leader", "KV_" & Bucket)
    expect keep in ["n1", "n2", "n3"], "round " & $r & ": " & keep & " leads the bucket and stays"
    let name = "blob/outage" & $r
    o.put("blob/del" & $r, "to delete")
    rev = kv.compareAndSwapSettled(Prod, "base" & $r, rev)
    for n in 1..3:
      if "n" & $n != keep: cluster("kill", $n)
    let mine = "mine" & $r
    let a = tell("compareAndSwap", proc() = kv.compareAndSwap(Prod, mine, rev))
    let again = tell("the same again", proc() = kv.compareAndSwap(Prod, mine, rev))
    let g = tell("get", proc() = (if kv.get(Prod).revision != rev: raise newException(NatsError, "another revision")))
    let settled = tell("compareAndSwapSettled, 3 s", proc() = kv.compareAndSwapSettled(Prod, mine, rev, timeoutMs = 3000))
    let p = tell("object put, 2 s", proc() = o.put(name, repeat('x', 300_000), timeoutMs = 2000))
    let d = tell("object delete", proc() = o.delete("blob/del" & $r))
    let w = tell("open a watch", proc() = (let w = kv.watch()))
    let i = tell("object info", proc() = discard o.info("blob/start"))
    expect a.error != "" and again.error != "" and settled.error != "" and p.error != "" and d.error != "" and w.error != "", "no quorum: every write fails with an error"
    expect a.error.startsWith("RequestTimeout") or a.error.startsWith("NoResponders"), "the first as a timeout or no responders"
    expect settled.error.startsWith("UndecidedWrite") or settled.error.startsWith("NoResponders"), "the settled one says if it is undecided"
    expect g.error == "" and i.error == "", "reads of keys and object records still work"
    expect p.took < 14_000, "a failed put ends within its time and the clean-up"
    cluster("heal")
    discard eventually(60_000, "quorum is back"): (kv.put("settle", $r); true)
    if kv.latest(Prod).get.value == mine: inc later
    let was = rev
    rev = kv.compareAndSwapSettled(Prod, mine, was, retrying = true)
    expect rev > was and kv.latest(Prod).get.value == mine, "settled afterwards: our value is in place"
    discard eventually(60_000, "object records can be read again"): o.info("blob/start").isSome
    sleep 500                   # anything still on its way
    let there = o.info(name)
    let before = o.exists(name)
    var readable = false
    var why = ""
    let g0 = getMonoTime()
    # just after a loss opening can time out, so give it time if there is something to read
    try: readable = o.get(name, timeoutMs = 15_000, waitForMs = (if there.isSome: 10_000 else: 0)).len == 300_000
    except NatsError as e: why = " (" & $e.name & ": " & e.msg & ")"
    let readMs = int(ms(g0))
    let whole = o.exists(name)
    log "    the failed object: " & (if there.isSome: "recorded" else: "not recorded") & ", exists " & $before & " then " & $whole & ", readable " & $readable & " after " & $readMs & " ms" & why
    if there.isSome and not whole: inc hollow
    expect whole == readable, "exists agrees with whether it can be read"
    discard eventually(60_000, "putting it again repairs it"): (o.put(name, "whole"); o.get(name, waitForMs = 2000) == "whole")
    var listed = false
    for e in o.list(): listed = listed or e.name == "blob/del" & $r
    if not listed: inc deletedLater
    discard eventually(60_000, "the failed delete can be repeated"):
      (try: o.delete("blob/del" & $r) except NotFound: discard); not o.exists("blob/del" & $r)
  log "FINDING  of " & $rounds & " rounds: a compare-and-swap that failed was applied later in " & $later &
    ", a put that failed left a recorded object without content in " & $hollow & ", a delete that failed was applied later in " & $deletedLater
main()
finish()
