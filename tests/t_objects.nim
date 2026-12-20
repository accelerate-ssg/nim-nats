## Object stores on a healthy cluster, and objects that were tampered with.
import common
from natsc/jetstream import purgeSubject
template purge(js: JetStream, subject: string) = js.purgeSubject("OBJ_" & Site, subject)
proc pattern(n: int): string =
  result = newString(n)
  var x = 12345'u32
  for i in 0 ..< n:
    x = x * 1664525 + 1013904223
    result[i] = char(x shr 24)
proc replaceSoon(o: ptr ObjectStore) {.thread.} =
  sleep 300
  o[].put("hollow", "third")
  releaseThread()
proc main() =
  let c = connect(options())
  let js = c.jetStream()
  var o = freshStore(js)
  let dir = getTempDir() / "natsc-objects-" & $getCurrentProcessId()
  createDir(dir)
  expect o.list().len == 0, "an empty store lists nothing"
  for n in [0, 1, 1024, 128 * 1024, 128 * 1024 + 1, 5 * 1024 * 1024]:
    let data = pattern(n)
    let i = o.put("blob/" & $n, data)
    expect i.size == n and o.get("blob/" & $n, waitForMs = 2000) == data and o.exists("blob/" & $n), $n & " bytes, " & $i.chunks & " chunks: there and back"
  let big = pattern(5 * 1024 * 1024)
  expect o.info("nope").isNone and not o.exists("nope"), "a missing object"
  discard raises(NotFound, "reading it"): discard o.get("nope")
  let s = getMonoTime()
  discard raises(NotFound, "waiting for it"): discard o.get("nope", waitForMs = 300)
  expect ms(s) in 250.0..2000.0, "waits as long as asked"
  discard raises(NotFound, "deleting it"): o.delete("nope")
  discard raises(InvalidName, "an empty name"): o.put("", "x")
  for name in ["manifest/b-1", "åäö and spaces", "a>b*c"]:
    o.put(name, name)
    expect o.get(name, waitForMs = 2000) == name, "name: " & name
  let l = o.list()
  expect l.len == 9, "list: " & $l.len & " objects"

  o.put("blob/1024", "replaced")
  discard eventually(2000, "a put replaces the object"): o.get("blob/1024") == "replaced"
  o.delete("blob/1024")
  expect o.list().len == 8, "deleted: gone from the list"
  discard eventually(2000, "and not there"): not o.exists("blob/1024") and o.info("blob/1024").isNone
  discard raises(NotFound, "deleting it again"): o.delete("blob/1024")
  o.put("blob/1024", "back")
  expect o.get("blob/1024", waitForMs = 2000) == "back", "put after delete"

  # Files, pieces, and giving up.
  writeFile(dir / "in", big)
  expect o.putFile("file", dir / "in").size == big.len, "putFile"
  let path = dir / "out"
  expect o.getToFile("file", path, waitForMs = 2000).size == big.len and readFile(path) == big, "getToFile"
  o.put("file", "")
  discard eventually(2000, "getToFile of an empty object"): (o.getToFile("file", path); readFile(path) == "")
  block:
    var w = o.beginPut("pieces")
    for k in 0..4: w.write(big.toOpenArray(k * 1000, k * 1000 + 999))
    expect not o.exists("pieces"), "an object is not visible before complete"
    expect w.complete().size == 5000, "complete"
    discard raises(NatsError, "writing after complete"): w.write("x")
  expect o.get("pieces", waitForMs = 2000) == big[0 ..< 5000], "written in pieces"
  block:
    var w = o.beginPut("given up")
    w.write(big)
  expect not o.exists("given up"), "an object given up is not there"
  block:
    var r = o.openObject("blob/5242880")
    var chunk: string
    discard r.read(chunk)       # and closed before its end
  let other = js.objectStore(Site)
  expect other.list().len == o.list().len, "opening an existing store"
  discard raises(NotFound, "opening a missing one"): discard js.objectStore("missing")

  # Replace one chunk by other bytes of the same length.
  proc tamper(name: string, data: string): ObjectInfo =
    result = o.put(name, data)
    let subject = "$O." & Site & ".C." & result.id
    let chunk = 128 * 1024
    js.purge(subject)
    var at = 0
    while at < data.len:
      var part = data[at ..< min(at + chunk, data.len)]
      if at + chunk >= data.len: part[0] = chr(ord(part[0]) xor 1)
      js.publish(subject, part)
      at += chunk
  discard tamper("corrupt", pattern(1024))
  discard eventually(3000, "corrupt: the store still lists it"): o.exists("corrupt")
  let t = getMonoTime()
  discard raises(CorruptObject, "reading a corrupt object"): discard o.get("corrupt")
  discard raises(NotFound, "a purge of a missing stream"): js.purgeSubject("OBJ_missing", "x")
  expect ms(t) < 1000, "at once, not after a timeout"
  discard tamper("corrupt big", pattern(400_000))
  writeFile(path, "as it was")
  discard raises(CorruptObject, "getToFile of a corrupt object"): o.getToFile("corrupt big", path, waitForMs = 2000)
  var files = 0
  for f in walkDir(dir): inc files
  expect readFile(path) == "as it was" and files == 2, "the file is as it was and nothing is left beside it"
  block:
    var r = o.openObject("corrupt big")
    var chunk: string
    var n = 0
    try:
      while r.read(chunk): inc n
      expect false, "streaming a corrupt object ended well"
    except CorruptObject: expect n == 3, "streaming hands out " & $n & " chunks before it raises"

  # An object whose chunks are gone, as a timed-out put can leave it.
  let i = o.put("hollow", pattern(300_000))
  js.purge("$O." & Site & ".C." & i.id)
  discard eventually(2000, "hollow: info still shows it"): o.info("hollow").isSome
  expect not o.exists("hollow"), "exists does not"
  let h = getMonoTime()
  discard raises(IncompleteObject, "reading it"): discard o.get("hollow")
  expect ms(h) < 3000, "in " & $int(ms(h)) & " ms, not after its 30 seconds"
  block:
    var r = o.openObject("hollow")
    o.put("hollow", "second")
    var chunk: string
    discard raises(ObjectReplaced, "reading a version that is gone"): discard r.read(chunk)
  # The same for a name whose base64 needs padding and the URL-safe letters.
  for name in ["blob/n1", "a?>~~?ÿÿ>1"]:
    let x = o.put(name, pattern(300_000))
    js.purge("$O." & Site & ".C." & x.id)
    discard raises(IncompleteObject, "reading " & name): discard o.get(name, waitForMs = 2000)
    o.delete(name)
    expect not o.exists(name), "and deleting it"
  let k = o.put("hollow", pattern(300_000))
  js.purge("$O." & Site & ".C." & k.id)
  block:
    var th: Thread[ptr ObjectStore]
    createThread(th, replaceSoon, addr o)
    expect o.get("hollow", waitForMs = 1000) == "third", "get goes on with the new version"
    joinThread(th)
  let m = o.put("hollow", pattern(300_000))
  js.purge("$O." & Site & ".C." & m.id)
  block:
    var th: Thread[ptr ObjectStore]
    createThread(th, replaceSoon, addr o)
    let to = dir / "replaced"
    let got = o.getToFile("hollow", to, waitForMs = 1000)
    joinThread(th)
    var parts = 0
    for f in walkDir(dir): (if f.path.endsWith(".part"): inc parts)
    expect readFile(to) == "third" and got.size == 5 and parts == 0, "so does getToFile, and leaves nothing beside it"
  o.put("hollow", "whole")
  expect o.exists("hollow") and o.get("hollow", waitForMs = 1000) == "whole", "storing it again repairs it"
  removeDir(dir)
main()
finish()
