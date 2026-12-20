## Publish expectations and key-value operations on a healthy cluster.
import common
proc main() =
  let c = connect(options())
  let js = c.jetStream()
  let kv = freshKv(js)
  expect kv.bucket == Bucket, "bucket name"
  let r1 = kv.compareAndSwap(Prod, "one", 0)
  let r2 = kv.compareAndSwap(Prod, "two", r1)
  expect r2 > r1 and kv.latest(Prod).get.value == "two", "compare-and-swap with the newest revision"
  try:
    kv.compareAndSwap(Prod, "three", r1)
    expect false, "a stale compare-and-swap succeeded"
  except StaleRevision as e: expect e.jsErr.code == 10071, "a stale one raises StaleRevision: " & e.msg
  discard raises(StaleRevision, "compare-and-swap from 0 on a key with a value"): kv.compareAndSwap(Prod, "x", 0)
  discard raises(KeyExists, "create on a key with a value"): kv.create(Prod, "x")
  expect kv.latest(Prod).get == Entry(key: Prod, value: "two", revision: r2, timeNs: kv.latest(Prod).get.timeNs), "the losers changed nothing"
  discard raises(StaleRevision, "delete with an old revision"): kv.delete(Prod, r1)
  let d = kv.delete(Prod, r2)
  let gone = kv.latest(Prod).get
  expect gone.deleted and gone.value == "" and gone.revision == d, "latest shows the delete marker"
  discard eventually(2000, "get raises NotFound for a deleted key"): (try: (discard kv.get(Prod); false) except NotFound: true)
  discard raises(StaleRevision, "compare-and-swap from 0 over a delete marker"): kv.compareAndSwap(Prod, "x", 0)
  expect kv.create(Prod, "again") > d, "create over a delete marker"
  kv.purge(Prod)
  expect kv.latest(Prod).get.deleted, "purge leaves a marker"
  expect kv.create(Prod, "after purge") > 0, "create after purge"
  expect kv.latest("never.written").isNone and kv.lastRevision("never.*") == 0, "a key never written"
  discard raises(NotFound, "get of it"): discard kv.get("never.written")
  expect kv.lastRevision() == kv.latest(Prod).get.revision and kv.lastRevision("ref.*.*.production") == kv.lastRevision(), "lastRevision"
  let binary = "\0\255\n" & repeat('z', 5000)
  kv.put("bin", binary)
  discard eventually(2000, "binary values"): kv.get("bin").value == binary
  kv.put("empty", "")
  discard eventually(2000, "an empty value is not a delete"): (let e = kv.get("empty"); e.value == "" and not e.deleted)
  discard raises(InvalidName, "a wildcard as key"): kv.put("a.*", "x")
  discard raises(InvalidName, "a bad key in get"): discard kv.get("a b")
  discard raises(NotFound, "opening a bucket that does not exist"): discard js.keyValue("missing")
  discard raises(NotFound, "deleting one"): js.deleteKeyValue("missing")
  let same = js.createKeyValue(KvConfig(bucket: Bucket, replicas: 3))
  expect same.lastRevision() == kv.lastRevision(), "creating it again with the same options opens it"
  let opened = js.keyValue(Bucket)
  expect opened.latest("bin").get.value == binary, "opening it"
  discard raises(NatsError, "a value over the limit"): kv.put("big", repeat('x', c.maxPayload + 1))

  # The connection goes first; everything that depends on it must still close cleanly.
  block:
    var gone = connect(options())
    let js2 = gone.jetStream(maxPendingChunks = 2)
    let kv2 = js2.keyValue(Bucket)
    let store = js2.createObjectStore(ObjectStoreConfig(bucket: "pending"))
    store.put("big", repeat('x', 3_000_000))
    expect store.get("big", waitForMs = 2000).len == 3_000_000, "an object of 23 chunks, two at a time"
    js2.deleteObjectStore("pending")
    var w = kv2.watch()
    gone.close()
    discard raises(ConnectionClosed, "a write on a closed connection"): kv2.put("a", "b")
    discard raises(ConnectionClosed, "a settled write, at once"): kv2.compareAndSwapSettled("a", "b", 0)
    discard raises(ConnectionClosed, "a watch on a closed connection"):
      for i in 1..30: discard w.next(100)

  # Settled writes: the three ways a repeated write can turn out, set up by hand.
  let b0 = kv.put("settle", "base")
  expect kv.compareAndSwapSettled("settle", "mine-1", b0, retrying = true) > b0, "settled, not applied before: it is applied now"
  let b1 = kv.latest("settle").get.revision
  expect kv.compareAndSwapSettled("settle", "mine-1", b0, retrying = true) == b1, "settled, applied before: gives its revision"
  discard raises(StaleRevision, "settled, but somebody else wrote"): kv.compareAndSwapSettled("settle", "other", b0, retrying = true)
  discard raises(StaleRevision, "settled, first attempt, same value there"): kv.compareAndSwapSettled("settle", "mine-1", b0)
  let del = kv.deleteSettled("settle", b1)
  expect kv.deleteSettled("settle", b1, retrying = true) == del, "deleteSettled finds its own marker"
  discard raises(StaleRevision, "deleteSettled when the key has a new value"):
    kv.put("settle", "new"); kv.deleteSettled("settle", b1, retrying = true)

  # Plain JetStream publishing, into the bucket's stream.
  let a = js.publish("$KV.deploy.pub", "1", PublishOptions(msgId: "id-1", expectStream: "KV_deploy"))
  expect a.stream == "KV_deploy" and not a.duplicate, "publish is acknowledged"
  let again = js.publish("$KV.deploy.pub", "1", PublishOptions(msgId: "id-1"))
  expect again.duplicate and again.sequence == a.sequence, "a repeated message id is dropped"
  discard raises(StaleRevision, "expectLastSeq"): js.publish("$KV.deploy.pub", "2", PublishOptions(expectLastSeq: a.sequence - 1))
  expect js.publish("$KV.deploy.pub", "2", PublishOptions(expectLastSubjectSeq: some(a.sequence), expectLastMsgId: "id-1")).sequence > a.sequence, "expectations that hold"
  discard raises(NatsError, "expectStream with another stream"): js.publish("$KV.deploy.pub", "x", PublishOptions(expectStream: "KV_other"))
  discard raises(NoResponders, "a subject no stream takes"): js.publish("nothing.here", "x")
  discard raises(InvalidName, "a header with a line break"): js.publish("$KV.deploy.pub", "x", PublishOptions(headers: @[("a", "b\r\nc")]))
  block:
    var moved = js.keyValue(Bucket)
    moved.close(); moved.close()
    discard raises(NatsError, "a closed handle"): discard moved.get("bin")
main()
finish()
