## JetStream object stores. Objects are stored in chunks, with a SHA-256 digest
## that is checked on every read.
##
## nats.c calls this module avoids, with the reason where it matters:
## - objStore_GetBytes, _GetString (object.c:2380): after an error they loop at full
##   speed until the time is up and report a timeout instead of the error.
## - objStore_GetFile (object.c:2474): writes straight to the final name.
## - objStore_PutBytes (object.c:2004): waits by a default, not the context's time.
## - objStore_Delete (object.c:866): ignores whether the marker was stored.
## - objStore_List: ends at a marker that can come too early, see `list`.
import std/[base64, json, options, os, tables]
import raw, errors, jetstream

type
  ObjectStoreConfig* = object
    bucket*: string
    description*: string
    replicas* = 1
    maxBytes*: int64            ## whole store; 0 for no limit
    ttlMs*: int64               ## objects expire after this; 0 for never
    storage*: Storage
  ObjectInfo* = object
    name*: string
    size*: int64
    chunks*: int
    digest*: string             ## "SHA-256=" and the URL-safe base64 of the hash
    id*: string                 ## NUID: new for every put
    modTimeNs*: int64           ## nanoseconds since 1970. From `put`: this machine's clock, not the server's
    deleted*: bool
  ObjectStore* = object
    ## Owns a store handle. Cannot be copied. Safe to use from several threads.
    obs: ptr objStore
    js: JetStream
    bucket: cstring             # allocShared, so that the handle can be used from any thread
  ObjectWriter* = object
    ## An object being stored. Nothing is visible until `complete`.
    p: ptr PutHandle
    nc: ptr natsConnection
    until: Deadline
    name: string
    subjects: array[2, string]  # what a missing permission could be about; the clean-up after a failed put is the last to fail
  ObjectReader* = object
    ## An object being read.
    g: ptr GetHandle
    js: JetStream               # its own, so that the store handle may go first
    bucket: string
    until: Deadline
    done: bool
    info*: ObjectInfo

proc close*(o: var ObjectStore) =
  ## Also happens when `o` goes out of scope.
  let p = o.obs
  o.obs = nil
  if p != nil: objStore_Destroy(p)
  if o.bucket != nil: deallocShared(o.bucket)
  o.bucket = nil
  o.js.close()
proc `=destroy`*(o: ObjectStore) =
  if o.obs != nil: objStore_Destroy(o.obs)
  if o.bucket != nil: deallocShared(o.bucket)
  `=destroy`(o.js)
proc `=wasMoved`*(o: var ObjectStore) {.inline.} =
  o.obs = nil
  o.bucket = nil
  `=wasMoved`(o.js)
proc `=copy`*(a: var ObjectStore, b: ObjectStore) {.error: "an ObjectStore has one owner".}
proc `=dup`*(o: ObjectStore): ObjectStore {.error: "an ObjectStore has one owner".}

proc close*(w: var ObjectWriter) =
  ## Give up an object that is not complete and remove its chunks. That waits for
  ## the server, up to 10 seconds if it does not answer. Also happens when `w`
  ## goes out of scope.
  let p = w.p
  w.p = nil
  if p != nil: objStorePut_Destroy(p)
proc `=destroy`*(w: ObjectWriter) =
  if w.p != nil: objStorePut_Destroy(w.p)
  `=destroy`(w.name)
  for s in w.subjects: `=destroy`(s)
proc `=wasMoved`*(w: var ObjectWriter) {.inline.} =
  w.p = nil
  `=wasMoved`(w.name)
  for s in w.subjects.mitems: `=wasMoved`(s)
proc `=copy`*(a: var ObjectWriter, b: ObjectWriter) {.error: "an ObjectWriter has one owner".}
proc `=dup`*(w: ObjectWriter): ObjectWriter {.error: "an ObjectWriter has one owner".}

proc close*(r: var ObjectReader) =
  ## Also happens when `r` goes out of scope.
  let p = r.g
  r.g = nil
  if p != nil: objStoreGet_Destroy(p)
  r.js.close()
proc `=destroy`*(r: ObjectReader) =
  if r.g != nil: objStoreGet_Destroy(r.g)
  `=destroy`(r.js)
  `=destroy`(r.bucket)
  `=destroy`(r.info.name)
  `=destroy`(r.info.digest)
  `=destroy`(r.info.id)
proc `=wasMoved`*(r: var ObjectReader) {.inline.} =
  r.g = nil
  `=wasMoved`(r.js)
  `=wasMoved`(r.bucket)
  `=wasMoved`(r.info)
proc `=copy`*(a: var ObjectReader, b: ObjectReader) {.error: "an ObjectReader has one owner".}
proc `=dup`*(r: ObjectReader): ObjectReader {.error: "an ObjectReader has one owner".}

const api = ["$JS.API."]

proc handle(o: ObjectStore): ptr objStore =
  if o.obs == nil: fail(NATS_ILLEGAL_STATE, "the object store handle is closed")
  o.obs
proc bucket*(o: ObjectStore): string = $o.bucket
proc stream(o: ObjectStore): string = "OBJ_" & $o.bucket
proc metaSubject(o: ObjectStore, name: string): string = "$O." & $o.bucket & ".M." & encode(name, safe = true)
proc chunkSubject(o: ObjectStore, id: string): string = "$O." & $o.bucket & ".C." & id

proc setBucket(o: var ObjectStore, name: string) =
  let p = cast[cstring](allocShared0(name.len + 1))
  copyMem(p, cstring(name), name.len)
  o.bucket = p

proc checkObject(name: string) =
  if name.len == 0: invalid("empty object name")
  if '\0' in name: invalid("NUL in object name")

proc createObjectStore*(j: JetStream, cfg: ObjectStoreConfig): ObjectStore =
  ## Create the store. Fine if it exists with the same configuration.
  checkBucket(cfg.bucket)
  var c: objStoreConfig
  check objStoreConfig_Init(addr c), "store options"
  c.bucket = cstring(cfg.bucket)
  c.description = orNil(cfg.description)
  c.replicas = cfg.replicas.clen
  c.maxBytes = cfg.maxBytes
  c.ttl = toNs(cfg.ttlMs)
  c.storage = toC(cfg.storage)
  result.js = j.again
  result.setBucket(cfg.bucket)
  check js_CreateObjectStore(addr result.obs, result.js.handle, addr c), "create object store " & cfg.bucket, j.conn, api

proc objectStore*(j: JetStream, bucket: string): ObjectStore =
  ## Open an existing store, or raise `NotFound`.
  checkBucket(bucket)
  result.js = j.again
  result.setBucket(bucket)
  check js_ObjectStore(addr result.obs, result.js.handle, cstring(bucket)), "object store " & bucket, j.conn, api

proc deleteObjectStore*(j: JetStream, bucket: string) =
  ## Delete the store and everything in it.
  checkBucket(bucket)
  check js_DeleteObjectStore(j.handle, cstring(bucket)), "delete object store " & bucket, j.conn, api

# ---- what is there

proc str(p: cstring): string = (if p == nil: "" else: $p)
proc toInfo(i: ptr objStoreInfo): ObjectInfo =
  ObjectInfo(name: str(i.meta.name), size: int64(i.size), chunks: int(i.chunks), digest: str(i.digest),
             id: str(i.nuid), modTimeNs: i.modTime, deleted: i.deleted)

proc info*(o: ObjectStore, name: string): Option[ObjectInfo] =
  ## What the store says about the object, without looking at its content. Any
  ## replica may answer: an object put a moment ago can still be missing.
  checkObject(name)
  var i: ptr objStoreInfo
  let s = objStore_GetInfo(addr i, o.handle, cstring(name), nil)
  if s == NATS_NOT_FOUND: return none(ObjectInfo)
  check s, "object " & name, o.js.conn, api
  defer: objStoreInfo_Destroy(i)
  some(toInfo(i))

proc storedChunks(j: JetStream, bucket, id: string): int =
  var jo: jsOptions
  var si: ptr jsStreamInfo
  var ec: JsErrCode
  let subject = "$O." & bucket & ".C." & id
  check jsOptions_Init(addr jo), "options"
  jo.subjectsFilter = cstring(subject)
  jo.wait = j.timeoutMs
  let s = js_GetStreamInfo(addr si, j.handle, cstring("OBJ_" & bucket), addr jo, addr ec)
  if s != NATS_OK: fail(s, "chunks of " & id, ec, j.conn, api)
  defer: jsStreamInfo_Destroy(si)
  if si.subjects != nil:
    for n in 0 ..< int(si.subjects.count): result += int(si.subjects.list[n].msgs)

proc storedChunks(o: ObjectStore, id: string): int = o.js.storedChunks($o.bucket, id)

proc exists*(o: ObjectStore, name: string): bool =
  ## Whether the object is there with all its chunks, so that storing it again can
  ## be skipped.
  ##
  ## The record alone does not tell. A put that times out removes its chunks
  ## (objStorePut_Complete, object.c:1731) while its record may still be on the way, so
  ## the source allows an object that is listed but cannot be read. The outage
  ## tests have not produced one.
  let i = o.info(name)
  i.isSome and o.storedChunks(i.get.id) == i.get.chunks

proc list*(o: ObjectStore, timeoutMs = 30_000): seq[ObjectInfo] =
  ## Every object in the store, as of this call.
  ##
  ## Not objStore_List: that bounds the whole listing by the context's timeout,
  ## calls an empty store "not found", and ends at a marker that a replica still
  ## catching up reaches too early, as for KV watches. This reads on until it has
  ## seen the newest record the leader has.
  let until = deadline(timeoutMs)
  let newest = o.js.lastMsg(o.stream, "$O." & $o.bucket & ".M.>")
  if newest == nil: return
  let newestSubject = $natsMsg_GetSubject(newest)
  let newestTime = natsMsg_GetTime(newest)
  natsMsg_Destroy(newest)
  var w: ptr objStoreWatcher
  check objStore_Watch(addr w, o.handle, nil), "list", o.js.conn, api
  defer: objStoreWatcher_Destroy(w)
  var all: OrderedTable[string, ObjectInfo]
  var marker, seen = false
  while not (marker and seen):
    var i: ptr objStoreInfo
    let s = objStoreWatcher_Next(addr i, w, until.left)
    check s, "list", o.js.conn, api
    if i == nil: marker = true; continue
    let e = toInfo(i)
    objStoreInfo_Destroy(i)
    all[e.name] = e
    if e.modTimeNs >= newestTime and o.metaSubject(e.name) == newestSubject: seen = true
  for e in all.values:
    if not e.deleted: result.add e

# ---- storing

proc beginPut*(o: ObjectStore, name: string, timeoutMs = 30_000, description = ""): ObjectWriter =
  ## Store an object piece by piece: `write` as often as needed, then `complete`.
  ## `timeoutMs` is for all of it. Replaces an object of the same name.
  checkObject(name)
  var m: objStoreMeta
  check objStoreMeta_Init(addr m), "object options"
  m.name = cstring(name)
  m.description = orNil(description)
  result = ObjectWriter(nc: o.js.conn, until: deadline(timeoutMs), name: name, subjects: ["$O." & $o.bucket & ".", "$JS.API.STREAM.PURGE.OBJ_" & $o.bucket])
  check objStore_Put(addr result.p, o.handle, addr m), "put " & name, o.js.conn, ["$JS.API.", "$O." & $o.bucket & "."]

proc write*(w: var ObjectWriter, data: openArray[char]) =
  if w.p == nil: fail(NATS_ILLEGAL_STATE, "the object is complete or given up")
  const most = 16 * 1024 * 1024
  var at = 0
  while at < data.len:
    if w.until.passed: fail(NATS_TIMEOUT, "put " & w.name, nc = w.nc, subjects = w.subjects)
    let n = min(most, data.len - at)
    check objStorePut_Add(w.p, unsafeAddr data[at], n.clen), "put " & w.name, w.nc, w.subjects
    at += n

proc complete*(w: var ObjectWriter): ObjectInfo {.discardable.} =
  ## Wait until everything is stored and make the object visible.
  if w.p == nil: fail(NATS_ILLEGAL_STATE, "the object is complete or given up")
  var i: ptr objStoreInfo
  # With an explicit time: objStore_PutBytes passes 0 and then waits by a default
  # of its own, not the context's (objStore_Put makes a new context, object.c:1938).
  let s = objStorePut_Complete(addr i, w.p, w.until.left)
  if s != NATS_OK:
    let nc = w.nc
    let subjects = w.subjects
    let name = w.name
    fail(s, "put " & name, nc = nc, subjects = subjects)
  w.close()
  defer: objStoreInfo_Destroy(i)
  toInfo(i)

proc put*(o: ObjectStore, name: string, data: openArray[char], timeoutMs = 30_000): ObjectInfo {.discardable.} =
  ## Store an object. When it fails, the object may be missing, whole, or recorded
  ## without its content: put it again until it succeeds. `exists` tells the last
  ## two apart.
  ##
  ## After a timeout nats.c tries twice to remove the chunks, so without quorum the
  ## call can take about 10 seconds longer than `timeoutMs`.
  var w = o.beginPut(name, timeoutMs)
  w.write(data)
  w.complete()

proc putFile*(o: ObjectStore, name, path: string, timeoutMs = 30_000): ObjectInfo {.discardable.} =
  ## Store a file's content without loading it whole.
  let f = open(path)
  defer: f.close()
  var w = o.beginPut(name, timeoutMs)
  var buf = newString(1024 * 1024)
  while true:
    let n = f.readBuffer(addr buf[0], buf.len)
    if n > 0: w.write(buf.toOpenArray(0, n - 1))
    if n < buf.len: break
  w.complete()

proc delete*(o: ObjectStore, name: string) =
  ## Delete the object, or raise `NotFound`. When it fails, call it again.
  ##
  ## Not objStore_Delete: it throws away the result of storing the delete marker
  ## (_publishMeta, object.c:866), so it can report success for an object that is
  ## still listed, and goes on to remove the chunks. Here the marker is
  ## acknowledged before any chunk is touched.
  checkObject(name)
  let subject = o.metaSubject(name)
  let m = o.js.lastMsg(o.stream, subject)
  if m == nil: fail(NATS_NOT_FOUND, "delete " & name)
  let text = copyBytes(natsMsg_GetData(m), natsMsg_GetDataLength(m))
  let sequence = natsMsg_GetSequence(m)
  natsMsg_Destroy(m)
  var meta: JsonNode
  try: meta = parseJson(text)
  except CatchableError: fail(NATS_ERR, "delete " & name & ": unreadable record")
  let id = meta{"nuid"}.getStr
  if id.len == 0: fail(NATS_ERR, "delete " & name & ": record without an id")
  if meta{"deleted"}.getBool:
    # Perhaps an earlier call got no further than the marker.
    if o.storedChunks(id) > 0: o.js.purgeSubject(o.stream, o.chunkSubject(id))
    else: fail(NATS_NOT_FOUND, "delete " & name)
    return
  meta["deleted"] = %true
  meta["size"] = %0
  meta["chunks"] = %0
  if meta.hasKey("digest"): meta.delete("digest")
  o.js.publish(subject, $meta, PublishOptions(expectLastSubjectSeq: some(sequence), headers: @[("Nats-Rollup", "sub")]))
  o.js.purgeSubject(o.stream, o.chunkSubject(id))

# ---- reading

proc openVersion(o: ObjectStore, name: string, until, appears: Deadline, not_id = ""): ObjectReader =
  ## `not_id`: a version known to be gone, which a replica may still offer.
  result.js = o.js.again
  result.bucket = $o.bucket
  result.until = until
  while true:
    let s = objStore_Get(addr result.g, o.handle, cstring(name), nil)
    if s == NATS_OK:
      var i: ptr objStoreInfo
      check objStoreGet_Info(addr i, result.g), "object " & name
      result.info = toInfo(i)   # the C struct belongs to the reader
      if not_id.len == 0 or result.info.id != not_id: return
      objStoreGet_Destroy(result.g)
      result.g = nil
      if until.passed: fail(NATS_TIMEOUT, "object " & name & " was replaced and the new version is not there yet")
    else:
      try: fail(s, "object " & name, nc = o.js.conn, subjects = api)
      except NotFound, RequestTimeout, NoResponders:
        if appears.passed: raise
    sleep 5

proc openObject*(o: ObjectStore, name: string, timeoutMs = 30_000, waitForMs = 0): ObjectReader =
  ## Start reading an object, or raise `NotFound`. `timeoutMs` is for all of it.
  ##
  ## An object another program has just announced may not have reached the replica
  ## that answers. `waitForMs` is how long to keep asking, also while a lost server
  ## leaves requests without an answer.
  checkObject(name)
  o.openVersion(name, deadline(timeoutMs), deadline(waitForMs))

proc explainStall(r: ObjectReader) =
  ## Nothing has arrived for a while. Raise if nothing can: a replica that is
  ## behind hands out the record of a version whose chunks are already removed,
  ## and nats.c then waits for them until the time is up.
  try:
    let m = r.js.lastMsg("OBJ_" & r.bucket, "$O." & r.bucket & ".M." & encode(r.info.name, safe = true))
    var id = ""
    if m != nil:
      let text = copyBytes(natsMsg_GetData(m), natsMsg_GetDataLength(m))
      natsMsg_Destroy(m)
      try:
        let meta = parseJson(text)
        if not meta{"deleted"}.getBool: id = meta{"nuid"}.getStr
      except ValueError: discard
    template raiseAs(T: typedesc, why: string) =
      let e = newException(T, "read " & r.info.name & ": " & why)
      e.status = NATS_NOT_FOUND
      raise e
    if id != r.info.id: raiseAs(ObjectReplaced, "this version has been replaced or deleted")
    let n = r.js.storedChunks(r.bucket, id)
    if n != r.info.chunks: raiseAs(IncompleteObject, $n & " of " & $r.info.chunks & " chunks are stored")
  except RequestTimeout, NoResponders: discard   # the leader cannot say now: keep waiting

proc read*(r: var ObjectReader, chunk: var string): bool =
  ## Get the next chunk; false when the object has been read to the end and its
  ## digest was right. Only then may what was read be used: a corrupt object hands
  ## out its earlier chunks first and raises `CorruptObject` at the last.
  ##
  ## Raises `ObjectReplaced` if the object was replaced or deleted meanwhile, and
  ## `IncompleteObject` if chunks are missing.
  chunk.setLen 0
  if r.done: return false
  if r.g == nil: fail(NATS_ILLEGAL_STATE, "the object reader is closed")
  var p: pointer
  var n: cint
  # Not objStoreGet_ReadAll or objStore_GetBytes: after an error they loop at full
  # speed until the time is up and then report a timeout (_readAll, object.c:2380).
  while true:
    let s = objStoreGet_Read(addr r.done, addr p, addr n, r.g, min(r.until.left, 1000))
    if s == NATS_OK: break
    if s != NATS_TIMEOUT: fail(s, "read " & r.info.name, nc = r.js.conn, subjects = api)
    r.explainStall()
    if r.until.passed: fail(s, "read " & r.info.name, nc = r.js.conn, subjects = api)
  if n > 0: chunk = copyBytes(p, n)
  cfree(p)
  if r.done and n == 0: return false
  true

proc get*(o: ObjectStore, name: string, timeoutMs = 30_000, waitForMs = 0): string =
  ## The whole object, after its digest has been checked. If it is replaced
  ## meanwhile, the new version.
  checkObject(name)
  let until = deadline(timeoutMs)
  let appears = deadline(waitForMs)
  var gone = ""
  while true:
    var r = o.openVersion(name, until, appears, gone)
    result = newStringOfCap(int(r.info.size))
    var chunk: string
    try:
      while r.read(chunk): result.add chunk
      return
    except ObjectReplaced: gone = r.info.id

proc fsync(fd: cint): cint {.importc, header: "<unistd.h>".}

proc getToFile*(o: ObjectStore, name, path: string, timeoutMs = 30_000, waitForMs = 0): ObjectInfo {.discardable.} =
  ## Write the object to `path`. The file appears there whole, and only after its
  ## digest has been checked: it is written to `<path>.<id>.part` beside it, synced
  ## and renamed. On an error that file is removed and `path` is left as it was.
  checkObject(name)
  let until = deadline(timeoutMs)
  let appears = deadline(waitForMs)
  var gone = ""
  while true:
    var r = o.openVersion(name, until, appears, gone)
    let part = path & "." & r.info.id & ".part"
    var good = false
    defer:
      if not good: discard tryRemoveFile(part)
    try:
      var f = open(part, fmWrite)
      defer: f.close()
      var chunk: string
      while r.read(chunk): f.write(chunk)
      f.flushFile()
      if fsync(cint(f.getFileHandle)) != 0: raiseOSError(osLastError(), part)
    except ObjectReplaced:
      gone = r.info.id
      continue
    moveFile(part, path)
    good = true
    return r.info
