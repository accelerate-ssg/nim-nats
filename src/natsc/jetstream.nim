## JetStream contexts and publishing with expectations.
import std/[json, options]
import raw, errors, connection

type
  Storage* = enum fileStorage, memoryStorage
  JetStream* = object
    ## Owns a JetStream context. Cannot be copied. Safe to use from several threads.
    js: ptr jsCtx
    nc: ptr natsConnection      # kept alive by js
    timeoutMs, maxPending: int
  PublishOptions* = object
    timeoutMs*: int             ## 0 for the context's
    msgId*: string              ## the server drops a repeat of the same id within its duplicate window
    expectStream*: string
    expectLastMsgId*: string
    expectLastSeq*: uint64      ## last sequence of the stream; 0 for no check
    expectLastSubjectSeq*: Option[uint64]
      ## last sequence on this subject; `some(0)` means it has no message
    headers*: seq[(string, string)]
  PubAck* = object
    stream*: string
    sequence*: uint64
    duplicate*: bool

proc close*(j: var JetStream) =
  ## Also happens when `j` goes out of scope.
  let p = j.js
  j.js = nil
  if p != nil: jsCtx_Destroy(p)
proc `=destroy`*(j: JetStream) =
  if j.js != nil: jsCtx_Destroy(j.js)
proc `=wasMoved`*(j: var JetStream) {.inline.} = j.js = nil
proc `=copy`*(a: var JetStream, b: JetStream) {.error: "a JetStream has one owner".}
proc `=dup`*(j: JetStream): JetStream {.error: "a JetStream has one owner".}

proc open(nc: ptr natsConnection, timeoutMs, maxPending: int): JetStream =
  var o: jsOptions
  check jsOptions_Init(addr o), "JetStream options"
  o.wait = max(1, timeoutMs)
  # Object chunks are sent without waiting for each one. Unlimited, a large object
  # can outrun the server; and nats.c gives a full window only 200 ms (js.c:43).
  o.maxPending = maxPending
  o.stallWait = max(1, timeoutMs)
  result = JetStream(nc: nc, timeoutMs: timeoutMs, maxPending: maxPending)
  check natsConnection_JetStream(addr result.js, nc, addr o), "JetStream context"

proc jetStream*(c: Connection, timeoutMs = 5000, maxPendingChunks = 64): JetStream =
  ## `timeoutMs` is how long one request to the server may take.
  ## `maxPendingChunks` is how many 128 KB pieces of an object may be on their way at once.
  open(c.handle, timeoutMs, maxPendingChunks)

proc timeoutMs*(j: JetStream): int = j.timeoutMs

# ---- for this package's own modules

proc handle*(j: JetStream): ptr jsCtx =
  if j.js == nil: fail(NATS_ILLEGAL_STATE, "the JetStream context is closed")
  j.js
proc conn*(j: JetStream): ptr natsConnection = j.nc
proc again*(j: JetStream): JetStream =
  ## A second context with the same options, for a bucket handle to own.
  discard j.handle
  open(j.nc, j.timeoutMs, j.maxPending)

proc header*(m: ptr natsMsg, key: string): string =
  var v: cstring
  if natsMsgHeader_Get(m, cstring(key), addr v) == NATS_OK and v != nil: result = $v

proc toNs*(ms: int64): int64 = ms * 1_000_000
proc toC*(s: Storage): StorageType = (if s == memoryStorage: js_MemoryStorage else: js_FileStorage)

proc lastMsg*(j: JetStream, stream, subject: string): ptr natsMsg =
  ## Newest message on the subject, from the stream's leader; nil if there is none.
  var ec: JsErrCode
  let s = js_GetLastMsg(addr result, j.handle, cstring(stream), cstring(subject), nil, addr ec)
  if s == NATS_NOT_FOUND and ec != JSStreamNotFoundErr: return nil
  if s != NATS_OK: fail(s, "last message on " & subject, ec, j.nc, ["$JS.API."])

proc purgeSubject*(j: JetStream, stream, subject: string, before = 0'u64): int {.discardable.} =
  ## Remove the messages on the subject, those with a sequence below `before` if it
  ## is not 0. Returns how many there were, which js_PurgeStream reads from the
  ## server's answer and does not pass on (jsm.c:1824).
  let what = "purge " & subject
  var ask = %*{"filter": subject}
  if before > 0: ask["seq"] = %before
  let body = $ask
  let api = "$JS.API.STREAM.PURGE." & stream
  discard j.handle
  var m: ptr natsMsg
  check natsConnection_Request(addr m, j.nc, cstring(api), raw(body), body.len.clen, max(1, j.timeoutMs)), what, j.nc, [api]
  defer: natsMsg_Destroy(m)
  var reply: JsonNode
  try: reply = parseJson(copyBytes(natsMsg_GetData(m), natsMsg_GetDataLength(m)))
  except ValueError: fail(NATS_ERR, what & ": unreadable answer", fromReply = true)
  if reply.hasKey("error"):
    let e = JsErrCode(reply{"error", "err_code"}.getInt.cint)
    fail(if e == JSStreamNotFoundErr: NATS_NOT_FOUND else: NATS_ERR,
         what & ": " & reply{"error", "description"}.getStr, e, j.nc, [api], fromReply = true)
  if not reply{"success"}.getBool: fail(NATS_ERR, what & ": not done", fromReply = true)
  reply{"purged"}.getInt

# ----

proc publish*(j: JetStream, subject: string, data: openArray[char], opts = PublishOptions()): PubAck {.discardable.} =
  ## Publish and wait until the stream has stored the message. Raises
  ## `StaleRevision` when `expectLastSubjectSeq` does not hold, `NoResponders`
  ## when no stream takes the subject or it has no leader. After `RequestTimeout` the
  ## message may still be stored later.
  checkSubject(subject)
  var m: ptr natsMsg
  check natsMsg_Create(addr m, cstring(subject), nil, raw(data), data.len.clen), "message"
  defer: natsMsg_Destroy(m)
  for (k, v) in opts.headers:
    for c in k & v:
      if c in {'\r', '\n', '\0'}: invalid("line break in a header")
    check natsMsgHeader_Set(m, cstring(k), cstring(v)), "header " & k
  var o: jsPubOptions
  var ack: ptr jsPubAck
  var ec: JsErrCode
  check jsPubOptions_Init(addr o), "publish options"
  o.maxWait = opts.timeoutMs
  o.msgId = orNil(opts.msgId)
  o.expectStream = orNil(opts.expectStream)
  o.expectLastMsgId = orNil(opts.expectLastMsgId)
  o.expectLastSeq = opts.expectLastSeq
  if opts.expectLastSubjectSeq.isSome:
    let n = opts.expectLastSubjectSeq.get
    if n == 0: o.expectNoMessage = true else: o.expectLastSubjectSeq = n
  let s = js_PublishMsg(addr ack, j.handle, m, addr o, addr ec)
  if s != NATS_OK: fail(s, "publish " & subject, ec, j.nc, [subject])
  if ack == nil: fail(NATS_ERR, "publish " & subject & ": empty answer")
  defer: jsPubAck_Destroy(ack)
  PubAck(stream: $ack.stream, sequence: ack.sequence, duplicate: ack.duplicate)
