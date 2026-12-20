## Typed exceptions, and the helpers the other modules share.
import std/[monotimes, strutils, times]
import raw

type
  NatsError* = object of CatchableError
    status*: NatsStatus         ## what nats.c returned
    jsErr*: JsErrCode           ## the JetStream server's error code, 0 if it sent none
  RequestTimeout* = object of NatsError
    ## No answer in time. A write may still have been applied, or be applied later.
  NoResponders* = object of NatsError
    ## Nobody listens on the subject. For JetStream: no leader at the moment (also when
    ## the server says "temporarily unavailable"), or no JetStream.
  NotFound* = object of NatsError         ## no such key, object, bucket or stream
  StaleRevision* = object of NatsError    ## compare-and-swap lost: the key has moved on
  UndecidedWrite* = object of NatsError   ## it is not known whether the write has been applied
  KeyExists* = object of NatsError        ## create found a live value
  CorruptObject* = object of NatsError    ## content does not match the stored digest
  ObjectReplaced* = object of NatsError   ## the version being read was replaced or deleted
  IncompleteObject* = object of NatsError ## the object is recorded, but not all of its chunks are stored
  NotPermitted* = object of NatsError     ## the user may not publish or subscribe there
  ConnectFailed* = object of NatsError    ## no server accepted the connection
  ConnectionClosed* = object of NatsError ## the connection is closed for good
  InvalidName* = object of NatsError      ## bad subject, key, bucket or object name

proc code*(s: NatsStatus): int = s.cint.int
proc code*(e: JsErrCode): int = e.cint.int

proc ctext(p: pointer): string = $cast[cstring](p)

proc lastErrorText*(s: NatsStatus): string =
  ## nats.c's text for an error this thread just got. Some failure paths record
  ## none and leave an older error behind, so it is only used when the status
  ## recorded with it is the one just returned.
  var recorded: NatsStatus
  let t = nats_GetLastError(addr recorded)
  if t != nil and recorded == s: $t else: ""

proc connError*(nc: ptr natsConnection): tuple[status: NatsStatus, text: string] =
  var buf: array[512, char]
  result.status = natsConnection_ReadLastError(nc, cast[cstring](addr buf), csize_t(buf.len))
  result.text = ctext(addr buf)

proc fail*(s: NatsStatus, what: string, jsErr = JsErrCode(0), nc: ptr natsConnection = nil,
           subjects: openArray[string] = [], fromReply = false) {.noreturn.} =
  ## Raise the exception type that fits. `subjects` are the subject prefixes the
  ## call published to: the server reports a missing permission on the side, not
  ## as a reply (conn.c:3180), so to nats.c it looks like a timeout.
  ## `fromReply`: the error was read from an answer here, so nats.c has no text for it.
  let text = if fromReply: "" else: lastErrorText(s)
  var msg = what & ": " & $s
  if jsErr.code != 0: msg.add " (JetStream error " & $jsErr & ")"
  if text.len > 0: msg.add " [" & text & "]"
  template raiseAs(T: typedesc, st: NatsStatus) =
    let e = newException(T, msg)
    e.status = st
    e.jsErr = jsErr
    raise e
  if jsErr == JSStreamWrongLastSequenceErr: raiseAs(StaleRevision, s)
  # 10164 is what a key answers while an earlier write to it has no quorum yet.
  if jsErr == JSStreamWrongLastSequenceConstantErr: raiseAs(UndecidedWrite, s)
  if s == NATS_TIMEOUT and nc != nil:
    let (cs, ct) = connError(nc)
    if cs == NATS_NOT_PERMITTED:
      var mine = "\"_INBOX." in ct
      for p in subjects:
        if "\"" & p in ct or "'" & p in ct: mine = true
      if mine:
        msg.add " [" & ct & "]"
        raiseAs(NotPermitted, NATS_NOT_PERMITTED)
  if s == NATS_TIMEOUT: raiseAs(RequestTimeout, s)
  # Without a leader JetStream answers with this, sometimes only as text (jsm.c:3503).
  if jsErr == JSClusterNotAvailErr or "JetStream system temporarily unavailable" in text: raiseAs(NoResponders, s)
  if s == NATS_NO_RESPONDERS: raiseAs(NoResponders, s)
  if s == NATS_NOT_FOUND: raiseAs(NotFound, s)
  if s == NATS_NOT_PERMITTED: raiseAs(NotPermitted, s)
  if s == NATS_CONNECTION_CLOSED: raiseAs(ConnectionClosed, s)
  # nats.c gives a digest mismatch no status of its own (object.c:2306, object.h:21).
  if s == NATS_ERR and "digests do not match" in text: raiseAs(CorruptObject, s)
  raiseAs(NatsError, s)

proc check*(s: NatsStatus, what: string, nc: ptr natsConnection = nil, subjects: openArray[string] = []) {.inline.} =
  if s != NATS_OK: fail(s, what, nc = nc, subjects = subjects)

proc invalid*(what: string) {.noreturn.} =
  let e = newException(InvalidName, what)
  e.status = NATS_INVALID_ARG
  raise e

# ---- names. nats.c checks these only inside the calls this package cannot use.

proc checkSubject*(s: string) =
  ## A space or line break in a subject would be read as part of the protocol.
  if s.len == 0: invalid("empty subject")
  for c in s:
    if c <= ' ' or c == '\x7f': invalid("invalid character in subject " & escape(s))
  if s[0] == '.' or s[^1] == '.' or ".." in s: invalid("empty token in subject " & escape(s))

proc checkBucket*(s: string) =
  ## Same rule as nats_validBucketName, util.c:2730.
  if s.len == 0: invalid("empty bucket name")
  for c in s:
    if c notin {'a'..'z', 'A'..'Z', '0'..'9', '_', '-'}: invalid("invalid bucket name " & escape(s))

const keyChars = {'a'..'z', 'A'..'Z', '0'..'9', '_', '-', '/', '\\', '=', '.'}

proc checkKey*(s: string) =
  ## Same rule as validKey, kv.c:459.
  if s.len == 0: invalid("empty key")
  for c in s:
    if c notin keyChars: invalid("invalid key " & escape(s))
  if s[0] == '.' or s[^1] == '.' or ".." in s: invalid("invalid key " & escape(s))

proc checkPattern*(s: string) =
  ## A key in which a whole token may be `*` and the last one `>`. nats.c only
  ## checks that a watch pattern is not empty (kv.c, kvStore_WatchMulti).
  let tokens = s.split('.')
  for i, t in tokens:
    if t == "*" or (t == ">" and i == tokens.high): continue
    if t.len == 0: invalid("invalid key pattern " & escape(s))
    for c in t:
      if c notin keyChars: invalid("invalid key pattern " & escape(s))

# ---- bytes and time

proc raw*(s: openArray[char]): pointer =
  if s.len == 0: nil else: cast[pointer](unsafeAddr s[0])

proc clen*(n: int): cint =
  if n > int(high(cint)): invalid("more than 2 GB in one call")
  cint(n)

proc copyBytes*(p: pointer, n: int): string =
  result = newString(n)
  if n > 0: copyMem(addr result[0], p, n)

proc orNil*(s: string): cstring =
  if s.len == 0: nil else: cstring(s)

type Deadline* = distinct MonoTime

proc deadline*(ms: int): Deadline = Deadline(getMonoTime() + initDuration(milliseconds = ms))
proc left*(d: Deadline): int64 =
  ## Milliseconds left, at least 1: nats.c rejects 0 and reads some zeros as "default".
  max(1'i64, (MonoTime(d) - getMonoTime()).inMilliseconds)
proc passed*(d: Deadline): bool = getMonoTime() >= MonoTime(d)
