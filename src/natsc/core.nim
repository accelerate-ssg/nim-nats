## Core NATS: publish, subscribe, request and reply. Nothing is stored.
import std/options
import raw, errors, connection

type
  Message* = object
    subject*, reply*, data*: string
  Subscription* = object
    ## Owns a subscription. Cannot be copied. One thread should read it.
    sub: ptr natsSubscription

proc close*(s: var Subscription) =
  ## Unsubscribe. Also happens when `s` goes out of scope.
  let p = s.sub
  s.sub = nil
  if p != nil: natsSubscription_Destroy(p)
proc `=destroy`*(s: Subscription) =
  if s.sub != nil: natsSubscription_Destroy(s.sub)
proc `=wasMoved`*(s: var Subscription) {.inline.} = s.sub = nil
proc `=copy`*(a: var Subscription, b: Subscription) {.error: "a Subscription has one owner".}
proc `=dup`*(s: Subscription): Subscription {.error: "a Subscription has one owner".}

proc toMessage(m: ptr natsMsg): Message =
  Message(subject: $natsMsg_GetSubject(m), reply: (let r = natsMsg_GetReply(m); if r == nil: "" else: $r),
          data: copyBytes(natsMsg_GetData(m), natsMsg_GetDataLength(m)))

proc publish*(c: Connection, subject: string, data: openArray[char], reply = "") =
  ## Hand a message to the connection. It is sent shortly after; there is no
  ## confirmation, and while disconnected it waits in a buffer. See `flush`.
  checkSubject(subject)
  if reply.len == 0:
    check natsConnection_Publish(c.handle, cstring(subject), raw(data), data.len.clen), "publish " & subject
  else:
    checkSubject(reply)
    check natsConnection_PublishRequest(c.handle, cstring(subject), cstring(reply), raw(data), data.len.clen), "publish " & subject

proc subscribe*(c: Connection, subject: string, queue = ""): Subscription =
  ## Subscribe. Subscribers with the same `queue` share the messages. The server
  ## may not have the subscription yet when this returns; `flush` makes sure.
  checkSubject(subject)
  if queue.len == 0:
    check natsConnection_SubscribeSync(addr result.sub, c.handle, cstring(subject)), "subscribe " & subject
  else:
    checkSubject(queue)
    check natsConnection_QueueSubscribeSync(addr result.sub, c.handle, cstring(subject), cstring(queue)), "subscribe " & subject

proc setPendingLimits*(s: Subscription, messages, bytes: int) =
  ## How much may wait unread before messages are dropped; -1 for no limit.
  check natsSubscription_SetPendingLimits(s.sub, messages.clen, bytes.clen), "pending limits"

proc next*(s: Subscription, timeoutMs: int): Option[Message] =
  ## The next message, or none when the time is up. Raises `NatsError` with status
  ## NATS_SLOW_CONSUMER once after messages have been dropped.
  if s.sub == nil: fail(NATS_ILLEGAL_STATE, "the subscription is closed")
  var m: ptr natsMsg
  let st = natsSubscription_NextMsg(addr m, s.sub, max(1, timeoutMs))
  if st == NATS_TIMEOUT: return none(Message)
  check st, "next message"
  defer: natsMsg_Destroy(m)
  some(toMessage(m))

proc request*(c: Connection, subject: string, data: openArray[char], timeoutMs = 5000): Message =
  ## Publish and wait for one reply. Raises `NoResponders` at once if nobody listens.
  checkSubject(subject)
  var m: ptr natsMsg
  check natsConnection_Request(addr m, c.handle, cstring(subject), raw(data), data.len.clen, max(1, timeoutMs)),
    "request " & subject, c.handle, [subject]
  defer: natsMsg_Destroy(m)
  toMessage(m)

proc respond*(c: Connection, request: Message, data: openArray[char]) =
  ## Answer a message received through a subscription.
  if request.reply.len == 0: invalid("the message does not ask for a reply")
  c.publish(request.reply, data)
