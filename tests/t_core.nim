## Core NATS: publish, subscribe, queue groups, request and reply.
import common
proc answer(c: ptr Connection) {.thread.} =
  block:
    let s = c[].subscribe("ask")
    c[].flush()
    for i in 1..2:
      let m = s.next(5000)
      if m.isSome: c[].respond(m.get, "re: " & m.get.data)
  releaseThread()
proc main() =
  var c = connect(options())
  expect c.isConnected and c.connectedUrl.len > 0 and c.reconnects == 0, "connected to " & c.connectedUrl
  expect c.maxPayload == 1024 * 1024, "max payload " & $c.maxPayload
  let s = c.subscribe("hint.>")
  let binary = "\0\1\255 text"
  c.publish("hint.example.com", binary)
  let m = s.next(2000)
  expect m.isSome and m.get.subject == "hint.example.com" and m.get.data == binary and m.get.reply == "", "subject and binary payload arrive"
  c.publish("hint.empty", "", reply = "back")
  let e = s.next(2000)
  expect e.isSome and e.get.data == "" and e.get.reply == "back", "empty payload and reply subject arrive"
  let t = getMonoTime()
  expect s.next(200).isNone and ms(t) in 150.0..1000.0, "no message: none after the timeout"
  let q1 = c.subscribe("work", queue = "q")
  let q2 = c.subscribe("work", queue = "q")
  for i in 1..20: c.publish("work", $i)
  c.flush()
  var n = 0
  while q1.next(100).isSome: inc n
  while q2.next(100).isSome: inc n
  expect n == 20, "a queue group gets each message once"
  var th: Thread[ptr Connection]
  createThread(th, answer, addr c)
  discard eventually(5000, "request gets its reply"): c.request("ask", "one", 1000).data == "re: one"
  expect c.request("ask", "two").data == "re: two", "and another"
  joinThread(th)
  let r = getMonoTime()
  discard raises(NoResponders, "request without a listener"): discard c.request("nobody", "x")
  expect ms(r) < 1000, "at once"
  discard raises(InvalidName, "a subject with a line break"): c.publish("a\r\nPUB b 0\r\n", "")
  discard raises(NatsError, "a payload over the limit"): c.publish("a", repeat('x', c.maxPayload + 1))
  block:
    let slow = c.subscribe("flood")
    slow.setPendingLimits(10, -1)
    for i in 1..1000: c.publish("flood", "x")
    c.flush()
    var dropped = false
    for i in 1..20:
      try: (if slow.next(100).isNone: break)
      except NatsError as e: dropped = e.status == NATS_SLOW_CONSUMER
    expect dropped, "dropped messages are reported as a slow consumer"
  block:
    var d = connect(options())
    let s = d.subscribe("drained")
    d.publish("drained", "x")
    d.drain()
    expect s.next(2000).isSome, "drain still delivers what has arrived"
    try:
      while s.next(2000).isSome: discard
    except NatsError: discard     # the reader is told the subscription is over
    discard eventually(5000, "then closes the connection"): d.state == csClosed
main()
finish()
