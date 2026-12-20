## Name checks, handle ownership, version. Needs no server.
import common
import natsc/errors
template refused(body: untyped): bool =
  (try: (body; false) except InvalidName: true)
for s in ["a", "ref.example.com.production", "a-b_c/d\\e=f", "9"]: expect not refused(checkKey(s)), "key accepted: " & s
for s in ["", ".a", "a.", "a..b", "a b", "a*", ">", "å", "a\0b", "a\nb"]: expect refused(checkKey(s)), "key refused: " & escape(s)
for s in ["deploy", "site-a_b"]: expect not refused(checkBucket(s)), "bucket accepted: " & s
for s in ["", "a.b", "a b", "a/b", ">", "å"]: expect refused(checkBucket(s)), "bucket refused: " & escape(s)
for s in [">", "*", "ref.*.production", "ref.>", "a"]: expect not refused(checkPattern(s)), "pattern accepted: " & s
for s in ["", "a.>.b", "a*", "a..b", ".>", "a b"]: expect refused(checkPattern(s)), "pattern refused: " & escape(s)
for s in ["", "a b", "a\r\nPUB x 0", ".a", "a..b", "a\0"]: expect refused(checkSubject(s)), "subject refused: " & escape(s)

expect libraryVersion() == "3.15.0", "nats.c is the pinned version, " & libraryVersion()
var c: Connection
expect c.state == csClosed, "an unset connection counts as closed"
discard raises(ConnectionClosed, "using it"): c.publish("a", "b")
c.close(); c.close()
discard raises(InvalidName, "no servers"): discard connect(ConnectOptions())
discard raises(InvalidName, "two kinds of credentials"):
  discard connect(ConnectOptions(servers: @["nats://x"], credentials: Credentials(credsFile: "a", user: "b")))
finish()
