## TLS, credentials, NKeys, refused and changed credentials, permissions.
import std/net
import common

proc plainServer(port: ptr Port) {.thread.} =
  ## A server that does not offer TLS.
  let s = newSocket()
  s.setSockOpt(OptReuseAddr, true)
  s.bindAddr(Port(0), "127.0.0.1")
  port[] = s.getLocalAddr()[1]
  s.listen()
  var c: Socket
  s.accept(c)
  try:
    c.send("INFO {\"server_id\":\"x\",\"version\":\"2.15.2\",\"max_payload\":1048576,\"headers\":true}\r\n")
    var line = c.recvLine(timeout = 2000)
    {.gcsafe.}: expect "CONNECT" notin line, "credentials were not sent in the clear"
  except CatchableError: discard
  c.close(); s.close()

proc main() =
  block:
    let c = connect(options())
    expect c.isConnected, "TLS and a .creds file"
  block:
    var o = options()
    o.tls = TlsOptions(caPem: readFile(pki / "ca.pem"))
    let creds = readFile(o.credentials.credsFile).splitLines
    var jwt, seed = ""
    for i, l in creds:
      if "BEGIN NATS USER JWT" in l: jwt = creds[i + 1]
      if "BEGIN USER NKEY SEED" in l: seed = creds[i + 1]
    o.credentials = Credentials(jwt: jwt, seed: seed)
    let c = connect(o)
    expect c.isConnected, "CA, JWT and seed from memory"
    let dir = getTempDir() / "natsc-secure-" & $getCurrentProcessId()
    createDir(dir)
    writeFile(dir / "user.jwt", "-----BEGIN NATS USER JWT-----\n" & jwt & "\n------END NATS USER JWT------\n")
    writeFile(dir / "user.seed", seed & "\n")
    o.credentials = Credentials(jwtFile: dir / "user.jwt", seedFile: dir / "user.seed")
    let d = connect(o)
    expect d.isConnected, "JWT and seed in two files"
    removeDir(dir)
  proc refused(what: string, want: NatsStatus, o: ConnectOptions) =
    try:
      let c = connect(o)
      expect false, what & ": connected"
    except ConnectFailed as e: expect e.status == want, what & ": " & e.msg
  var o = options()
  o.tls = TlsOptions(caFile: pki / "other-ca.pem")
  refused "a certificate from an unknown CA", NATS_SSL_ERROR, o
  o.tls = TlsOptions(caFile: pki / "ca.pem", expectedHost: "other.example")
  refused "a certificate for another host", NATS_SSL_ERROR, o
  o.tls = TlsOptions(enabled: true)
  refused "the test CA against the system's list", NATS_SSL_ERROR, o
  refused "credentials of another operator", NATS_CONNECTION_AUTH_FAILED, options("stranger.creds")
  o = options()
  o.credentials = Credentials()
  refused "no credentials", NATS_CONNECTION_AUTH_FAILED, o
  try:
    let c = connect(options("missing.creds"))
    expect false, "a missing credentials file: connected"
  except ConnectFailed as e: expect true, "a missing credentials file: " & e.msg
  block:
    var port: Port
    var th: Thread[ptr Port]
    createThread(th, plainServer, addr port)
    while port == Port(0): sleep 5
    refused "a server without TLS", NATS_SECURE_CONNECTION_WANTED, options(only = @["nats://127.0.0.1:" & $port.int])
    joinThread(th)

  # NKey and client certificate, on a server of its own.
  o = options(only = @[nkeyServer])
  o.credentials = Credentials(nkey: readFile(pki / "nkey.pub").strip, nkeySeedFile: pki / "nkey.seed")
  o.tls.certFile = pki / "client.pem"
  o.tls.keyFile = pki / "client.key"
  block:
    let c = connect(o)
    expect c.isConnected, "NKey and a client certificate"
  o.tls.certFile = ""
  o.tls.keyFile = ""
  try:
    let c = connect(o)
    expect false, "without the client certificate: connected"
  except ConnectFailed as e: expect true, "without the client certificate: " & e.msg

  # Credentials that go bad and are repaired while the program runs.
  block:
    let file = getTempDir() / "natsc-" & $getCurrentProcessId() & ".creds"
    copyFile(pki / "app.creds", file)
    var o = options(only = @[servers[0]])
    o.credentials.credsFile = file
    let c = connect(o)
    copyFile(pki / "stranger.creds", file)
    cluster("kill", "1"); cluster("revive", "1")
    discard eventually(30_000, "a refused reconnect shows in lastError"): c.lastError.status == NATS_CONNECTION_AUTH_FAILED
    sleep 3000                  # nats.c would have closed it for good by now
    expect c.state in {csReconnecting, csConnecting}, "it keeps trying: " & $c.state & ", " & c.lastError.text
    copyFile(pki / "app.creds", file)
    discard eventually(20_000, "repaired credentials are read again"): c.isConnected
    removeFile(file)
  cluster("heal")

  # A user shaped like the sync sidecar: may read the deploy bucket and one site.
  block:
    let admin = connect(options())
    let ajs = admin.jetStream()
    let akv = freshKv(ajs)
    let ao = freshStore(ajs)
    akv.put(Prod, "b1")
    ao.put("blob/1", "content")
    let c = connect(options("sidecar.creds"))
    let js = c.jetStream(timeoutMs = 2000)
    let kv = js.keyValue(Bucket)
    let store = js.objectStore(Site)
    var w = kv.watch()
    let now = w.readCurrent()
    expect now.len == 1 and now[0].value == "b1", "sidecar: reads a watch until current"
    akv.put(Prod, "b2")
    expect w.next(3000).entry.value == "b2", "sidecar: gets changes"
    expect kv.get(Prod).value == "b2" and kv.latest(Prod).get.value == "b2", "sidecar: get and latest"
    expect store.get("blob/1", waitForMs = 2000) == "content" and store.exists("blob/1") and store.list().len == 1, "sidecar: reads objects"
    let hints = c.subscribe("hint.example.com")
    c.flush()
    admin.publish("hint.example.com", "h")
    expect hints.next(2000).isSome, "sidecar: gets hints"
    let s = getMonoTime()
    let msg = raises(NotPermitted, "sidecar: a write"): kv.put(Prod, "x")
    expect "$KV." in msg, "and the message names the subject (" & $int(ms(s)) & " ms)"
    let s2 = getMonoTime()
    discard raises(NotPermitted, "sidecar: a settled write"): kv.compareAndSwapSettled(Prod, "x", 2)
    expect ms(s2) < 5000, "does not go on for its 30 seconds"
    discard raises(NotPermitted, "sidecar: an object put"): store.put("blob/2", "x", timeoutMs = 2000)
    discard raises(NotPermitted, "sidecar: a bucket it may not see"): discard js.keyValue("other")
    expect akv.get(Prod).value == "b2", "nothing was written"
    akv.delete("gone"); sleep 50
    discard raises(NotPermitted, "sidecar: purging delete markers"): kv.purgeDeletes(0)
    expect akv.latest("gone").isSome, "the marker is still there"
    let j = connect(options("janitor.creds"))
    let jjs = j.jetStream(timeoutMs = 2000)
    let jkv = jjs.keyValue(Bucket)
    expect jkv.purgeDeletes(0) == 1 and akv.latest("gone").isNone, "janitor: may purge them"
    discard raises(NotPermitted, "janitor: a write"): jkv.put(Prod, "x")
main()
finish()
