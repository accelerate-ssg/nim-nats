## Shared by the tests: the secured cluster, a log with times, and PASS/FAIL.
import std/[monotimes, options, os, osproc, strutils, times]
import natsc
export natsc, monotimes, options, os, strutils, times

const
  Bucket* = "deploy"
  Site* = "site-example_com"
  Prod* = "ref.example.com.production"
let
  here = currentSourcePath().parentDir
  pki* = getEnv("NATSC_PKI", here / "cluster" / "pki")
  servers* = getEnv("NATSC_SERVERS", "nats://127.0.0.1:15222,nats://127.0.0.1:15223,nats://127.0.0.1:15224").split(',')
  nkeyServer* = getEnv("NATSC_NKEY_SERVER", "nats://127.0.0.1:15225")
  ctl = getEnv("NATSC_CTL")     # set inside a container: see `serve` in cluster.sh
  t0 = getMonoTime()
var failures* = 0

proc ms*(since: MonoTime): float = (getMonoTime() - since).inMicroseconds.float / 1000
proc log*(s: string) =
  echo align(formatFloat(ms(t0) / 1000, ffDecimal, 3), 8), "  ", s
  flushFile(stdout)
proc expect*(ok: bool, what: string) =
  log((if ok: "PASS  " else: "FAIL  ") & what)
  if not ok: inc failures

template raises*(E: typedesc, what: string, body: untyped): string =
  ## Expect exactly this exception type; gives its message.
  var got = ""
  try:
    body
    expect false, what & ": expected " & $E & ", nothing was raised"
  except CatchableError as e:
    got = e.msg
    expect e of E and $e.name == $E, what & " raises " & $E & (if $e.name == $E: "" else: ", got " & $e.name) & ": " & e.msg
  got

proc cluster*(args: varargs[string]): string {.discardable.} =
  ## Kill and revive servers. From a container, through the host's `cluster.sh serve`.
  if ctl == "":
    let (o, rc) = execCmdEx(quoteShell(here / "cluster" / "cluster.sh") & " " & args.join(" "))
    if rc != 0: quit("cluster " & args.join(" ") & " failed: " & o, 2)
    return o.strip
  removeFile(ctl / "ack")
  writeFile(ctl / "req.tmp", args.join(" "))
  moveFile(ctl / "req.tmp", ctl / "req")
  let s = getMonoTime()
  while not fileExists(ctl / "ack"):
    if ms(s) > 90_000: quit("cluster " & args.join(" ") & ": no answer from the host", 2)
    sleep 10
  let o = readFile(ctl / "out").strip
  if readFile(ctl / "ack").strip != "0": quit("cluster " & args.join(" ") & " failed: " & o, 2)
  o

proc options*(creds = "app.creds", only: seq[string] = @[]): ConnectOptions =
  ConnectOptions(servers: (if only.len > 0: only else: servers), tls: TlsOptions(caFile: pki / "ca.pem"),
    credentials: Credentials(credsFile: pki / creds), useDiscoveredServers: false)

proc freshKv*(js: JetStream, history = 1): KeyValue =
  try: js.deleteKeyValue(Bucket) except NotFound: discard
  js.createKeyValue(KvConfig(bucket: Bucket, replicas: 3, history: history))
proc freshStore*(js: JetStream): ObjectStore =
  try: js.deleteObjectStore(Site) except NotFound: discard
  js.createObjectStore(ObjectStoreConfig(bucket: Site, replicas: 3))

template eventually*(limitMs: int, what: string, cond: untyped): float =
  ## Wait for a condition; gives how long it took.
  let s = getMonoTime()
  var ok = false
  while true:
    ok = (try: cond except NatsError: false)
    if ok or ms(s) > limitMs.float: break
    sleep 5
  let took = ms(s)
  expect ok, what & " (" & $int(took) & " ms)"
  took

proc rssKb*(): int =
  ## Memory this process holds.
  when defined(linux):
    for l in lines("/proc/self/status"):
      if l.startsWith("VmRSS:"): return parseInt(l.splitWhitespace[1])
  else: parseInt(execProcess("ps -o rss= -p " & $getCurrentProcessId()).strip)

proc finish*() =
  ## Every handle must be gone by now; a leaked one makes this time out.
  try:
    shutdownLibrary()
    expect true, "the library shut down, nothing leaked"
  except NatsError as e: expect false, e.msg
  echo if failures == 0: "RESULT: PASS" else: "RESULT: FAIL (" & $failures & ")"
  quit(if failures == 0: 0 else: 1)
