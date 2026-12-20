import std/[options, os]
import natsc
proc main() =
  let pki = getEnv("NATSC_PKI")
  let c = connect(ConnectOptions(servers: @[getEnv("NATSC_SERVER")], tls: TlsOptions(caFile: pki & "/ca.pem"),
    credentials: Credentials(credsFile: pki & "/app.creds")))
  let kv = c.jetStream().createKeyValue(KvConfig(bucket: "consumer"))
  kv.put("k", "v")
  doAssert kv.latest("k").get.value == "v"
  c.jetStream().deleteKeyValue("consumer")
if getEnv("NATSC_SERVER") != "": main()
else: echo "no server given: only that it links and starts, nats.c ", libraryVersion()
shutdownLibrary()
echo "consumer: ok"
