version       = "0.1.0"
author        = "Accodeing"
description   = "NATS core, JetStream KV and Object Store for Nim, on the official C client (nats.c)"
license       = "MIT"
srcDir        = "src"
installExt    = @["nim", "c", "sh"]

requires "nim >= 2.4.4"

task natsclib, "Fetch and build the pinned nats.c into vendor/":
  exec "sh src/natsc/build-natsc.sh"

task test, "Build everything, start the test cluster, run every test, stop the cluster":
  exec "sh test.sh"
