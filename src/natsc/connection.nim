## Connections: options, TLS, credentials, state, shutdown.
import std/strutils
import raw, errors

type
  TlsOptions* = object
    ## Setting any field, or a `tls://` server, makes TLS required. The server's
    ## certificate and host name are always verified.
    enabled*: bool
    caFile*: string             ## trusted CA certificates, PEM; empty for the system's
    caPem*: string              ## the same, as text
    certFile*, keyFile*: string ## client certificate chain and key, PEM
    expectedHost*: string       ## name to look for in the certificate instead of the URL's host

  Credentials* = object
    ## Use one of the four groups. Files are read again on every reconnect, so a
    ## replaced file is picked up.
    credsFile*: string          ## a .creds file: user JWT and NKey seed
    jwtFile*, seedFile*: string ## the same in two files
    jwt*, seed*: string         ## the same from memory
    nkey*, nkeySeedFile*: string ## public user NKey, and the file with its seed
    user*, password*: string

  ConnectOptions* = object
    servers*: seq[string]
    name*: string               ## shown in the server's monitoring
    tls*: TlsOptions
    credentials*: Credentials
    connectTimeoutMs* = 2000    ## per server
    reconnectWaitMs* = 250      ## pause before trying the same server again
    reconnectJitterMs* = 100    ## random addition to it
    maxReconnects* = -1         ## tries per server; -1 is for ever (nats.c: 60, then closed for good)
    giveUpOnAuthError* = false
      ## nats.c closes a connection for good when a server refuses it twice with the
      ## same error (conn.c:3204). That would end a follower over a short credentials
      ## mix-up, so here it keeps trying. See `lastError` for the reason.
    pingIntervalMs* = 5000      ## nats.c: two minutes
    maxPingsOut* = 2            ## unanswered pings before the connection counts as lost
    useDiscoveredServers* = true ## also reconnect to servers the cluster announces
    randomize* = true           ## try the servers in random order
    printAsyncErrors* = false   ## let nats.c print background errors to stderr

  ConnState* = enum
    csDisconnected, csConnecting, csConnected, csReconnecting, csDraining, csClosed

  Connection* = object
    ## Owns a connection. Cannot be copied. Safe to use from several threads at once.
    nc: ptr natsConnection

proc close*(c: var Connection) =
  ## Close now. Also happens when `c` goes out of scope.
  let p = c.nc
  c.nc = nil
  if p != nil: natsConnection_Destroy(p)
proc `=destroy`*(c: Connection) =
  if c.nc != nil: natsConnection_Destroy(c.nc)
proc `=wasMoved`*(c: var Connection) {.inline.} = c.nc = nil
proc `=copy`*(a: var Connection, b: Connection) {.error: "a Connection has one owner: move it or pass it as a parameter".}
proc `=dup`*(c: Connection): Connection {.error: "a Connection has one owner: move it or pass it as a parameter".}

proc handle*(c: Connection): ptr natsConnection =
  ## For this package's own modules.
  if c.nc == nil:
    let e = newException(ConnectionClosed, "the connection is closed")
    e.status = NATS_CONNECTION_CLOSED
    raise e
  c.nc

proc applyTls(o: ptr natsOptions, t: TlsOptions) =
  if not (t.enabled or t.caFile.len > 0 or t.caPem.len > 0 or t.certFile.len > 0 or t.expectedHost.len > 0): return
  check natsOptions_SetSecure(o, true), "TLS"
  if t.caFile.len > 0: check natsOptions_LoadCATrustedCertificates(o, cstring(t.caFile)), "CA file " & t.caFile
  if t.caPem.len > 0: check natsOptions_SetCATrustedCertificates(o, cstring(t.caPem)), "CA certificates"
  if t.certFile.len > 0:
    check natsOptions_LoadCertificatesChain(o, cstring(t.certFile), cstring(t.keyFile)), "client certificate " & t.certFile
  if t.expectedHost.len > 0: check natsOptions_SetExpectedHostname(o, cstring(t.expectedHost)), "expected host"

proc applyCredentials(o: ptr natsOptions, c: Credentials) =
  let groups = ord(c.credsFile.len > 0) + ord(c.jwtFile.len + c.seedFile.len > 0) + ord(c.jwt.len + c.seed.len > 0) +
               ord(c.nkey.len + c.nkeySeedFile.len > 0) + ord(c.user.len > 0)
  if groups > 1: invalid("more than one kind of credentials given")
  # nats.c opens the files only when it connects, and reports a missing one then.
  if c.credsFile.len > 0:
    check natsOptions_SetUserCredentialsFromFiles(o, cstring(c.credsFile), nil), "credentials"
  elif c.jwtFile.len + c.seedFile.len > 0:
    if c.jwtFile.len == 0 or c.seedFile.len == 0: invalid("jwtFile and seedFile go together")
    check natsOptions_SetUserCredentialsFromFiles(o, cstring(c.jwtFile), cstring(c.seedFile)), "credentials"
  elif c.jwt.len + c.seed.len > 0:
    if c.jwt.len == 0 or c.seed.len == 0: invalid("jwt and seed go together")
    let text = "-----BEGIN NATS USER JWT-----\n" & c.jwt.strip & "\n------END NATS USER JWT------\n\n" &
               "-----BEGIN USER NKEY SEED-----\n" & c.seed.strip & "\n------END USER NKEY SEED------\n"
    check natsOptions_SetUserCredentialsFromMemory(o, cstring(text)), "credentials"
  elif c.nkey.len + c.nkeySeedFile.len > 0:
    if c.nkey.len == 0 or c.nkeySeedFile.len == 0: invalid("nkey and nkeySeedFile go together")
    check natsOptions_SetNKeyFromSeed(o, cstring(c.nkey), cstring(c.nkeySeedFile)), "NKey"
  elif c.user.len > 0:
    check natsOptions_SetUserInfo(o, cstring(c.user), cstring(c.password)), "user"

proc connect*(opts: ConnectOptions): Connection =
  ## Connect to one of the servers, or raise `ConnectFailed`.
  if opts.servers.len == 0: invalid("no servers given")
  var o: ptr natsOptions
  check natsOptions_Create(addr o), "options"
  defer: natsOptions_Destroy(o)
  let arr = allocCStringArray(opts.servers)
  defer: deallocCStringArray(arr)
  check natsOptions_SetServers(o, cast[pointer](arr), opts.servers.len.clen), "servers"
  if opts.name.len > 0: check natsOptions_SetName(o, cstring(opts.name)), "name"
  check natsOptions_SetTimeout(o, opts.connectTimeoutMs), "connect timeout"
  check natsOptions_SetMaxReconnect(o, opts.maxReconnects.clen), "max reconnects"
  check natsOptions_SetReconnectWait(o, opts.reconnectWaitMs), "reconnect wait"
  check natsOptions_SetReconnectJitter(o, opts.reconnectJitterMs, opts.reconnectJitterMs), "reconnect jitter"
  check natsOptions_SetIgnoreAuthErrorAbort(o, not opts.giveUpOnAuthError), "auth errors"
  check natsOptions_SetPingInterval(o, opts.pingIntervalMs), "ping interval"
  check natsOptions_SetMaxPingsOut(o, opts.maxPingsOut.clen), "max pings"
  check natsOptions_SetIgnoreDiscoveredServers(o, not opts.useDiscoveredServers), "discovered servers"
  check natsOptions_SetNoRandomize(o, not opts.randomize), "server order"
  if not opts.printAsyncErrors: check NatsStatus(natsc_ignoreAsyncErrors(o)), "error handler"
  applyTls(o, opts.tls)
  applyCredentials(o, opts.credentials)
  let s = natsConnection_Connect(addr result.nc, o)
  if s != NATS_OK:
    let text = lastErrorText(s)
    let e = newException(ConnectFailed, "connect: " & $s & (if text.len > 0: " [" & text & "]" else: ""))
    e.status = s
    raise e

proc connect*(servers: varargs[string]): Connection = connect(ConnectOptions(servers: @servers))

proc state*(c: Connection): ConnState =
  if c.nc == nil: return csClosed
  let s = natsConnection_Status(c.nc)
  if s == NATS_CONN_STATUS_CONNECTED: csConnected
  elif s == NATS_CONN_STATUS_RECONNECTING: csReconnecting
  elif s == NATS_CONN_STATUS_CONNECTING: csConnecting
  elif s == NATS_CONN_STATUS_CLOSED: csClosed
  elif s == NATS_CONN_STATUS_DRAINING_SUBS or s == NATS_CONN_STATUS_DRAINING_PUBS: csDraining
  else: csDisconnected

proc isConnected*(c: Connection): bool = c.state == csConnected

proc reconnects*(c: Connection): int =
  ## How many times the connection has been re-established. It does not tell
  ## whether a watch is behind: in the tests watches fell behind while the count
  ## stayed the same. An open watch carries on by itself, so do not reopen it for this.
  var s: ptr natsStatistics
  check natsStatistics_Create(addr s), "statistics"
  defer: natsStatistics_Destroy(s)
  check natsConnection_GetStats(c.handle, s), "statistics"
  var n: uint64
  check natsStatistics_GetCounts(s, nil, nil, nil, nil, addr n), "statistics"
  int(n)

proc connectedUrl*(c: Connection): string =
  ## The server in use, or "" while not connected.
  var buf: array[512, char]
  if natsConnection_GetConnectedUrl(c.handle, cast[cstring](addr buf), csize_t(buf.len)) == NATS_OK:
    result = $cast[cstring](addr buf)

proc lastError*(c: Connection): tuple[status: NatsStatus, text: string] =
  ## The last background error: refused credentials, a missing permission, a lost socket.
  connError(c.handle)

proc maxPayload*(c: Connection): int = int(natsConnection_GetMaxPayload(c.handle))

proc flush*(c: Connection, timeoutMs = 5000) =
  ## Wait until the server has received everything published so far.
  check natsConnection_FlushTimeout(c.handle, timeoutMs), "flush"

proc drain*(c: Connection, timeoutMs = 5000) =
  ## Stop receiving, let subscriptions be read to the end (call `next` until it
  ## gives none or raises) for at most `timeoutMs`,
  ## send what is buffered, then close. Returns at once; `state`
  ## becomes `csClosed` when it is done.
  check natsConnection_DrainTimeout(c.handle, timeoutMs), "drain"

proc releaseThread*() =
  ## Free what nats.c keeps for the calling thread. Call it last in every thread
  ## that has used this package.
  nats_ReleaseThreadMemory()

proc shutdownLibrary*(timeoutMs = 10_000) =
  ## Stop nats.c's threads and free its memory, at the end of the program. Every
  ## handle must be closed or out of scope first; if one is not, this raises
  ## `RequestTimeout`. The package cannot be used afterwards. Does nothing if the
  ## program never came to use it.
  nats_ReleaseThreadMemory()
  let s = nats_CloseAndWait(timeoutMs)
  if s != NATS_NOT_INITIALIZED: check s, "shutdown: a handle or a thread is still in use"

proc libraryVersion*(): string = $nats_GetVersion()
