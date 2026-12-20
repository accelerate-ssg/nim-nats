## Raw bindings to the part of nats.c this package uses. Struct layouts, enum
## values and constants come from the real nats.h; only the fields used are named.
## Programs should import `natsc`, not this.
import std/os

const
  here = currentSourcePath().parentDir
  natscPrefix {.strdefine.} = here.parentDir.parentDir / "vendor" / ("natsc-" & hostOS & "-" & hostCPU)
    ## Where build-natsc.sh installed nats.c.
  natscOpenssl {.strdefine.} = (
    if not defined(macosx): ""
    elif defined(arm64): "/opt/homebrew/opt/openssl@3"
    else: "/usr/local/opt/openssl@3")
    ## OpenSSL prefix, or empty to use the system's own library path.

when not fileExists(natscPrefix / "include" / "nats" / "nats.h"):
  {.error: "nats.c not found in " & natscPrefix & ". Build it with " & here / "build-natsc.sh" &
    " [prefix] and, unless that is the default place, compile with -d:natscPrefix=<prefix>.".}

{.passC: "-I" & quoteShell(natscPrefix / "include").}
{.passL: quoteShell(natscPrefix / "lib" / "libnats_static.a").}
when natscOpenssl.len > 0: {.passL: "-L" & quoteShell(natscOpenssl / "lib").}
{.passL: "-lssl -lcrypto -lpthread".}
when defined(linux): {.passL: "-lrt".}
{.compile: "ignore_errors.c".}

{.push header: "nats/nats.h".}
type
  NatsStatus* {.importc: "natsStatus".} = distinct cint
  JsErrCode* {.importc: "jsErrCode".} = distinct cint
  ConnStatus* {.importc: "natsConnStatus".} = distinct cint
  KvOperation* {.importc: "kvOperation".} = distinct cint
  StorageType* {.importc: "jsStorageType".} = distinct cint
  natsOptions* {.importc, incompleteStruct.} = object
  natsConnection* {.importc, incompleteStruct.} = object
  natsStatistics* {.importc, incompleteStruct.} = object
  natsSubscription* {.importc, incompleteStruct.} = object
  natsMsg* {.importc, incompleteStruct.} = object
  jsCtx* {.importc, incompleteStruct.} = object
  kvStore* {.importc, incompleteStruct.} = object
  kvEntry* {.importc, incompleteStruct.} = object
  kvWatcher* {.importc, incompleteStruct.} = object
  objStore* {.importc, incompleteStruct.} = object
  PutHandle* {.importc: "objStorePut", incompleteStruct.} = object
  GetHandle* {.importc: "objStoreGet", incompleteStruct.} = object
  objStoreWatcher* {.importc, incompleteStruct.} = object
  jsOptions* {.importc, bycopy.} = object
    wait* {.importc: "Wait".}: int64
    maxPending* {.importc: "PublishAsync.MaxPending".}: int64
    stallWait* {.importc: "PublishAsync.StallWait".}: int64
    subjectsFilter* {.importc: "Stream.Info.SubjectsFilter".}: cstring
  jsPubOptions* {.importc, bycopy.} = object
    maxWait* {.importc: "MaxWait".}: int64
    msgId* {.importc: "MsgId".}: cstring
    expectStream* {.importc: "ExpectStream".}: cstring
    expectLastMsgId* {.importc: "ExpectLastMsgId".}: cstring
    expectLastSeq* {.importc: "ExpectLastSeq".}: uint64
    expectLastSubjectSeq* {.importc: "ExpectLastSubjectSeq".}: uint64
    expectNoMessage* {.importc: "ExpectNoMessage".}: bool
  jsPubAck* {.importc, bycopy.} = object
    stream* {.importc: "Stream".}: cstring
    sequence* {.importc: "Sequence".}: uint64
    duplicate* {.importc: "Duplicate".}: bool
  jsStreamConfig* {.importc, bycopy.} = object
    mirror* {.importc: "Mirror".}: pointer
  jsStreamStateSubject* {.importc, bycopy.} = object
    msgs* {.importc: "Msgs".}: uint64
  jsStreamStateSubjects* {.importc, bycopy.} = object
    list* {.importc: "List".}: ptr UncheckedArray[jsStreamStateSubject]
    count* {.importc: "Count".}: cint
  jsStreamInfo* {.importc, bycopy.} = object
    config* {.importc: "Config".}: ptr jsStreamConfig
    subjects* {.importc: "State.Subjects".}: ptr jsStreamStateSubjects
  kvConfig* {.importc, bycopy.} = object
    bucket* {.importc: "Bucket".}: cstring
    description* {.importc: "Description".}: cstring
    maxValueSize* {.importc: "MaxValueSize".}: int32
    history* {.importc: "History".}: uint8
    ttl* {.importc: "TTL".}: int64            ## nanoseconds
    maxBytes* {.importc: "MaxBytes".}: int64
    storage* {.importc: "StorageType".}: StorageType
    replicas* {.importc: "Replicas".}: cint
  kvWatchOptions* {.importc, bycopy.} = object
    metaOnly* {.importc: "MetaOnly".}: bool
    heartbeat* {.importc: "Heartbeat".}: int64 ## nanoseconds
  objStoreConfig* {.importc, bycopy.} = object
    bucket* {.importc: "Bucket".}: cstring
    description* {.importc: "Description".}: cstring
    ttl* {.importc: "TTL".}: int64            ## nanoseconds
    maxBytes* {.importc: "MaxBytes".}: int64
    storage* {.importc: "Storage".}: StorageType
    replicas* {.importc: "Replicas".}: cint
  objStoreMeta* {.importc, bycopy.} = object
    name* {.importc: "Name".}: cstring
    description* {.importc: "Description".}: cstring
  objStoreInfo* {.importc, bycopy.} = object
    meta* {.importc: "Meta".}: objStoreMeta
    nuid* {.importc: "NUID".}: cstring
    size* {.importc: "Size".}: uint64
    modTime* {.importc: "ModTime".}: int64
    chunks* {.importc: "Chunks".}: uint32
    digest* {.importc: "Digest".}: cstring
    deleted* {.importc: "Deleted".}: bool

{.push importc.}
let
  NATS_OK*, NATS_ERR*, NATS_IO_ERROR*, NATS_CONNECTION_CLOSED*, NATS_NO_SERVER*, NATS_STALE_CONNECTION*,
    NATS_CONNECTION_DISCONNECTED*, NATS_CONNECTION_AUTH_FAILED*, NATS_NOT_PERMITTED*, NATS_NOT_FOUND*,
    NATS_INVALID_ARG*, NATS_ILLEGAL_STATE*, NATS_NOT_INITIALIZED*, NATS_SLOW_CONSUMER*, NATS_MAX_PAYLOAD*, NATS_TIMEOUT*,
    NATS_SSL_ERROR*, NATS_NO_RESPONDERS*, NATS_SECURE_CONNECTION_WANTED*: NatsStatus
  JSStreamWrongLastSequenceErr*, JSStreamWrongLastSequenceConstantErr*, JSClusterNotAvailErr*,
    JSStreamNotFoundErr*: JsErrCode
  NATS_CONN_STATUS_DISCONNECTED*, NATS_CONN_STATUS_CONNECTING*, NATS_CONN_STATUS_CONNECTED*,
    NATS_CONN_STATUS_CLOSED*, NATS_CONN_STATUS_RECONNECTING*, NATS_CONN_STATUS_DRAINING_SUBS*,
    NATS_CONN_STATUS_DRAINING_PUBS*: ConnStatus
  kvOp_Delete*, kvOp_Purge*: KvOperation
  js_FileStorage*, js_MemoryStorage*: StorageType

# Out-parameters of enum type, and const char**, are declared `pointer`: Nim emits
# `ptr distinct cint` as int*, which GCC 14 rejects (clang only warns).
proc natsStatus_GetText*(s: NatsStatus): cstring
proc nats_GetLastError*(s: pointer): cstring
proc nats_GetVersion*(): cstring
proc nats_ReleaseThreadMemory*()
proc nats_CloseAndWait*(timeoutMs: int64): NatsStatus

proc natsOptions_Create*(o: ptr ptr natsOptions): NatsStatus
proc natsOptions_Destroy*(o: ptr natsOptions)
proc natsOptions_SetServers*(o: ptr natsOptions, s: pointer, n: cint): NatsStatus
proc natsOptions_SetName*(o: ptr natsOptions, s: cstring): NatsStatus
proc natsOptions_SetUserInfo*(o: ptr natsOptions, user, password: cstring): NatsStatus
proc natsOptions_SetTimeout*(o: ptr natsOptions, ms: int64): NatsStatus
proc natsOptions_SetMaxReconnect*(o: ptr natsOptions, n: cint): NatsStatus
proc natsOptions_SetReconnectWait*(o: ptr natsOptions, ms: int64): NatsStatus
proc natsOptions_SetReconnectJitter*(o: ptr natsOptions, ms, tlsMs: int64): NatsStatus
proc natsOptions_SetPingInterval*(o: ptr natsOptions, ms: int64): NatsStatus
proc natsOptions_SetMaxPingsOut*(o: ptr natsOptions, n: cint): NatsStatus
proc natsOptions_SetNoRandomize*(o: ptr natsOptions, b: bool): NatsStatus
proc natsOptions_SetIgnoreDiscoveredServers*(o: ptr natsOptions, b: bool): NatsStatus
proc natsOptions_SetIgnoreAuthErrorAbort*(o: ptr natsOptions, b: bool): NatsStatus
proc natsOptions_SetSecure*(o: ptr natsOptions, b: bool): NatsStatus
proc natsOptions_LoadCATrustedCertificates*(o: ptr natsOptions, file: cstring): NatsStatus
proc natsOptions_SetCATrustedCertificates*(o: ptr natsOptions, pem: cstring): NatsStatus
proc natsOptions_LoadCertificatesChain*(o: ptr natsOptions, cert, key: cstring): NatsStatus
proc natsOptions_SetExpectedHostname*(o: ptr natsOptions, host: cstring): NatsStatus
proc natsOptions_SetUserCredentialsFromFiles*(o: ptr natsOptions, creds, seed: cstring): NatsStatus
proc natsOptions_SetUserCredentialsFromMemory*(o: ptr natsOptions, creds: cstring): NatsStatus
proc natsOptions_SetNKeyFromSeed*(o: ptr natsOptions, publicKey, seedFile: cstring): NatsStatus

proc natsConnection_Connect*(c: ptr ptr natsConnection, o: ptr natsOptions): NatsStatus
proc natsConnection_Status*(c: ptr natsConnection): ConnStatus
proc natsConnection_GetConnectedUrl*(c: ptr natsConnection, buf: cstring, n: csize_t): NatsStatus
proc natsConnection_ReadLastError*(c: ptr natsConnection, buf: cstring, n: csize_t): NatsStatus
proc natsConnection_GetMaxPayload*(c: ptr natsConnection): int64
proc natsConnection_GetStats*(c: ptr natsConnection, s: ptr natsStatistics): NatsStatus
proc natsConnection_FlushTimeout*(c: ptr natsConnection, ms: int64): NatsStatus
proc natsConnection_DrainTimeout*(c: ptr natsConnection, ms: int64): NatsStatus
proc natsConnection_Destroy*(c: ptr natsConnection)
proc natsStatistics_Create*(s: ptr ptr natsStatistics): NatsStatus
proc natsStatistics_GetCounts*(s: ptr natsStatistics, inMsgs, inBytes, outMsgs, outBytes, reconnects: ptr uint64): NatsStatus
proc natsStatistics_Destroy*(s: ptr natsStatistics)

proc natsConnection_Publish*(c: ptr natsConnection, subj: cstring, data: pointer, n: cint): NatsStatus
proc natsConnection_PublishRequest*(c: ptr natsConnection, subj, reply: cstring, data: pointer, n: cint): NatsStatus
proc natsConnection_Request*(m: ptr ptr natsMsg, c: ptr natsConnection, subj: cstring, data: pointer, n: cint, ms: int64): NatsStatus
proc natsConnection_SubscribeSync*(s: ptr ptr natsSubscription, c: ptr natsConnection, subj: cstring): NatsStatus
proc natsConnection_QueueSubscribeSync*(s: ptr ptr natsSubscription, c: ptr natsConnection, subj, queue: cstring): NatsStatus
proc natsSubscription_NextMsg*(m: ptr ptr natsMsg, s: ptr natsSubscription, ms: int64): NatsStatus
proc natsSubscription_SetPendingLimits*(s: ptr natsSubscription, msgs, bytes: cint): NatsStatus
proc natsSubscription_Destroy*(s: ptr natsSubscription)
proc natsMsg_Create*(m: ptr ptr natsMsg, subj, reply: cstring, data: pointer, n: cint): NatsStatus
proc natsMsg_GetSubject*(m: ptr natsMsg): cstring
proc natsMsg_GetReply*(m: ptr natsMsg): cstring
proc natsMsg_GetData*(m: ptr natsMsg): pointer
proc natsMsg_GetDataLength*(m: ptr natsMsg): cint
proc natsMsg_GetSequence*(m: ptr natsMsg): uint64
proc natsMsg_GetTime*(m: ptr natsMsg): int64
proc natsMsg_Destroy*(m: ptr natsMsg)
proc natsMsgHeader_Set*(m: ptr natsMsg, key, value: cstring): NatsStatus
proc natsMsgHeader_Get*(m: ptr natsMsg, key: cstring, value: pointer): NatsStatus

proc jsOptions_Init*(o: ptr jsOptions): NatsStatus
proc natsConnection_JetStream*(js: ptr ptr jsCtx, c: ptr natsConnection, o: ptr jsOptions): NatsStatus
proc jsCtx_Destroy*(js: ptr jsCtx)
proc jsPubOptions_Init*(o: ptr jsPubOptions): NatsStatus
proc js_PublishMsg*(ack: ptr ptr jsPubAck, js: ptr jsCtx, m: ptr natsMsg, o: ptr jsPubOptions, e: pointer): NatsStatus
proc jsPubAck_Destroy*(a: ptr jsPubAck)
proc js_GetLastMsg*(m: ptr ptr natsMsg, js: ptr jsCtx, stream, subj: cstring, o: ptr jsOptions, e: pointer): NatsStatus
proc js_GetStreamInfo*(i: ptr ptr jsStreamInfo, js: ptr jsCtx, stream: cstring, o: ptr jsOptions, e: pointer): NatsStatus
proc jsStreamInfo_Destroy*(i: ptr jsStreamInfo)

proc kvConfig_Init*(c: ptr kvConfig): NatsStatus
proc js_CreateKeyValue*(kv: ptr ptr kvStore, js: ptr jsCtx, c: ptr kvConfig): NatsStatus
proc js_KeyValue*(kv: ptr ptr kvStore, js: ptr jsCtx, bucket: cstring): NatsStatus
proc js_DeleteKeyValue*(js: ptr jsCtx, bucket: cstring): NatsStatus
proc kvStore_Bucket*(kv: ptr kvStore): cstring
proc kvStore_Destroy*(kv: ptr kvStore)
proc kvStore_Get*(e: ptr ptr kvEntry, kv: ptr kvStore, key: cstring): NatsStatus
proc kvEntry_Key*(e: ptr kvEntry): cstring
proc kvEntry_Value*(e: ptr kvEntry): pointer
proc kvEntry_ValueLen*(e: ptr kvEntry): cint
proc kvEntry_Revision*(e: ptr kvEntry): uint64
proc kvEntry_Created*(e: ptr kvEntry): int64
proc kvEntry_Operation*(e: ptr kvEntry): KvOperation
proc kvEntry_Destroy*(e: ptr kvEntry)
proc kvWatchOptions_Init*(o: ptr kvWatchOptions): NatsStatus
proc kvStore_Watch*(w: ptr ptr kvWatcher, kv: ptr kvStore, pattern: cstring, o: ptr kvWatchOptions): NatsStatus
proc kvWatcher_Next*(e: ptr ptr kvEntry, w: ptr kvWatcher, ms: int64): NatsStatus
proc kvWatcher_Destroy*(w: ptr kvWatcher)

proc objStoreConfig_Init*(c: ptr objStoreConfig): NatsStatus
proc js_CreateObjectStore*(o: ptr ptr objStore, js: ptr jsCtx, c: ptr objStoreConfig): NatsStatus
proc js_ObjectStore*(o: ptr ptr objStore, js: ptr jsCtx, bucket: cstring): NatsStatus
proc js_DeleteObjectStore*(js: ptr jsCtx, bucket: cstring): NatsStatus
proc objStore_Destroy*(o: ptr objStore)
proc objStore_GetInfo*(i: ptr ptr objStoreInfo, o: ptr objStore, name: cstring, opts: pointer): NatsStatus
proc objStoreInfo_Destroy*(i: ptr objStoreInfo)
proc objStoreMeta_Init*(m: ptr objStoreMeta): NatsStatus
proc objStore_Put*(p: ptr ptr PutHandle, o: ptr objStore, m: ptr objStoreMeta): NatsStatus
proc objStorePut_Add*(p: ptr PutHandle, data: pointer, n: cint): NatsStatus
proc objStorePut_Complete*(i: ptr ptr objStoreInfo, p: ptr PutHandle, ms: int64): NatsStatus
proc objStorePut_Destroy*(p: ptr PutHandle)
proc objStore_Get*(g: ptr ptr GetHandle, o: ptr objStore, name: cstring, opts: pointer): NatsStatus
proc objStoreGet_Info*(i: pointer, g: ptr GetHandle): NatsStatus
proc objStoreGet_Read*(done: ptr bool, data: ptr pointer, n: ptr cint, g: ptr GetHandle, ms: int64): NatsStatus
proc objStoreGet_Destroy*(g: ptr GetHandle)
proc objStore_Watch*(w: ptr ptr objStoreWatcher, o: ptr objStore, opts: pointer): NatsStatus
proc objStoreWatcher_Next*(i: ptr ptr objStoreInfo, w: ptr objStoreWatcher, ms: int64): NatsStatus
proc objStoreWatcher_Destroy*(w: ptr objStoreWatcher)
{.pop.}
{.pop.}

proc natsc_ignoreAsyncErrors*(o: pointer): cint {.importc, cdecl.}
proc cfree*(p: pointer) {.importc: "free", header: "<stdlib.h>".}
proc `==`*(a, b: NatsStatus): bool {.borrow.}
proc `==`*(a, b: JsErrCode): bool {.borrow.}
proc `==`*(a, b: ConnStatus): bool {.borrow.}
proc `==`*(a, b: KvOperation): bool {.borrow.}
proc `$`*(s: NatsStatus): string = $natsStatus_GetText(s)
proc `$`*(e: JsErrCode): string = $e.cint
