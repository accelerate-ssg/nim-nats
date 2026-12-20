## NATS for Nim, on the official C client: core NATS, JetStream key-value buckets
## and object stores. See README.md for the rules a caller must follow.
import natsc/[raw, errors, connection, core, jetstream, kv, objstore]

export errors.NatsError, errors.RequestTimeout, errors.NoResponders, errors.NotFound, errors.StaleRevision,
  errors.UndecidedWrite, errors.KeyExists, errors.CorruptObject, errors.ObjectReplaced, errors.IncompleteObject, errors.NotPermitted, errors.ConnectFailed,
  errors.ConnectionClosed, errors.InvalidName, errors.code
export raw.NatsStatus, raw.JsErrCode, raw.`==`, raw.`$`,
  raw.NATS_TIMEOUT, raw.NATS_NO_RESPONDERS, raw.NATS_NOT_FOUND, raw.NATS_CONNECTION_AUTH_FAILED,
  raw.NATS_NOT_PERMITTED, raw.NATS_SSL_ERROR, raw.NATS_SLOW_CONSUMER, raw.NATS_MAX_PAYLOAD,
  raw.NATS_SECURE_CONNECTION_WANTED
export connection except handle
export core
export jetstream except handle, conn, again, header, toNs, toC, lastMsg, purgeSubject
export kv except oldMarkers, purgeMarker
export objstore
