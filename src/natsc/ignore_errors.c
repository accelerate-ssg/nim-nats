#include "nats/nats.h"

/* Runs on a nats.c thread, which is why it is C and not Nim. It replaces the
   default handler, which prints asynchronous errors to stderr. */
static void ignore(natsConnection *nc, natsSubscription *sub, natsStatus err, void *closure)
{
    (void) nc; (void) sub; (void) err; (void) closure;
}

/* Plain types, so that Nim's own declaration of it matches on every compiler. */
int natsc_ignoreAsyncErrors(void *opts)
{
    return (int) natsOptions_SetErrorHandler((natsOptions *) opts, ignore, NULL);
}
