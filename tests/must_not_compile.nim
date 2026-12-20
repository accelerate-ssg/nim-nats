## Copying a handle has to be refused. test.sh compiles this once per handle type
## and expects an error; without a type it must compile.
import natsc
proc two[T](a: T) =
  when defined(tryCopy):
    var b = a
    discard addr b
  discard unsafeAddr a
const which {.strdefine.} = "Connection"
proc main() =
  when which == "Connection": (var h: Connection; two(h); discard addr h)
  elif which == "Subscription": (var h: Subscription; two(h); discard addr h)
  elif which == "JetStream": (var h: JetStream; two(h); discard addr h)
  elif which == "KeyValue": (var h: KeyValue; two(h); discard addr h)
  elif which == "Watch": (var h: Watch; two(h); discard addr h)
  elif which == "ObjectStore": (var h: ObjectStore; two(h); discard addr h)
  elif which == "ObjectReader": (var h: ObjectReader; two(h); discard addr h)
  elif which == "ObjectWriter": (var h: ObjectWriter; two(h); discard addr h)
  else: {.error: "unknown handle".}
main()
