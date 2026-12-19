# Codecs for events and values

The runtime uses `Codec[A]`. A codec owns its byte representation, including any
discriminator, schema, or version information it chooses to encode. Parapet does
not add application schema metadata or dispatch historical payload versions.

## Derived codecs

```scala
import io.parapet.{Codec, Event}

case class Ping(message: String) extends Event derives Codec
```

`CodecAvailability[A]` discovers a `Codec[A]` from implicit scope. It also works
for non-event types such as `String`. Ordinary processes can omit their input
codec; replayable processes require one when journaling is enabled.

Derivation encodes product fields in declaration order using their codecs. It
does not add schema metadata or automatically migrate old layouts.

## Custom representations and versioning

```scala
import io.parapet.{Codec, Event}
import java.nio.ByteBuffer
import scala.util.Try

case class Add(amount: Long) extends Event

given Codec[Add] with
  def encode(value: Add): Try[Array[Byte]] = Try {
    ByteBuffer.allocate(12).putInt(2).putLong(value.amount).array()
  }

  def decode(buffer: ByteBuffer): Try[Add] = Try {
    buffer.getInt() match
      case 1 => Add(buffer.getInt().toLong)
      case 2 => Add(buffer.getLong())
      case version =>
        throw new IllegalArgumentException(s"Unsupported Add version: $version")
  }
```

The buffer decoder consumes one value and advances the buffer position. The
provided `decode(Array[Byte])` adapter also rejects trailing bytes. A union
codec can encode and dispatch its own discriminator in the same way.

## Journal format change

Journal entries now hold opaque application bytes and a runtime record kind
(`Event` or `Registration`). Registration routing does not depend on application
schemas or payload contents.

Each entry also holds the `Process.version` its receiver had when the delivery
was recorded. Recovery fails when it has to replay an entry recorded at another
version; entries covered by a snapshot are not replayed.

The journal layout is not stable yet: it can change without a new format
version, and journals written by earlier builds are not supported.
