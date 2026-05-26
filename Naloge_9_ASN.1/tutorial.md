# ASN.1 / pyasn1 condensed tutorial

ASN.1 is a way to define structured data. `pyasn1` lets you define that structure in Python, fill it with values, then encode it to bytes and decode it back.

Install:

```bash
python3 -m pip install pyasn1
```

Main imports:

```python
from pyasn1.type import univ, namedval, constraint, namedtype, tag, char, useful
from pyasn1.codec.ber import encoder, decoder
# or DER, when the task says DER:
from pyasn1.codec.der import encoder, decoder
```

## Basic Types

Common ASN.1 types in `pyasn1`:

```python
univ.Integer(123)
univ.Boolean(True)
univ.Real(1.23)
univ.OctetString(b"abc")
char.UTF8String("Zivjo")
char.PrintableString("ABC")
```

Use `char.UTF8String` when you need non-ASCII characters. `PrintableString` is more limited.

## Sequence

`Sequence` is like a small structured object with named fields.

```python
class Datum(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("leto", univ.Integer()),
        namedtype.NamedType("mesec", univ.Integer()),
        namedtype.NamedType("dan", univ.Integer()),
    )

d = Datum()
d["leto"] = 2026
d["mesec"] = 5
d["dan"] = 26
```

You can also use:

```python
d.setComponentByName("leto", 2026)
d.getComponentByName("leto")
```

## Constraints

Constraints restrict allowed values.

Integer range:

```python
class Dan(univ.Integer):
    subtypeSpec = constraint.ValueRangeConstraint(1, 31)
```

Allowed string values:

```python
char.UTF8String().subtype(
    subtypeSpec=constraint.SingleValueConstraint("Temperature", "Pressure")
)
```

Allowed enum values:

```python
class DanVTednu(univ.Enumerated):
    namedValues = namedval.NamedValues(
        ("ponedeljek", 0),
        ("torek", 1),
        ("sreda", 2),
    )
```

## SequenceOf

`SequenceOf` is like a list where every item has the same ASN.1 type.

```python
values = univ.SequenceOf(componentType=univ.Real())
values.extend(univ.Real(x) for x in [1.1, 2.2, 3.3])
```

Course-style example:

```python
class Measurement(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("SensorID", univ.Integer()),
        namedtype.NamedType(
            "Type",
            char.UTF8String().subtype(
                subtypeSpec=constraint.SingleValueConstraint("Temperature", "Pressure")
            ),
        ),
        namedtype.NamedType("Values", univ.SequenceOf(componentType=univ.Real())),
    )

rec = Measurement()
rec["SensorID"] = 125
rec["Type"] = "Pressure"
rec["Values"].extend(univ.Real(x) for x in range(10))
```

If you try:

```python
rec["Type"] = "Current"
```

it should fail because `"Current"` is not allowed by the constraint.

## Optional And Default Fields

From `signature.py`:

```python
class Record(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("id", univ.Integer()),
        namedtype.OptionalNamedType("room", univ.Integer()),
        namedtype.DefaultedNamedType("house", univ.Integer(0)),
    )
```

Meaning:

- `NamedType`: required field.
- `OptionalNamedType`: field may be missing.
- `DefaultedNamedType`: field has a default value.

## Tags

Tags disambiguate fields, especially optional/default fields of the same base type.

```python
namedtype.OptionalNamedType(
    "room",
    univ.Integer().subtype(
        implicitTag=tag.Tag(tag.tagClassContext, tag.tagFormatSimple, 0)
    ),
)
```

For most basic exercises, you only need tags when the given solution already uses them or when decoding is ambiguous.

## Encode / Decode

Encoding turns ASN.1 object into bytes:

```python
substrate = encoder.encode(rec)
```

Decoding turns bytes back into ASN.1 object:

```python
decoded, rest = decoder.decode(substrate, asn1Spec=Measurement())
```

Always check `rest`:

```python
if rest:
    raise ValueError("Extra bytes after ASN.1 object")
```

Use `asn1Spec=...` when decoding. Without it, pyasn1 may decode the bytes, but you lose the intended schema/constraints.

## BER vs DER

Both encode ASN.1 objects into bytes.

- `BER`: flexible encoding, used in many examples.
- `DER`: stricter deterministic encoding, often used for certificates/signatures/tests.

Import one or the other:

```python
from pyasn1.codec.ber import encoder, decoder
from pyasn1.codec.der import encoder, decoder
```

The usage is the same:

```python
data = encoder.encode(obj)
obj2, rest = decoder.decode(data, asn1Spec=MyClass())
```

## Socket Pattern

Client:

```python
import socket
from pyasn1.codec.ber import encoder

record = Measurement()
record["SensorID"] = 111
record["Type"] = "Temperature"
record["Values"].extend(univ.Real(x) for x in range(10))

payload = encoder.encode(record)

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.connect(("149.62.71.186", 22222))
    s.sendall(payload)
    response = s.recv(102400)
    print(response.decode())
```

Server:

```python
import socketserver
from pyasn1.codec.ber import decoder

class MyTCPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        data = self.request.recv(1024000)
        try:
            decoded, rest = decoder.decode(data, asn1Spec=Measurement())
            if rest:
                raise ValueError("extra bytes")
            print(decoded)
            self.request.sendall(b"ASN1 format OK")
        except Exception:
            self.request.sendall(b"ASN1 format NOT OK")
```

## Available Building Blocks

From `pyasn1.type.univ`:

- `Integer`
- `Boolean`
- `Real`
- `OctetString`
- `Sequence`
- `SequenceOf`
- `Enumerated`

From `pyasn1.type.char`:

- `UTF8String`
- `PrintableString`

From `pyasn1.type.namedtype`:

- `NamedTypes`
- `NamedType`
- `OptionalNamedType`
- `DefaultedNamedType`

From `pyasn1.type.constraint`:

- `ValueRangeConstraint(min, max)`
- `SingleValueConstraint(a, b, c, ...)`

From encoders/decoders:

- `encoder.encode(obj)`
- `decoder.decode(bytes, asn1Spec=SomeClass())`

## Mini Checklist

1. Define a class that extends `univ.Sequence` or `univ.SequenceOf`.
2. Put fields in `componentType = namedtype.NamedTypes(...)`.
3. Add constraints if values are limited.
4. Create an instance and fill fields.
5. Encode with `encoder.encode(obj)`.
6. Decode with `decoder.decode(data, asn1Spec=YourClass())`.
7. Check `rest == b""`.

