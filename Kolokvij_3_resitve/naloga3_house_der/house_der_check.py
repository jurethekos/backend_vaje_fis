from __future__ import annotations

import base64
import binascii
import sys
from pathlib import Path

from pyasn1.codec.der import decoder, encoder
from pyasn1.type import constraint, namedtype, univ


LIMITS = {
    "rooms": (1, 4),
    "windows": (5, 8),
    "doors": (7, 11),
    "sockets": (9, 13),
}


class House(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("rooms", univ.Integer().subtype(subtypeSpec=constraint.ValueRangeConstraint(1, 4))),
        namedtype.NamedType("windows", univ.Integer().subtype(subtypeSpec=constraint.ValueRangeConstraint(5, 8))),
        namedtype.NamedType("doors", univ.Integer().subtype(subtypeSpec=constraint.ValueRangeConstraint(7, 11))),
        namedtype.NamedType("sockets", univ.Integer().subtype(subtypeSpec=constraint.ValueRangeConstraint(9, 13))),
    )


class LooseHouse(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("rooms", univ.Integer()),
        namedtype.NamedType("windows", univ.Integer()),
        namedtype.NamedType("doors", univ.Integer()),
        namedtype.NamedType("sockets", univ.Integer()),
    )


def normalize_input(data: bytes) -> bytes:
    stripped = b"".join(data.split())
    if not stripped:
        raise ValueError("Prazna datoteka")

    try:
        return binascii.unhexlify(stripped)
    except (binascii.Error, ValueError):
        pass

    try:
        return base64.b64decode(stripped, validate=True)
    except (binascii.Error, ValueError):
        pass

    return data


def decode_loose(data: bytes) -> dict[str, int]:
    decoded, rest = decoder.decode(data, asn1Spec=LooseHouse())
    if rest:
        raise ValueError(f"Objekt ima {len(rest)} odvecnih bytov")
    return {field: int(decoded[field]) for field in LIMITS}


def decode_strict(data: bytes) -> dict[str, int]:
    decoded, rest = decoder.decode(data, asn1Spec=House())
    if rest:
        raise ValueError(f"Objekt ima {len(rest)} odvecnih bytov")
    return {field: int(decoded[field]) for field in LIMITS}


def clamp_values(values: dict[str, int]) -> dict[str, int]:
    fixed = {}
    for field, value in values.items():
        low, high = LIMITS[field]
        fixed[field] = min(max(value, low), high)
    return fixed


def encode_strict(values: dict[str, int]) -> bytes:
    house = House()
    for field, value in values.items():
        house[field] = value
    return encoder.encode(house)


def check_file(path: Path) -> None:
    raw = path.read_bytes()
    data = normalize_input(raw)

    try:
        values = decode_strict(data)
        print(f"{path}: OK {values}")
        return
    except Exception as strict_error:
        print(f"{path}: NOT OK ({strict_error})")

    loose_values = decode_loose(data)
    fixed_values = clamp_values(loose_values)
    fixed_der = encode_strict(fixed_values)
    output_path = path.with_suffix(path.suffix + ".fixed.der")
    output_path.write_bytes(fixed_der)

    print(f"  decoded values: {loose_values}")
    print(f"  fixed values:   {fixed_values}")
    print(f"  wrote:          {output_path}")


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print("Uporaba: python3 house_der_check.py house1.txt house2.txt")
        return 2

    for name in argv[1:]:
        check_file(Path(name))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
