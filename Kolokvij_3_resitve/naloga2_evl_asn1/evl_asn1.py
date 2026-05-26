from __future__ import annotations

import base64
from dataclasses import dataclass

from pyasn1.codec.der import decoder, encoder
from pyasn1.type import constraint, namedtype, namedval, univ


MISSILE_CHOICES = {3001: 0, 4001: 1, 5003: 2}
BOMB_CHOICES = {1019: 0, 2003: 1, 5009: 2}
CHOCOLATE_CHOICES = {1009: 0, 1499: 1, 2011: 2}


class MissileCount(univ.Enumerated):
    namedValues = namedval.NamedValues(("m3001", 0), ("m4001", 1), ("m5003", 2))
    subtypeSpec = univ.Enumerated.subtypeSpec + constraint.SingleValueConstraint(0, 1, 2)


class BombCount(univ.Enumerated):
    namedValues = namedval.NamedValues(("b1019", 0), ("b2003", 1), ("b5009", 2))
    subtypeSpec = univ.Enumerated.subtypeSpec + constraint.SingleValueConstraint(0, 1, 2)


class ChocolateCount(univ.Enumerated):
    namedValues = namedval.NamedValues(("c1009", 0), ("c1499", 1), ("c2011", 2))
    subtypeSpec = univ.Enumerated.subtypeSpec + constraint.SingleValueConstraint(0, 1, 2)


class EVLOrder(univ.Sequence):
    componentType = namedtype.NamedTypes(
        namedtype.NamedType("missiles", MissileCount()),
        namedtype.NamedType("bombs", BombCount()),
        namedtype.NamedType("chocolates", ChocolateCount()),
        namedtype.NamedType("immediate", univ.Boolean()),
    )


@dataclass(frozen=True)
class EVLDecodedOrder:
    missiles: int
    bombs: int
    chocolates: int
    immediate: bool


def _choice(mapping: dict[int, int], value: int, field: str) -> int:
    if value not in mapping:
        raise ValueError(f"Neveljavna vrednost za {field}: {value}")
    return mapping[value]


def build_order(missiles: int, bombs: int, chocolates: int, immediate: bool) -> EVLOrder:
    order = EVLOrder()
    order["missiles"] = _choice(MISSILE_CHOICES, missiles, "rakete")
    order["bombs"] = _choice(BOMB_CHOICES, bombs, "bombe")
    order["chocolates"] = _choice(CHOCOLATE_CHOICES, chocolates, "cokolade")
    order["immediate"] = bool(immediate)
    return order


def encode_order(missiles: int, bombs: int, chocolates: int, immediate: bool) -> bytes:
    return encoder.encode(build_order(missiles, bombs, chocolates, immediate))


def decode_order(data: bytes) -> EVLDecodedOrder:
    decoded, rest = decoder.decode(data, asn1Spec=EVLOrder())
    if rest:
        raise ValueError(f"DER ima {len(rest)} odvecnih bytov")

    reverse_missiles = {value: key for key, value in MISSILE_CHOICES.items()}
    reverse_bombs = {value: key for key, value in BOMB_CHOICES.items()}
    reverse_chocolates = {value: key for key, value in CHOCOLATE_CHOICES.items()}

    return EVLDecodedOrder(
        missiles=reverse_missiles[int(decoded["missiles"])],
        bombs=reverse_bombs[int(decoded["bombs"])],
        chocolates=reverse_chocolates[int(decoded["chocolates"])],
        immediate=bool(decoded["immediate"]),
    )


def to_fax_text(data: bytes, mode: str = "hex") -> str:
    if mode == "hex":
        return data.hex().upper()
    if mode == "base64":
        return base64.b64encode(data).decode("ascii")
    raise ValueError("mode mora biti 'hex' ali 'base64'")


if __name__ == "__main__":
    der = encode_order(missiles=3001, bombs=2003, chocolates=1499, immediate=True)
    print("DER bytes:", der)
    print("FAX HEX:", to_fax_text(der, "hex"))
    print("FAX Base64:", to_fax_text(der, "base64"))
    print("Decoded:", decode_order(der))
