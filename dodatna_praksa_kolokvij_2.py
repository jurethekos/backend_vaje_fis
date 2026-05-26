"""
Dodatna praksa za izpit: Naloge 8-11.

Stara verzija te datoteke je pokrivala predvsem Naloge 1-6. Ta verzija je
namenjena zadnjemu delu snovi:

- Naloga 8: Flask, requests, login, REST API
- Naloga 9: ASN.1, BER/DER, constraints, socket prenos ASN.1 objektov
- Naloga 10: RSA/AES hibridna enkripcija, session key, encrypted chatroom
- Naloga 11: gRPC, .proto, unary RPC, stream RPC, chat stream

Datoteka je zasnovana kot "practice kit": vecina funkcij vrne kos kode,
ukaz, testni podatek ali majhno resitev, ki jo lahko prekopiras v notebook.
Zunanji paketi so opcijski, da lahko datoteko importas tudi na cistem Pythonu.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import textwrap
from dataclasses import dataclass
from typing import Any, Iterable


try:
    from pyasn1.codec.der import decoder as der_decoder
    from pyasn1.codec.der import encoder as der_encoder
    from pyasn1.type import char, constraint, namedtype, namedval, univ
except ImportError:
    der_decoder = None
    der_encoder = None
    char = None
    constraint = None
    namedtype = None
    namedval = None
    univ = None

try:
    from Crypto.Cipher import AES, PKCS1_OAEP
    from Crypto.PublicKey import RSA
    from Crypto.Random import get_random_bytes
except ImportError:
    AES = None
    PKCS1_OAEP = None
    RSA = None
    get_random_bytes = None


@dataclass(frozen=True)
class PracticeTask:
    topic: str
    name: str
    summary: str


TASKS: list[PracticeTask] = []


def register(topic: str, name: str, summary: str) -> None:
    TASKS.append(PracticeTask(topic, name, summary))


def require_package(package_name: str, imported_object: Any) -> None:
    if imported_object is None:
        raise RuntimeError(f"Manjka paket {package_name}. Namesti ga s pip.")


def dedent_code(code: str) -> str:
    return textwrap.dedent(code).strip() + "\n"


# ---------------------------------------------------------------------------
# Naloga 8: Flask, requests, login, REST API
# ---------------------------------------------------------------------------


LOGIN_USERS = {
    "martin": "martin00",
    "student": "student00",
}


SAMPLE_REST_RECORDS = [
    {"ime": "Martin", "visina": "183"},
    {"ime": "Eva", "visina": "171"},
    {"ime": "Adam", "visina": "179"},
]


def flask_welcome_app_code() -> str:
    """Minimalen Flask server za /welcome, /posttext in /postjson."""
    return dedent_code(
        """
        import json
        from flask import Flask, request, jsonify

        app = Flask(__name__)

        @app.route("/welcome", methods=["GET"])
        def welcome():
            return "Welcome!"

        @app.route("/posttext", methods=["POST"])
        def posttext():
            text = request.data.decode("utf-8")
            return f"Prejel sem tekst: {text}"

        @app.route("/postjson", methods=["POST"])
        def postjson():
            data = request.get_json(force=True)
            return jsonify({"received": data})

        if __name__ == "__main__":
            app.run(host="127.0.0.1", port=1234, debug=True, use_reloader=False)
        """
    )


def flask_requests_examples(base_url: str = "http://127.0.0.1:1234") -> dict[str, str]:
    return {
        "get_welcome": f"requests.get({base_url + '/welcome'!r}).text",
        "post_text": f"requests.post({base_url + '/posttext'!r}, data='Zivjo').text",
        "post_json": (
            f"requests.post({base_url + '/postjson'!r}, "
            "json={'ime': 'Martin', 'visina': 183}).json()"
        ),
    }


def flask_curl_examples(base_url: str = "http://127.0.0.1:1234") -> dict[str, str]:
    return {
        "get_welcome": f"curl {base_url}/welcome",
        "post_text": f"curl -X POST {base_url}/posttext -d 'Zivjo'",
        "post_json": (
            f"curl -X POST {base_url}/postjson "
            "-H 'Content-Type: application/json' "
            "-d '{\"ime\":\"Martin\",\"visina\":183}'"
        ),
    }


def password_hash(password: str, salt: str = "exam-demo-salt") -> str:
    digest = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt.encode("utf-8"),
        120_000,
    )
    return binascii.hexlify(digest).decode("ascii")


def secure_login_check(username: str, password: str, users: dict[str, str] | None = None) -> bool:
    """
    Preveri username/password brez KeyError in s constant-time primerjavo.

    Za pravo aplikacijo shrani hash v bazo, ne plain-text gesel. Za vajo je dovolj,
    da pokazes idejo: ne zaupaj /success/<username> URL-ju in ne uporabljaj
    golega try/except za login logiko.
    """
    users = users or LOGIN_USERS
    if username not in users:
        return False
    expected = password_hash(users[username])
    actual = password_hash(password)
    return hmac.compare_digest(expected, actual)


def flask_secure_login_app_code() -> str:
    """
    Kolokvij 3, naloga 1: popravljena login aplikacija.

    Glavna ranljivost osnovne vaje je, da lahko kdorkoli odpre /success/martin
    direktno. Resitev uporabi session in preveri, ali je uporabnik res prijavljen.
    """
    return dedent_code(
        """
        from flask import Flask, redirect, render_template, request, session, url_for
        from werkzeug.security import check_password_hash, generate_password_hash

        app = Flask(__name__)
        app.secret_key = "zamenjaj-me-z-random-secretom"

        USERS = {
            "martin": generate_password_hash("martin00"),
            "student": generate_password_hash("student00"),
        }

        @app.route("/login", methods=["GET", "POST"])
        def login():
            if request.method == "GET":
                return render_template("login.html")

            username = request.form.get("username", "")
            password = request.form.get("password", "")
            stored_hash = USERS.get(username)

            if stored_hash is not None and check_password_hash(stored_hash, password):
                session.clear()
                session["username"] = username
                return redirect(url_for("success", name=username))

            session.clear()
            return redirect(url_for("failure"))

        @app.route("/success/<name>")
        def success(name):
            if session.get("username") != name:
                return redirect(url_for("failure"))
            return f"Dobrodosli, {name}"

        @app.route("/failure")
        def failure():
            return "Napacni username ali password", 401

        @app.route("/logout")
        def logout():
            session.clear()
            return redirect(url_for("login"))

        if __name__ == "__main__":
            app.run(host="127.0.0.1", port=1235, debug=True, use_reloader=False)
        """
    )


def login_template_html() -> str:
    return dedent_code(
        """
        <!doctype html>
        <html lang="sl">
        <head>
          <meta charset="utf-8">
          <title>Login</title>
        </head>
        <body>
          <form method="post" action="/login">
            <label>Username <input name="username" autocomplete="username"></label>
            <label>Password <input name="password" type="password" autocomplete="current-password"></label>
            <button type="submit">Login</button>
          </form>
        </body>
        </html>
        """
    )


def rest_create(records: list[dict[str, Any]], record: dict[str, Any]) -> list[dict[str, Any]]:
    return records + [dict(record)]


def rest_update_by_name(
    records: list[dict[str, Any]],
    name: str,
    changes: dict[str, Any],
) -> list[dict[str, Any]]:
    result = []
    for record in records:
        item = dict(record)
        if item.get("ime") == name:
            item.update(changes)
        result.append(item)
    return result


def rest_delete_by_name(records: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    return [record for record in records if record.get("ime") != name]


def flask_rest_api_code() -> str:
    return dedent_code(
        """
        import json
        from pathlib import Path
        from flask import Flask, jsonify, request

        app = Flask(__name__)
        DATA_FILE = Path("data.txt")

        def read_records():
            if not DATA_FILE.exists() or not DATA_FILE.read_text().strip():
                return []
            return json.loads(DATA_FILE.read_text())

        def write_records(records):
            DATA_FILE.write_text(json.dumps(records, indent=2), encoding="utf-8")

        @app.route("/getall", methods=["GET"])
        def query_all():
            return jsonify(read_records())

        @app.route("/", methods=["POST"])
        def create():
            record = request.get_json(force=True)
            records = read_records()
            records.append(record)
            write_records(records)
            return jsonify(record), 201

        @app.route("/", methods=["PUT"])
        def update():
            record = request.get_json(force=True)
            records = read_records()
            for old in records:
                if old.get("ime") == record.get("ime"):
                    old.update(record)
            write_records(records)
            return jsonify(record)

        @app.route("/", methods=["DELETE"])
        def delete():
            record = request.get_json(force=True)
            name = record.get("ime")
            records = [old for old in read_records() if old.get("ime") != name]
            write_records(records)
            return jsonify(record)

        if __name__ == "__main__":
            app.run(host="127.0.0.1", port=1234, debug=True, use_reloader=False)
        """
    )


register("flask", "flask_welcome_app_code", "GET/POST text/POST JSON Flask primer.")
register("flask", "flask_secure_login_app_code", "Popravljen login s session preverjanjem.")
register("flask", "flask_rest_api_code", "REST API z GET/POST/PUT/DELETE in data.txt.")
register("flask", "flask_requests_examples", "requests primeri za Flask naloge.")
register("flask", "flask_curl_examples", "curl primeri za Flask naloge.")


# ---------------------------------------------------------------------------
# Naloga 9: ASN.1, BER/DER, constraints
# ---------------------------------------------------------------------------


def asn1_measurement_class_code() -> str:
    return dedent_code(
        """
        from pyasn1.type import char, constraint, namedtype, univ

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
        """
    )


def asn1_build_measurement_values(sensor_id: int, measurement_type: str, values: Iterable[float]) -> dict[str, Any]:
    if measurement_type not in {"Temperature", "Pressure"}:
        raise ValueError("Type mora biti Temperature ali Pressure.")
    return {
        "SensorID": sensor_id,
        "Type": measurement_type,
        "Values": [float(value) for value in values],
    }


EVL_MISSILE_CHOICES = {3001: 0, 4001: 1, 5003: 2}
EVL_BOMB_CHOICES = {1019: 0, 2003: 1, 5009: 2}
EVL_CHOCOLATE_CHOICES = {1009: 0, 1499: 1, 2011: 2}


def asn1_evl_design_explanation() -> str:
    return dedent_code(
        """
        Smotrna resitev za Kolokvij 3, naloga 2:

        Ker ima vsako stevilo samo tri dovoljene vrednosti, ne posiljamo stevil
        3001/4001/5003 direktno kot velike INTEGER-je. Posljemo majhne ENUMERATED
        kode 0/1/2 in se en BOOLEAN za 'takoj'. DER zapis je kratek, deterministiven
        in primeren za slabo povezavo. Za fax ga zapisemo kot HEX ali Base64.
        """
    )


def _require_pyasn1() -> None:
    require_package("pyasn1", univ)


def build_evl_asn1_classes() -> dict[str, type]:
    _require_pyasn1()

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

    return {
        "MissileCount": MissileCount,
        "BombCount": BombCount,
        "ChocolateCount": ChocolateCount,
        "EVLOrder": EVLOrder,
    }


def encode_evl_order(missiles: int, bombs: int, chocolates: int, immediate: bool) -> bytes:
    _require_pyasn1()
    classes = build_evl_asn1_classes()
    order = classes["EVLOrder"]()
    order["missiles"] = EVL_MISSILE_CHOICES[missiles]
    order["bombs"] = EVL_BOMB_CHOICES[bombs]
    order["chocolates"] = EVL_CHOCOLATE_CHOICES[chocolates]
    order["immediate"] = bool(immediate)
    return der_encoder.encode(order)


def decode_evl_order(substrate: bytes) -> dict[str, Any]:
    _require_pyasn1()
    reverse_missiles = {value: key for key, value in EVL_MISSILE_CHOICES.items()}
    reverse_bombs = {value: key for key, value in EVL_BOMB_CHOICES.items()}
    reverse_chocolates = {value: key for key, value in EVL_CHOCOLATE_CHOICES.items()}
    spec = build_evl_asn1_classes()["EVLOrder"]()
    decoded, rest = der_decoder.decode(substrate, asn1Spec=spec)
    if rest:
        raise ValueError(f"DER ima {len(rest)} odvecnih bytov.")
    return {
        "missiles": reverse_missiles[int(decoded["missiles"])],
        "bombs": reverse_bombs[int(decoded["bombs"])],
        "chocolates": reverse_chocolates[int(decoded["chocolates"])],
        "immediate": bool(decoded["immediate"]),
    }


def evl_order_for_fax(substrate: bytes, encoding: str = "hex") -> str:
    if encoding == "hex":
        return substrate.hex().upper()
    if encoding == "base64":
        return base64.b64encode(substrate).decode("ascii")
    raise ValueError("encoding mora biti 'hex' ali 'base64'.")


HOUSE_LIMITS = {
    "rooms": (1, 4),
    "windows": (5, 8),
    "doors": (7, 11),
    "sockets": (9, 13),
}


def build_house_asn1_classes() -> dict[str, type]:
    _require_pyasn1()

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

    return {"House": House, "LooseHouse": LooseHouse}


def encode_house_der(rooms: int, windows: int, doors: int, sockets: int) -> bytes:
    _require_pyasn1()
    house = build_house_asn1_classes()["House"]()
    house["rooms"] = rooms
    house["windows"] = windows
    house["doors"] = doors
    house["sockets"] = sockets
    return der_encoder.encode(house)


def clamp_house_values(values: dict[str, int]) -> dict[str, int]:
    fixed = {}
    for key, value in values.items():
        low, high = HOUSE_LIMITS[key]
        fixed[key] = min(max(int(value), low), high)
    return fixed


def decode_house_loose(substrate: bytes) -> dict[str, int]:
    _require_pyasn1()
    spec = build_house_asn1_classes()["LooseHouse"]()
    decoded, rest = der_decoder.decode(substrate, asn1Spec=spec)
    if rest:
        raise ValueError(f"DER ima {len(rest)} odvecnih bytov.")
    return {name: int(decoded[name]) for name in HOUSE_LIMITS}


def check_house_values(values: dict[str, int]) -> dict[str, bool]:
    result = {}
    for key, value in values.items():
        low, high = HOUSE_LIMITS[key]
        result[key] = low <= int(value) <= high
    return result


def repair_house_der(substrate: bytes) -> bytes:
    values = decode_house_loose(substrate)
    fixed = clamp_house_values(values)
    return encode_house_der(**fixed)


register("asn1", "asn1_measurement_class_code", "Measurement ASN.1 class s constraints.")
register("asn1", "encode_evl_order", "DER kodiranje EVL kolokvijske naloge.")
register("asn1", "decode_evl_order", "Dekodiranje EVL DER objekta nazaj v stevilke.")
register("asn1", "evl_order_for_fax", "HEX/Base64 zapis DER bytov za fax.")
register("asn1", "encode_house_der", "DER kodiranje House objekta.")
register("asn1", "repair_house_der", "Popravi House vrednosti na dovoljene intervale.")


# ---------------------------------------------------------------------------
# Naloga 10: RSA/AES, session key, encrypted messages
# ---------------------------------------------------------------------------


def crypto_hybrid_file_example_code() -> str:
    return dedent_code(
        """
        from Crypto.Cipher import AES, PKCS1_OAEP
        from Crypto.PublicKey import RSA
        from Crypto.Random import get_random_bytes

        data = "Skrivno sporocilo".encode("utf-8")
        recipient_key = RSA.import_key(open("receiver.pem").read())
        session_key = get_random_bytes(16)

        cipher_rsa = PKCS1_OAEP.new(recipient_key)
        enc_session_key = cipher_rsa.encrypt(session_key)

        cipher_aes = AES.new(session_key, AES.MODE_EAX)
        ciphertext, tag = cipher_aes.encrypt_and_digest(data)

        with open("encrypted_data.txt", "wb") as file_out:
            for part in (enc_session_key, cipher_aes.nonce, tag, ciphertext):
                file_out.write(part)
        """
    )


def crypto_make_frame(*parts: bytes) -> bytes:
    """
    Varnejsi socket format kot zaporedni recv(16), recv(1000).

    Vsak del ima 4-byte big-endian dolzino, zato lahko prejemnik ve, koliko
    bytov mora prebrati za enc_session_key, nonce, tag in ciphertext.
    """
    frame = bytearray()
    for part in parts:
        frame.extend(len(part).to_bytes(4, "big"))
        frame.extend(part)
    return bytes(frame)


def crypto_parse_frame(frame: bytes) -> list[bytes]:
    parts = []
    index = 0
    while index < len(frame):
        size = int.from_bytes(frame[index : index + 4], "big")
        index += 4
        parts.append(frame[index : index + size])
        index += size
    return parts


def crypto_encrypt_with_public_key(public_key_pem: bytes | str, plaintext: bytes) -> bytes:
    require_package("pycryptodome", RSA)
    public_key = RSA.import_key(public_key_pem)
    session_key = get_random_bytes(16)
    enc_session_key = PKCS1_OAEP.new(public_key).encrypt(session_key)
    cipher_aes = AES.new(session_key, AES.MODE_EAX)
    ciphertext, tag = cipher_aes.encrypt_and_digest(plaintext)
    return crypto_make_frame(enc_session_key, cipher_aes.nonce, tag, ciphertext)


def crypto_decrypt_with_private_key(private_key_pem: bytes | str, frame: bytes) -> bytes:
    require_package("pycryptodome", RSA)
    private_key = RSA.import_key(private_key_pem)
    enc_session_key, nonce, tag, ciphertext = crypto_parse_frame(frame)
    session_key = PKCS1_OAEP.new(private_key).decrypt(enc_session_key)
    cipher_aes = AES.new(session_key, AES.MODE_EAX, nonce=nonce)
    return cipher_aes.decrypt_and_verify(ciphertext, tag)


def crypto_socket_client_template() -> str:
    return dedent_code(
        """
        import socket
        from pathlib import Path

        from dodatna_praksa_izpit_mix import crypto_encrypt_with_public_key

        HOST = "127.0.0.1"
        PORT = 40003

        public_key = Path("receiver.pem").read_bytes()
        frame = crypto_encrypt_with_public_key(public_key, b"Zaupno sporocilo")

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
            client.connect((HOST, PORT))
            client.sendall(frame)
        """
    )


def crypto_socket_server_template() -> str:
    return dedent_code(
        """
        import socket
        from pathlib import Path

        from dodatna_praksa_izpit_mix import crypto_decrypt_with_private_key

        HOST = "127.0.0.1"
        PORT = 40003

        private_key = Path("private.pem").read_bytes()

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind((HOST, PORT))
            server.listen()
            connection, _ = server.accept()
            with connection:
                frame = connection.recv(65535)
                print(crypto_decrypt_with_private_key(private_key, frame).decode("utf-8"))
        """
    )


def encrypted_chatroom_design_notes() -> list[str]:
    return [
        "Vsak client ob povezavi poslje RSA-encrypted session key.",
        "Server shrani session_keys[client_socket] = session_key.",
        "Vsako sporocilo naj bo length-prefixed: nonce, tag, ciphertext.",
        "Pri broadcastu server sporocilo dekriptira s kljucem posiljatelja.",
        "Nato ga posebej enkriptira s session key-em vsakega prejemnika.",
        "Za vec clientov uporabi select.select ali threading.",
    ]


register("crypto", "crypto_make_frame", "Length-prefixed frame za encrypted socket.")
register("crypto", "crypto_encrypt_with_public_key", "RSA + AES EAX hibridna enkripcija.")
register("crypto", "crypto_decrypt_with_private_key", "Dekripcija hibridnega sporocila.")
register("crypto", "encrypted_chatroom_design_notes", "Koraki za encrypted chatroom.")


# ---------------------------------------------------------------------------
# Naloga 11: gRPC, proto, generated pb2, stream
# ---------------------------------------------------------------------------


def grpc_generate_command(proto_file: str = "service.proto") -> str:
    return (
        "python3 -m grpc_tools.protoc "
        f"-I. --python_out=. --grpc_python_out=. {proto_file}"
    )


def grpc_uppercase_proto() -> str:
    return dedent_code(
        """
        syntax = "proto3";

        package vaja;

        message Sporocilo {
          string text = 1;
        }

        service Naloga1 {
          rpc NekajDrugega (Sporocilo) returns (Sporocilo);
        }
        """
    )


def grpc_points_proto() -> str:
    return dedent_code(
        """
        syntax = "proto3";

        package vaja;

        message Empty {}

        message Point {
          float value = 1;
        }

        message PointIndex {
          int32 index = 1;
        }

        service Serve {
          rpc SendOne (Point) returns (Empty);
          rpc SendMore (stream Point) returns (Empty);
          rpc GetOne (PointIndex) returns (Point);
          rpc GetAll (Empty) returns (stream Point);
        }
        """
    )


def grpc_chat_proto() -> str:
    return dedent_code(
        """
        syntax = "proto3";

        package vaja;

        message Empty {}

        message Note {
          string name = 1;
          string message = 2;
        }

        service ChatServer {
          rpc SendNote (Note) returns (Empty);
          rpc ChatStream (Empty) returns (stream Note);
        }
        """
    )


class PointStore:
    """Pure-Python model of Naloga 11, vaja 2 server logic."""

    def __init__(self) -> None:
        self.points: list[float] = []

    def send_one(self, value: float) -> None:
        self.points.append(float(value))

    def send_more(self, values: Iterable[float]) -> None:
        for value in values:
            self.send_one(value)

    def get_one(self, index: int) -> float:
        return self.points[index]

    def get_all(self) -> list[float]:
        return list(self.points)


def grpc_points_server_code() -> str:
    return dedent_code(
        """
        from concurrent import futures
        import grpc

        import ts_pb2 as ts
        import ts_pb2_grpc as rpc

        class Server(rpc.ServeServicer):
            def __init__(self):
                self.points = []

            def SendOne(self, request, context):
                self.points.append(request)
                return ts.Empty()

            def SendMore(self, request_iterator, context):
                for point in request_iterator:
                    self.points.append(point)
                return ts.Empty()

            def GetOne(self, request, context):
                return self.points[request.index]

            def GetAll(self, request, context):
                for point in self.points:
                    yield point

        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        rpc.add_ServeServicer_to_server(Server(), server)
        server.add_insecure_port("[::]:30000")
        server.start()
        server.wait_for_termination()
        """
    )


def grpc_points_client_code() -> str:
    return dedent_code(
        """
        import grpc

        import ts_pb2 as ts
        import ts_pb2_grpc as rpc

        channel = grpc.insecure_channel("127.0.0.1:30000")
        conn = rpc.ServeStub(channel)

        conn.SendOne(ts.Point(value=1.2))
        conn.SendMore(ts.Point(value=value) for value in [3.0, 4.0, 5.0])

        print(conn.GetOne(ts.PointIndex(index=0)).value)

        for point in conn.GetAll(ts.Empty()):
            print(point.value)
        """
    )


def grpc_generated_file_roles() -> dict[str, str]:
    return {
        "ts.proto": "Pogodba: messages + service + rpc definicije.",
        "ts_pb2.py": "Generated message classes: Empty, Point, PointIndex.",
        "ts_pb2_grpc.py": "Generated gRPC classes: ServeStub, ServeServicer, add_*_to_server.",
        "server.py": "Subclass ServeServicer and implement methods.",
        "client.py": "Create channel, create ServeStub, call remote methods.",
    }


register("grpc", "grpc_generate_command", "Ukaz za generiranje *_pb2.py in *_pb2_grpc.py.")
register("grpc", "grpc_uppercase_proto", "Proto za unary uppercase vajo.")
register("grpc", "grpc_points_proto", "Proto za SendOne/GetOne/SendMore/GetAll.")
register("grpc", "grpc_chat_proto", "Proto za gRPC chatroom stream.")
register("grpc", "grpc_points_server_code", "Server skeleton za Point service.")
register("grpc", "grpc_points_client_code", "Client skeleton za Point service.")
register("grpc", "grpc_generated_file_roles", "Kaj je .proto, pb2, pb2_grpc, server, client.")


# ---------------------------------------------------------------------------
# Mixed exam drills
# ---------------------------------------------------------------------------


def kolokvij3_drill_list() -> list[str]:
    return [
        "Flask login: popravi direktni dostop do /success/<username> s session.",
        "Flask REST: data.txt preberi, spremeni in zapisi nazaj pri POST/PUT/DELETE.",
        "ASN.1 constraints: UTF8String z allowed values, INTEGER range, SequenceOf Real.",
        "ASN.1 DER: decode z asn1Spec, preveri rest == b'', popravi invalid values.",
        "Crypto: RSA encrypts only session key; AES encrypts actual messages.",
        "Crypto sockets: ne zanasaj se na recv(1000), raje length-prefix frame.",
        "gRPC: .proto -> *_pb2.py + *_pb2_grpc.py -> server subclass + client stub.",
        "gRPC stream: client stream je iterator; server stream uporablja yield.",
    ]


def practice_catalog() -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for task in TASKS:
        result.setdefault(task.topic, []).append(task.name)
    return result


def demo_without_external_packages() -> dict[str, Any]:
    store = PointStore()
    store.send_one(1.2)
    store.send_more([2.0, 3.0])
    records = rest_update_by_name(SAMPLE_REST_RECORDS, "Eva", {"visina": "172"})
    frame = crypto_make_frame(b"nonce", b"tag", b"ciphertext")
    return {
        "login_ok": secure_login_check("martin", "martin00"),
        "rest_records": records,
        "point_store": store.get_all(),
        "frame_parts": crypto_parse_frame(frame),
        "grpc_command": grpc_generate_command("ts.proto"),
        "topics": practice_catalog(),
    }


if __name__ == "__main__":
    print(json.dumps(demo_without_external_packages(), indent=2, default=str))
