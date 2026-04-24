"""
Velika zbirka dodatnih vaj v istem slogu kot primeri iz vaj.

Datoteka namerno vsebuje veliko kratkih primerov, ki so si podobni,
vendar se v podrobnostih razlikujejo. Namenjena je hitremu ponavljanju.
"""

from __future__ import annotations

import json
import random
import re
import socket
from dataclasses import dataclass
from typing import Callable

try:
    import pika
except ImportError:
    pika = None

try:
    from influxdb import InfluxDBClient
except ImportError:
    InfluxDBClient = None

HEADER_LENGTH = 10
SOCKET_HOST = "149.62.71.186"
SOCKET_BASE_PORT = 1234
RABBIT_HOST = "149.62.71.186"
RABBIT_USER = "martin"
RABBIT_PASSWORD = "martin00"
INFLUX_HOST = "149.62.71.186"
INFLUX_USER = "admin"
INFLUX_PASSWORD = "fis_influx"
INFLUX_PORT = 8086

@dataclass
class PracticeExample:
    name: str
    topic: str
    description: str

# NALOGA: socket / helper / header
# OPIS: Pripravi 10-byte header z dolzino payloada; to je osnova za naloge s headerji in chatroom protokol.
def make_header(payload: bytes) -> bytes:
    return f"{len(payload):<{HEADER_LENGTH}}".encode("utf-8")

# NALOGA: socket / helper / zascita podatkov
# OPIS: Potroji payload, da lahko pri sprejemu popravimo eno napako v vsebini sporocila.
def triple_payload(message: str) -> bytes:
    data = message.encode("utf-8")
    return data + data + data

# NALOGA: socket / helper / popravljanje napak
# OPIS: Iz treh kopij payloada obnovi pravilno vsebino z vecinskim glasovanjem po bytih.
def recover_tripled_payload(payload: bytes) -> bytes:
    if len(payload) % 3 != 0:
        raise ValueError("Payload ni deljiv s 3.")
    step = len(payload) // 3
    a = payload[:step]
    b = payload[step:2 * step]
    c = payload[2 * step:]
    if a == b or a == c:
        return a
    if b == c:
        return b
    repaired = bytearray()
    for index in range(step):
        values = (a[index], b[index], c[index])
        if values[0] == values[1] or values[0] == values[2]:
            repaired.append(values[0])
        else:
            repaired.append(values[1])
    return bytes(repaired)

# NALOGA: RabbitMQ / helper / poimenovanje queue
# OPIS: Sestavi enostavno ime queuea iz prefixa in zaporedne stevilke za producer-worker primere.
def safe_queue_name(prefix: str, index: int) -> str:
    return f"{prefix}_{index:03d}"

# NALOGA: RabbitMQ / helper / queue job
# OPIS: Pripravi JSON-podoben opis naloge z a, b, job_id in results queue za deljenje dela med workerje.
def build_job(a: int, b: int, index: int) -> dict:
    return {
        "a": a,
        "b": b,
        "job_id": index,
        "results_queue": safe_queue_name("results", index),
    }

# NALOGA: RabbitMQ / helper / topic routing key
# OPIS: Sestavi routing key oblike podrocje.podpodrocje.vrsta za topic exchange ali kolokvijski kviz.
def build_binding(area: str, subarea: str, question_type: str) -> str:
    return f"{area}.{subarea}.{question_type}"

# NALOGA: regex / helper / bibliografija
# OPIS: Vrne regex za parsanje vrstic bibliografije z avtorjem, letnico in naslovom.
def build_bibliography_pattern() -> re.Pattern[str]:
    return re.compile(r"^(?P<author>.+?)\s+\((?P<year>\d{4})\)\.\s+(?P<title>.+)$", re.MULTILINE)

# NALOGA: InfluxDB / helper / point
# OPIS: Sestavi en InfluxDB point za meritve temperature z osebo kot tagom in casom meritve.
def build_temperature_point(t1: float, t2: float, timestamp: str, person: str) -> dict:
    return {
        "measurement": "temperature",
        "tags": {"oseba": person},
        "time": timestamp,
        "fields": {"temperatura_1": t1, "temperatura_2": t2},
    }

PRACTICE_REGISTRY: list[PracticeExample] = []

# NALOGA: helper / register / katalog primerov
# OPIS: Registrira primer v interni seznam, da se veliki zbirki lahko izpise povzetek po temah.
def register(name: str, topic: str, description: str) -> None:
    PRACTICE_REGISTRY.append(PracticeExample(name=name, topic=topic, description=description))

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 001: primer clienta client_001 za sporocila s headerjem in trojnim payloadom na portu 1235; konkreten message je "pozdrav s headerjem 1".
def socket_example_001() -> dict:
    message = "pozdrav s headerjem 1"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 1
    client_name = "client_001"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_001", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 002: primer clienta client_002 za sporocila s headerjem in trojnim payloadom na portu 1236; konkreten message je "ponovljeno sporocilo 2".
def socket_example_002() -> dict:
    message = "ponovljeno sporocilo 2"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 2
    client_name = "client_002"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_002", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 003: primer clienta client_003 za sporocila s headerjem in trojnim payloadom na portu 1237; konkreten message je "sporocilo za test omrezja 3".
def socket_example_003() -> dict:
    message = "sporocilo za test omrezja 3"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 3
    client_name = "client_003"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_003", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 004: primer clienta client_004 za sporocila s headerjem in trojnim payloadom na portu 1238; konkreten message je "prenos z zascito proti napaki 4".
def socket_example_004() -> dict:
    message = "prenos z zascito proti napaki 4"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 4
    client_name = "client_004"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_004", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 005: primer clienta client_005 za sporocila s headerjem in trojnim payloadom na portu 1239; konkreten message je "kratek opomnik za socket 5".
def socket_example_005() -> dict:
    message = "kratek opomnik za socket 5"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 5
    client_name = "client_005"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_005", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 006: primer clienta client_006 za sporocila s headerjem in trojnim payloadom na portu 1240; konkreten message je "laboratorijski primer za klienta 6".
def socket_example_006() -> dict:
    message = "laboratorijski primer za klienta 6"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 6
    client_name = "client_006"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_006", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 007: primer clienta client_007 za sporocila s headerjem in trojnim payloadom na portu 1241; konkreten message je "pozdrav s headerjem 7".
def socket_example_007() -> dict:
    message = "pozdrav s headerjem 7"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 7
    client_name = "client_007"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_007", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 008: primer clienta client_008 za sporocila s headerjem in trojnim payloadom na portu 1242; konkreten message je "ponovljeno sporocilo 8".
def socket_example_008() -> dict:
    message = "ponovljeno sporocilo 8"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 8
    client_name = "client_008"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_008", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 009: primer clienta client_009 za sporocila s headerjem in trojnim payloadom na portu 1243; konkreten message je "sporocilo za test omrezja 9".
def socket_example_009() -> dict:
    message = "sporocilo za test omrezja 9"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 9
    client_name = "client_009"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_009", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 010: primer clienta client_010 za sporocila s headerjem in trojnim payloadom na portu 1244; konkreten message je "prenos z zascito proti napaki 10".
def socket_example_010() -> dict:
    message = "prenos z zascito proti napaki 10"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 10
    client_name = "client_010"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_010", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 011: primer clienta client_011 za sporocila s headerjem in trojnim payloadom na portu 1245; konkreten message je "kratek opomnik za socket 11".
def socket_example_011() -> dict:
    message = "kratek opomnik za socket 11"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 11
    client_name = "client_011"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_011", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 012: primer clienta client_012 za sporocila s headerjem in trojnim payloadom na portu 1246; konkreten message je "laboratorijski primer za klienta 12".
def socket_example_012() -> dict:
    message = "laboratorijski primer za klienta 12"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 12
    client_name = "client_012"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_012", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 013: primer clienta client_013 za sporocila s headerjem in trojnim payloadom na portu 1247; konkreten message je "pozdrav s headerjem 13".
def socket_example_013() -> dict:
    message = "pozdrav s headerjem 13"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 13
    client_name = "client_013"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_013", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 014: primer clienta client_014 za sporocila s headerjem in trojnim payloadom na portu 1248; konkreten message je "ponovljeno sporocilo 14".
def socket_example_014() -> dict:
    message = "ponovljeno sporocilo 14"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 14
    client_name = "client_014"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_014", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 015: primer clienta client_015 za sporocila s headerjem in trojnim payloadom na portu 1249; konkreten message je "sporocilo za test omrezja 15".
def socket_example_015() -> dict:
    message = "sporocilo za test omrezja 15"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 15
    client_name = "client_015"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_015", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 016: primer clienta client_016 za sporocila s headerjem in trojnim payloadom na portu 1250; konkreten message je "prenos z zascito proti napaki 16".
def socket_example_016() -> dict:
    message = "prenos z zascito proti napaki 16"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 16
    client_name = "client_016"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_016", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 017: primer clienta client_017 za sporocila s headerjem in trojnim payloadom na portu 1251; konkreten message je "kratek opomnik za socket 17".
def socket_example_017() -> dict:
    message = "kratek opomnik za socket 17"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 17
    client_name = "client_017"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_017", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 018: primer clienta client_018 za sporocila s headerjem in trojnim payloadom na portu 1252; konkreten message je "laboratorijski primer za klienta 18".
def socket_example_018() -> dict:
    message = "laboratorijski primer za klienta 18"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 18
    client_name = "client_018"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_018", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 019: primer clienta client_019 za sporocila s headerjem in trojnim payloadom na portu 1253; konkreten message je "pozdrav s headerjem 19".
def socket_example_019() -> dict:
    message = "pozdrav s headerjem 19"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 19
    client_name = "client_019"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_019", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 020: primer clienta client_020 za sporocila s headerjem in trojnim payloadom na portu 1254; konkreten message je "ponovljeno sporocilo 20".
def socket_example_020() -> dict:
    message = "ponovljeno sporocilo 20"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 20
    client_name = "client_020"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_020", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 021: primer clienta client_021 za sporocila s headerjem in trojnim payloadom na portu 1255; konkreten message je "sporocilo za test omrezja 21".
def socket_example_021() -> dict:
    message = "sporocilo za test omrezja 21"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 21
    client_name = "client_021"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_021", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 022: primer clienta client_022 za sporocila s headerjem in trojnim payloadom na portu 1256; konkreten message je "prenos z zascito proti napaki 22".
def socket_example_022() -> dict:
    message = "prenos z zascito proti napaki 22"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 22
    client_name = "client_022"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_022", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 023: primer clienta client_023 za sporocila s headerjem in trojnim payloadom na portu 1257; konkreten message je "kratek opomnik za socket 23".
def socket_example_023() -> dict:
    message = "kratek opomnik za socket 23"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 23
    client_name = "client_023"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_023", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: socket / variacija / header + trojni payload
# OPIS: Variacija 024: primer clienta client_024 za sporocila s headerjem in trojnim payloadom na portu 1258; konkreten message je "laboratorijski primer za klienta 24".
def socket_example_024() -> dict:
    message = "laboratorijski primer za klienta 24"
    payload = triple_payload(message)
    header = make_header(payload)
    recovered = recover_tripled_payload(payload).decode("utf-8")
    port = SOCKET_BASE_PORT + 24
    client_name = "client_024"
    return {
        "topic": "socket",
        "client": client_name,
        "host": SOCKET_HOST,
        "port": port,
        "header": header,
        "payload_length": len(payload),
        "recovered": recovered,
    }

register("socket_example_024", "socket", "Variacija na sporocila s headerji in trojnim payloadom.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 001: producer-worker naloga z mnozenjem para stevil 3 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_001() -> dict:
    a = 3
    b = 3
    job = build_job(a, b, 1)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 1)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_001", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 002: producer-worker naloga z mnozenjem para stevil 4 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_002() -> dict:
    a = 4
    b = 5
    job = build_job(a, b, 2)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 2)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_002", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 003: producer-worker naloga z mnozenjem para stevil 2 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_003() -> dict:
    a = 2
    b = 5
    job = build_job(a, b, 3)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 3)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_003", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 004: producer-worker naloga z mnozenjem para stevil 3 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_004() -> dict:
    a = 3
    b = 3
    job = build_job(a, b, 4)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 4)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_004", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 005: producer-worker naloga z mnozenjem para stevil 3 in 1; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_005() -> dict:
    a = 3
    b = 1
    job = build_job(a, b, 5)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 5)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_005", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 006: producer-worker naloga z mnozenjem para stevil 5 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_006() -> dict:
    a = 5
    b = 5
    job = build_job(a, b, 6)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 6)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_006", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 007: producer-worker naloga z mnozenjem para stevil 5 in 2; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_007() -> dict:
    a = 5
    b = 2
    job = build_job(a, b, 7)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 7)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_007", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 008: producer-worker naloga z mnozenjem para stevil 2 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_008() -> dict:
    a = 2
    b = 3
    job = build_job(a, b, 8)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 8)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_008", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 009: producer-worker naloga z mnozenjem para stevil 5 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_009() -> dict:
    a = 5
    b = 5
    job = build_job(a, b, 9)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 9)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_009", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 010: producer-worker naloga z mnozenjem para stevil 1 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_010() -> dict:
    a = 1
    b = 5
    job = build_job(a, b, 10)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 10)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_010", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 011: producer-worker naloga z mnozenjem para stevil 4 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_011() -> dict:
    a = 4
    b = 3
    job = build_job(a, b, 11)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 11)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_011", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 012: producer-worker naloga z mnozenjem para stevil 2 in 1; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_012() -> dict:
    a = 2
    b = 1
    job = build_job(a, b, 12)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 12)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_012", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 013: producer-worker naloga z mnozenjem para stevil 5 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_013() -> dict:
    a = 5
    b = 5
    job = build_job(a, b, 13)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 13)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_013", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 014: producer-worker naloga z mnozenjem para stevil 4 in 2; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_014() -> dict:
    a = 4
    b = 2
    job = build_job(a, b, 14)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 14)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_014", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 015: producer-worker naloga z mnozenjem para stevil 3 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_015() -> dict:
    a = 3
    b = 3
    job = build_job(a, b, 15)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 15)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_015", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 016: producer-worker naloga z mnozenjem para stevil 4 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_016() -> dict:
    a = 4
    b = 5
    job = build_job(a, b, 16)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 16)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_016", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 017: producer-worker naloga z mnozenjem para stevil 2 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_017() -> dict:
    a = 2
    b = 5
    job = build_job(a, b, 17)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 17)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_017", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 018: producer-worker naloga z mnozenjem para stevil 3 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_018() -> dict:
    a = 3
    b = 3
    job = build_job(a, b, 18)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 18)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_018", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 019: producer-worker naloga z mnozenjem para stevil 3 in 1; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_019() -> dict:
    a = 3
    b = 1
    job = build_job(a, b, 19)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 19)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_019", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 020: producer-worker naloga z mnozenjem para stevil 5 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_020() -> dict:
    a = 5
    b = 5
    job = build_job(a, b, 20)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 20)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_020", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 021: producer-worker naloga z mnozenjem para stevil 5 in 2; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_021() -> dict:
    a = 5
    b = 2
    job = build_job(a, b, 21)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 21)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_021", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 022: producer-worker naloga z mnozenjem para stevil 2 in 3; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_022() -> dict:
    a = 2
    b = 3
    job = build_job(a, b, 22)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 22)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_022", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 023: producer-worker naloga z mnozenjem para stevil 5 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_023() -> dict:
    a = 5
    b = 5
    job = build_job(a, b, 23)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 23)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_023", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / work queue
# OPIS: Variacija 024: producer-worker naloga z mnozenjem para stevil 1 in 5; pripravi job, body in rezultat za RabbitMQ work queue.
def queue_example_024() -> dict:
    a = 1
    b = 5
    job = build_job(a, b, 24)
    route = "risky" if 1 in (a, b) else "safe"
    queue_name = safe_queue_name(route, 24)
    body = json.dumps(job).encode("utf-8")
    text = f"{a}x{b}={a * b}"
    return {
        "topic": "queue",
        "queue": queue_name,
        "job": job,
        "body_length": len(body),
        "result_text": text,
    }

register("queue_example_024", "queue", "Variacija na producer-worker nalogo z mnozenjem parov.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 001: topic/kviz primer za routing key "matematika.anorganska.opisno"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_001() -> dict:
    area = "matematika"
    subarea = "anorganska"
    question_type = "opisno"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 1: {routing_key}"
    answer_queue = f"student_001 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_001", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 002: topic/kviz primer za routing key "biologija.mehanika.ja ne"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_002() -> dict:
    area = "biologija"
    subarea = "mehanika"
    question_type = "ja ne"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 2: {routing_key}"
    answer_queue = f"student_002 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_002", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 003: topic/kviz primer za routing key "kemija.deljenje.racun"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_003() -> dict:
    area = "kemija"
    subarea = "deljenje"
    question_type = "racun"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 3: {routing_key}"
    answer_queue = f"student_003 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_003", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 004: topic/kviz primer za routing key "fizika.algebra.pojmi"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_004() -> dict:
    area = "fizika"
    subarea = "algebra"
    question_type = "pojmi"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 4: {routing_key}"
    answer_queue = f"student_004 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_004", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 005: topic/kviz primer za routing key "matematika.anorganska.opisno"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_005() -> dict:
    area = "matematika"
    subarea = "anorganska"
    question_type = "opisno"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 5: {routing_key}"
    answer_queue = f"student_005 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_005", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 006: topic/kviz primer za routing key "biologija.mehanika.ja ne"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_006() -> dict:
    area = "biologija"
    subarea = "mehanika"
    question_type = "ja ne"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 6: {routing_key}"
    answer_queue = f"student_006 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_006", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 007: topic/kviz primer za routing key "kemija.deljenje.racun"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_007() -> dict:
    area = "kemija"
    subarea = "deljenje"
    question_type = "racun"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 7: {routing_key}"
    answer_queue = f"student_007 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_007", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 008: topic/kviz primer za routing key "fizika.algebra.pojmi"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_008() -> dict:
    area = "fizika"
    subarea = "algebra"
    question_type = "pojmi"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 8: {routing_key}"
    answer_queue = f"student_008 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_008", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 009: topic/kviz primer za routing key "matematika.anorganska.opisno"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_009() -> dict:
    area = "matematika"
    subarea = "anorganska"
    question_type = "opisno"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 9: {routing_key}"
    answer_queue = f"student_009 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_009", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 010: topic/kviz primer za routing key "biologija.mehanika.ja ne"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_010() -> dict:
    area = "biologija"
    subarea = "mehanika"
    question_type = "ja ne"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 10: {routing_key}"
    answer_queue = f"student_010 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_010", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 011: topic/kviz primer za routing key "kemija.deljenje.racun"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_011() -> dict:
    area = "kemija"
    subarea = "deljenje"
    question_type = "racun"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 11: {routing_key}"
    answer_queue = f"student_011 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_011", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 012: topic/kviz primer za routing key "fizika.algebra.pojmi"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_012() -> dict:
    area = "fizika"
    subarea = "algebra"
    question_type = "pojmi"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 12: {routing_key}"
    answer_queue = f"student_012 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_012", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 013: topic/kviz primer za routing key "matematika.anorganska.opisno"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_013() -> dict:
    area = "matematika"
    subarea = "anorganska"
    question_type = "opisno"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 13: {routing_key}"
    answer_queue = f"student_013 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_013", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 014: topic/kviz primer za routing key "biologija.mehanika.ja ne"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_014() -> dict:
    area = "biologija"
    subarea = "mehanika"
    question_type = "ja ne"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 14: {routing_key}"
    answer_queue = f"student_014 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_014", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 015: topic/kviz primer za routing key "kemija.deljenje.racun"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_015() -> dict:
    area = "kemija"
    subarea = "deljenje"
    question_type = "racun"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 15: {routing_key}"
    answer_queue = f"student_015 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_015", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: RabbitMQ / variacija / topic exchange
# OPIS: Variacija 016: topic/kviz primer za routing key "fizika.algebra.pojmi"; pokaze, ali bi na tako vprasanje odgovorili in kam bi odgovor poslali.
def topic_example_016() -> dict:
    area = "fizika"
    subarea = "algebra"
    question_type = "pojmi"
    routing_key = build_binding(area, subarea, question_type)
    allowed = (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )
    question = f"Primer vprasanja 16: {routing_key}"
    answer_queue = f"student_016 znam"
    return {
        "topic": "exchange",
        "routing_key": routing_key,
        "allowed": allowed,
        "question": question,
        "answer_queue": answer_queue,
    }

register("topic_example_016", "exchange", "Variacija na topic exchange in filtriranje vprasanj.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 001: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{4,6}\b/ nad besedilom "Ana and Bob walk. Eva listens.".
def regex_example_001() -> dict:
    text = "Ana and Bob walk. Eva listens."
    pattern = re.compile(r"\b[a-zA-Z]{4,6}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 1")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_001", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 002: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{5,7}\b/ nad besedilom "Regex is useful. Python likes patterns.".
def regex_example_002() -> dict:
    text = "Regex is useful. Python likes patterns."
    pattern = re.compile(r"\b[a-zA-Z]{5,7}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 2")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_002", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 003: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{6,8}\b/ nad besedilom "Oko je palindrom. Miza ni.".
def regex_example_003() -> dict:
    text = "Oko je palindrom. Miza ni."
    pattern = re.compile(r"\b[a-zA-Z]{6,8}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 3")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_003", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 004: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{3,5}\b/ nad besedilom "Socket and queue and influx.".
def regex_example_004() -> dict:
    text = "Socket and queue and influx."
    pattern = re.compile(r"\b[a-zA-Z]{3,5}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 4")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_004", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 005: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{4,6}\b/ nad besedilom "Tema and test and vaja.".
def regex_example_005() -> dict:
    text = "Tema and test and vaja."
    pattern = re.compile(r"\b[a-zA-Z]{4,6}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 5")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_005", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 006: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{5,7}\b/ nad besedilom "Ana and Bob walk. Eva listens.".
def regex_example_006() -> dict:
    text = "Ana and Bob walk. Eva listens."
    pattern = re.compile(r"\b[a-zA-Z]{5,7}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 6")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_006", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 007: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{6,8}\b/ nad besedilom "Regex is useful. Python likes patterns.".
def regex_example_007() -> dict:
    text = "Regex is useful. Python likes patterns."
    pattern = re.compile(r"\b[a-zA-Z]{6,8}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 7")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_007", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 008: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{3,5}\b/ nad besedilom "Oko je palindrom. Miza ni.".
def regex_example_008() -> dict:
    text = "Oko je palindrom. Miza ni."
    pattern = re.compile(r"\b[a-zA-Z]{3,5}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 8")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_008", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 009: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{4,6}\b/ nad besedilom "Socket and queue and influx.".
def regex_example_009() -> dict:
    text = "Socket and queue and influx."
    pattern = re.compile(r"\b[a-zA-Z]{4,6}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 9")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_009", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 010: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{5,7}\b/ nad besedilom "Tema and test and vaja.".
def regex_example_010() -> dict:
    text = "Tema and test and vaja."
    pattern = re.compile(r"\b[a-zA-Z]{5,7}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 10")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_010", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 011: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{6,8}\b/ nad besedilom "Ana and Bob walk. Eva listens.".
def regex_example_011() -> dict:
    text = "Ana and Bob walk. Eva listens."
    pattern = re.compile(r"\b[a-zA-Z]{6,8}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 11")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_011", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 012: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{3,5}\b/ nad besedilom "Regex is useful. Python likes patterns.".
def regex_example_012() -> dict:
    text = "Regex is useful. Python likes patterns."
    pattern = re.compile(r"\b[a-zA-Z]{3,5}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 12")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_012", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 013: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{4,6}\b/ nad besedilom "Oko je palindrom. Miza ni.".
def regex_example_013() -> dict:
    text = "Oko je palindrom. Miza ni."
    pattern = re.compile(r"\b[a-zA-Z]{4,6}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 13")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_013", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 014: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{5,7}\b/ nad besedilom "Socket and queue and influx.".
def regex_example_014() -> dict:
    text = "Socket and queue and influx."
    pattern = re.compile(r"\b[a-zA-Z]{5,7}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 14")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_014", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 015: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{6,8}\b/ nad besedilom "Tema and test and vaja.".
def regex_example_015() -> dict:
    text = "Tema and test and vaja."
    pattern = re.compile(r"\b[a-zA-Z]{6,8}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 15")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_015", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / besede + skupine
# OPIS: Variacija 016: regex vaja za iskanje besed dolocene dolzine, ponovljenih besed in boundary zadetkov; glavni regex je /\b[a-zA-Z]{3,5}\b/ nad besedilom "Ana and Bob walk. Eva listens.".
def regex_example_016() -> dict:
    text = "Ana and Bob walk. Eva listens."
    pattern = re.compile(r"\b[a-zA-Z]{3,5}\b")
    words = pattern.findall(text)
    repeated = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    repeated_found = repeated.findall(f"test test primer 16")
    boundary = re.compile(r"\bclass\b")
    boundary_hit = bool(boundary.search("class socket worker"))
    return {
        "topic": "regex",
        "pattern": pattern.pattern,
        "words": words,
        "repeated_found": repeated_found,
        "boundary_hit": boundary_hit,
    }

register("regex_example_016", "regex", "Variacija na regex iskanje besed in skupin.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 001: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_001() -> dict:
    raw_text = """Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.\nPirc, S. (2017). Osnove omrezne komunikacije.\nBizjak, P. (2021). Pregled dela z InfluxDB."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_001", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 002: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_002() -> dict:
    raw_text = """Kralj, T. (2024). Napredni socket primeri v Pythonu.\nHorvat, N. (2019). Casovne baze podatkov.\nZupan, M. (2018). Uvod v regularne izraze."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_002", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 003: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_003() -> dict:
    raw_text = """Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.\nPirc, S. (2017). Osnove omrezne komunikacije.\nBizjak, P. (2021). Pregled dela z InfluxDB."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_003", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 004: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_004() -> dict:
    raw_text = """Kralj, T. (2024). Napredni socket primeri v Pythonu.\nHorvat, N. (2019). Casovne baze podatkov.\nZupan, M. (2018). Uvod v regularne izraze."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_004", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 005: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_005() -> dict:
    raw_text = """Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.\nPirc, S. (2017). Osnove omrezne komunikacije.\nBizjak, P. (2021). Pregled dela z InfluxDB."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_005", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 006: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_006() -> dict:
    raw_text = """Kralj, T. (2024). Napredni socket primeri v Pythonu.\nHorvat, N. (2019). Casovne baze podatkov.\nZupan, M. (2018). Uvod v regularne izraze."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_006", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 007: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_007() -> dict:
    raw_text = """Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.\nPirc, S. (2017). Osnove omrezne komunikacije.\nBizjak, P. (2021). Pregled dela z InfluxDB."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_007", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 008: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_008() -> dict:
    raw_text = """Kralj, T. (2024). Napredni socket primeri v Pythonu.\nHorvat, N. (2019). Casovne baze podatkov.\nZupan, M. (2018). Uvod v regularne izraze."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_008", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 009: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_009() -> dict:
    raw_text = """Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.\nPirc, S. (2017). Osnove omrezne komunikacije.\nBizjak, P. (2021). Pregled dela z InfluxDB."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_009", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 010: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_010() -> dict:
    raw_text = """Kralj, T. (2024). Napredni socket primeri v Pythonu.\nHorvat, N. (2019). Casovne baze podatkov.\nZupan, M. (2018). Uvod v regularne izraze."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_010", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 011: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_011() -> dict:
    raw_text = """Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.\nPirc, S. (2017). Osnove omrezne komunikacije.\nBizjak, P. (2021). Pregled dela z InfluxDB."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_011", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: regex / variacija / bibliografija
# OPIS: Variacija 012: parsanje bibliografskih vrstic z regexom in sortiranje po letnici v slogu kolokvijske naloge.
def bibliography_example_012() -> dict:
    raw_text = """Kralj, T. (2024). Napredni socket primeri v Pythonu.\nHorvat, N. (2019). Casovne baze podatkov.\nZupan, M. (2018). Uvod v regularne izraze."""
    pattern = build_bibliography_pattern()
    parsed = []
    for match in pattern.finditer(raw_text):
        parsed.append((int(match.group("year")), match.group(0)))
    sorted_entries = [entry for _, entry in sorted(parsed, key=lambda item: item[0])]
    first_year = parsed[0][0] if parsed else None
    return {
        "topic": "bibliography",
        "count": len(parsed),
        "first_year_before_sort": first_year,
        "sorted_entries": sorted_entries,
    }

register("bibliography_example_012", "bibliography", "Variacija na sortiranje bibliografije po letnici.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 001: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_001_db za osebo Adam.
def influx_example_001() -> dict:
    point = build_temperature_point(12.9, 7.8, "2025-04-14T08:00:00", "Adam")
    database = "student_001_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=12.9,temperatura_2=7.8'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_001", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 002: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_002_db za osebo Eva.
def influx_example_002() -> dict:
    point = build_temperature_point(15.9, -3.1, "2025-04-14T08:05:00", "Eva")
    database = "student_002_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=15.9,temperatura_2=-3.1'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_002", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 003: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_003_db za osebo Eva.
def influx_example_003() -> dict:
    point = build_temperature_point(7.0, -5.4, "2025-04-14T08:15:00", "Eva")
    database = "student_003_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=7.0,temperatura_2=-5.4'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_003", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 004: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_004_db za osebo Adam.
def influx_example_004() -> dict:
    point = build_temperature_point(9.8, 0.4, "2025-04-14T08:20:00", "Adam")
    database = "student_004_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=9.8,temperatura_2=0.4'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_004", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 005: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_005_db za osebo Adam.
def influx_example_005() -> dict:
    point = build_temperature_point(13.3, 7.4, "2025-04-14T08:00:00", "Adam")
    database = "student_005_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=13.3,temperatura_2=7.4'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_005", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 006: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_006_db za osebo Eva.
def influx_example_006() -> dict:
    point = build_temperature_point(15.1, -2.3, "2025-04-14T08:05:00", "Eva")
    database = "student_006_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=15.1,temperatura_2=-2.3'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_006", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 007: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_007_db za osebo Eva.
def influx_example_007() -> dict:
    point = build_temperature_point(7.4, -5.8, "2025-04-14T08:15:00", "Eva")
    database = "student_007_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=7.4,temperatura_2=-5.8'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_007", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 008: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_008_db za osebo Adam.
def influx_example_008() -> dict:
    point = build_temperature_point(10.2, 0.0, "2025-04-14T08:20:00", "Adam")
    database = "student_008_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=10.2,temperatura_2=0.0'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_008", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 009: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_009_db za osebo Adam.
def influx_example_009() -> dict:
    point = build_temperature_point(12.5, 8.2, "2025-04-14T08:00:00", "Adam")
    database = "student_009_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=12.5,temperatura_2=8.2'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_009", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 010: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_010_db za osebo Eva.
def influx_example_010() -> dict:
    point = build_temperature_point(15.5, -2.7, "2025-04-14T08:05:00", "Eva")
    database = "student_010_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=15.5,temperatura_2=-2.7'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_010", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 011: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_011_db za osebo Eva.
def influx_example_011() -> dict:
    point = build_temperature_point(7.8, -6.2, "2025-04-14T08:15:00", "Eva")
    database = "student_011_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=7.8,temperatura_2=-6.2'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_011", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 012: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_012_db za osebo Adam.
def influx_example_012() -> dict:
    point = build_temperature_point(9.4, 0.8, "2025-04-14T08:20:00", "Adam")
    database = "student_012_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=9.4,temperatura_2=0.8'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_012", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 013: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_013_db za osebo Adam.
def influx_example_013() -> dict:
    point = build_temperature_point(12.9, 7.8, "2025-04-14T08:00:00", "Adam")
    database = "student_013_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Adam\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Adam temperatura_1=12.9,temperatura_2=7.8'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_013", "influx", "Variacija na upload temperatur in ekonomicen query.")

# NALOGA: InfluxDB / variacija / temperature query
# OPIS: Variacija 014: InfluxDB primer za temperature, line protocol in ekonomicen SELECT query v bazi student_014_db za osebo Eva.
def influx_example_014() -> dict:
    point = build_temperature_point(15.9, -3.1, "2025-04-14T08:05:00", "Eva")
    database = "student_014_db"
    measurement = point["measurement"]
    field = "temperatura_2"
    query = f'SELECT "{field}" FROM "{measurement}" WHERE "oseba"=\'Eva\' AND "{field}" < 0'
    line_protocol = f'{measurement},oseba=Eva temperatura_1=15.9,temperatura_2=-3.1'
    return {
        "topic": "influx",
        "database": database,
        "point": point,
        "query": query,
        "line_protocol": line_protocol,
    }

register("influx_example_014", "influx", "Variacija na upload temperatur in ekonomicen query.")

SOCKET_EXAMPLES: list[Callable[[], dict]] = [
    socket_example_001,
    socket_example_002,
    socket_example_003,
    socket_example_004,
    socket_example_005,
    socket_example_006,
    socket_example_007,
    socket_example_008,
    socket_example_009,
    socket_example_010,
    socket_example_011,
    socket_example_012,
    socket_example_013,
    socket_example_014,
    socket_example_015,
    socket_example_016,
    socket_example_017,
    socket_example_018,
    socket_example_019,
    socket_example_020,
    socket_example_021,
    socket_example_022,
    socket_example_023,
    socket_example_024,
]

QUEUE_EXAMPLES: list[Callable[[], dict]] = [
    queue_example_001,
    queue_example_002,
    queue_example_003,
    queue_example_004,
    queue_example_005,
    queue_example_006,
    queue_example_007,
    queue_example_008,
    queue_example_009,
    queue_example_010,
    queue_example_011,
    queue_example_012,
    queue_example_013,
    queue_example_014,
    queue_example_015,
    queue_example_016,
    queue_example_017,
    queue_example_018,
    queue_example_019,
    queue_example_020,
    queue_example_021,
    queue_example_022,
    queue_example_023,
    queue_example_024,
]

TOPIC_EXAMPLES: list[Callable[[], dict]] = [
    topic_example_001,
    topic_example_002,
    topic_example_003,
    topic_example_004,
    topic_example_005,
    topic_example_006,
    topic_example_007,
    topic_example_008,
    topic_example_009,
    topic_example_010,
    topic_example_011,
    topic_example_012,
    topic_example_013,
    topic_example_014,
    topic_example_015,
    topic_example_016,
]

REGEX_EXAMPLES: list[Callable[[], dict]] = [
    regex_example_001,
    regex_example_002,
    regex_example_003,
    regex_example_004,
    regex_example_005,
    regex_example_006,
    regex_example_007,
    regex_example_008,
    regex_example_009,
    regex_example_010,
    regex_example_011,
    regex_example_012,
    regex_example_013,
    regex_example_014,
    regex_example_015,
    regex_example_016,
]

BIBLIOGRAPHY_EXAMPLES: list[Callable[[], dict]] = [
    bibliography_example_001,
    bibliography_example_002,
    bibliography_example_003,
    bibliography_example_004,
    bibliography_example_005,
    bibliography_example_006,
    bibliography_example_007,
    bibliography_example_008,
    bibliography_example_009,
    bibliography_example_010,
    bibliography_example_011,
    bibliography_example_012,
]

INFLUX_EXAMPLES: list[Callable[[], dict]] = [
    influx_example_001,
    influx_example_002,
    influx_example_003,
    influx_example_004,
    influx_example_005,
    influx_example_006,
    influx_example_007,
    influx_example_008,
    influx_example_009,
    influx_example_010,
    influx_example_011,
    influx_example_012,
    influx_example_013,
    influx_example_014,
]

# NALOGA: demo / pregled zbirke
# OPIS: Pozene po en primer iz vsake glavne teme in vrne kratek demonstracijski rezultat.
def sample_run() -> dict:
    return {
        "socket": SOCKET_EXAMPLES[0](),
        "queue": QUEUE_EXAMPLES[0](),
        "exchange": TOPIC_EXAMPLES[0](),
        "regex": REGEX_EXAMPLES[0](),
        "bibliography": BIBLIOGRAPHY_EXAMPLES[0](),
        "influx": INFLUX_EXAMPLES[0](),
    }

# NALOGA: demo / statistika tem
# OPIS: Presteje, koliko primerov je v zbirki za socket, queue, regex, influx in ostale teme.
def topic_counts() -> dict:
    counts: dict[str, int] = {}
    for item in PRACTICE_REGISTRY:
        counts[item.topic] = counts.get(item.topic, 0) + 1
    return counts

# NALOGA: demo / preview funkcij
# OPIS: Vrne prvih nekaj imen registriranih primerov za hiter pregled vsebine datoteke.
def registry_preview(limit: int = 10) -> list[str]:
    return [f"{item.topic}: {item.name}" for item in PRACTICE_REGISTRY[:limit]]

# NALOGA: demo / izpis povzetka
# OPIS: Izpise stevilo primerov po temah in kratek pregled, da hitro vidis, kaj je v datoteki.
def print_summary() -> None:
    print(f"Skupno primerov: {len(PRACTICE_REGISTRY)}")
    print("Po temah:")
    for topic, count in sorted(topic_counts().items()):
        print(f"- {topic}: {count}")
    print("\nPrvih nekaj primerov:")
    for line in registry_preview():
        print(f"- {line}")

if __name__ == "__main__":
    print_summary()
    print("\nPrimer zagona:")
    print(json.dumps(sample_run(), ensure_ascii=False, indent=2, default=str))
