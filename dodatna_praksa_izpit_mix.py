"""
Bolj raznolika zbirka izpitnih primerov za predmet Razvoj strezniskih spletnih aplikacij.

Ta datoteka ni narejena kot 100 skoraj enakih variacij, ampak kot vec razlicnih
tipov nalog, ki pokrijejo:

- socket osnove
- socket sporocila s headerji
- chatroom protokol
- popravljanje napak v payloadu
- JSON in requests
- RabbitMQ queue, direct, fanout in topic
- regex naloge iz vaj in kolokvijev
- InfluxDB client, query, tags, WHERE
- nekaj mesanih primerov, kjer se teme prepletajo
"""

from __future__ import annotations

import json
import random
import re
import socket
import socketserver
import statistics
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

try:
    import requests
except ImportError:
    requests = None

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
SOCKET_PORT_ECHO = 1234
SOCKET_PORT_HEADER = 1235
RABBIT_HOST = "149.62.71.186"
RABBIT_USER = "martin"
RABBIT_PASSWORD = "martin00"
INFLUX_HOST = "149.62.71.186"
INFLUX_PORT = 8086
INFLUX_USER = "admin"
INFLUX_PASSWORD = "fis_influx"


@dataclass
class ExamTask:
    topic: str
    name: str
    summary: str


TASKS: list[ExamTask] = []


# NALOGA: helper / register / katalog
# OPIS: Registrira funkcijo v katalog tem, da se da pozneje izpisati seznam vseh tipov nalog v datoteki.
def register(topic: str, name: str, summary: str) -> None:
    TASKS.append(ExamTask(topic=topic, name=name, summary=summary))


# NALOGA: helper / odvisnosti / preverjanje paketov
# OPIS: Preveri, ali je zahtevani zunanji paket namescen, preden bi ga uporabili pri requests, pika ali influxdb primerih.
def require_package(name: str, obj: Any) -> None:
    if obj is None:
        raise RuntimeError(f"Manjka paket {name}.")


# NALOGA: socket / helper / header
# OPIS: Pripravi standardni 10-byte header z dolzino sporocila; to se uporablja v nalogah s headerji in chatroomu.
def make_header(payload: bytes) -> bytes:
    return f"{len(payload):<{HEADER_LENGTH}}".encode("utf-8")


# NALOGA: socket / helper / frame
# OPIS: Zdruzi header in payload v en paket, kot ga posiljamo pri socket nalogah s fiksnim formatom.
def encode_framed(payload: bytes) -> bytes:
    return make_header(payload) + payload


# NALOGA: socket / helper / frame decode
# OPIS: Razbije en paket na payload in preostanek buffra; to resuje tipicen problem delnega branja.
def decode_single_frame(packet: bytes) -> tuple[bytes, bytes]:
    header = packet[:HEADER_LENGTH]
    size = int(header.decode("utf-8").strip())
    payload = packet[HEADER_LENGTH : HEADER_LENGTH + size]
    rest = packet[HEADER_LENGTH + size :]
    return payload, rest


# NALOGA: socket / helper / dva frame-a
# OPIS: Dekodira strukturo header1+body1+header2+body2 iz vaje o sporocilih s headerji.
def decode_double_frame(packet: bytes) -> tuple[bytes, bytes]:
    first, rest = decode_single_frame(packet)
    second, _ = decode_single_frame(rest)
    return first, second


# NALOGA: socket / helper / redundanca
# OPIS: Potroji payload za primer protokola, odpornega na eno napako v vsebini sporocila.
def triplicate_payload(payload: bytes) -> bytes:
    return payload + payload + payload


# NALOGA: socket / helper / popravilo napake
# OPIS: Obnovi pravilen payload iz treh kopij in tako resuje kolokvijski primer z okvaro enega byta.
def restore_triplicated_payload(payload: bytes) -> bytes:
    if len(payload) % 3 != 0:
        raise ValueError("Payload ni sestavljen iz treh enakih delov.")

    size = len(payload) // 3
    a = payload[:size]
    b = payload[size : 2 * size]
    c = payload[2 * size :]

    if a == b or a == c:
        return a
    if b == c:
        return b

    fixed = bytearray()
    for index in range(size):
        trio = (a[index], b[index], c[index])
        if trio[0] == trio[1] or trio[0] == trio[2]:
            fixed.append(trio[0])
        elif trio[1] == trio[2]:
            fixed.append(trio[1])
        else:
            raise ValueError("Napaka je na vec kot enem bytu.")
    return bytes(fixed)


# NALOGA: socket / helper / checksum
# OPIS: Izracuna preprost XOR checksum za primer, ko hoces ročno preverjati integriteto sporocila.
def xor_checksum(data: bytes) -> int:
    result = 0
    for byte in data:
        result ^= byte
    return result


# NALOGA: json / helper / statistika
# OPIS: Izracuna drsece povprecje, uporabno pri covid JSON ali drugih casovnih serijah.
def moving_average(values: list[float], window: int) -> list[float]:
    if window <= 0:
        raise ValueError("Window mora biti pozitiven.")
    if len(values) < window:
        return []
    result = []
    for start in range(len(values) - window + 1):
        chunk = values[start : start + window]
        result.append(sum(chunk) / window)
    return result


# NALOGA: InfluxDB / helper / cas
# OPIS: Pretvori ISO timestamp v sekunde, da lahko pravilno pripravis x-os za grafe.
def parse_iso_seconds(timestamp: str) -> float:
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp()


# NALOGA: JSON / helper / serializacija
# OPIS: Serializira Python strukturo v JSON, da jo lahko posljemo prek API ali RabbitMQ.
def safe_json_dumps(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True)


SAMPLE_BIBLIOGRAPHY = [
    "Novak, A. (2022). RabbitMQ pri porazdeljenih sistemih.",
    "Pirc, S. (2017). Osnove omrezne komunikacije.",
    "Bizjak, P. (2021). Pregled dela z InfluxDB.",
    "Horvat, N. (2019). Casovne baze podatkov.",
    "Zupan, M. (2018). Uvod v regularne izraze.",
]

SAMPLE_TEMPERATURE_LINES = [
    "12.5,8.2,2025-04-14T08:00:00,Adam",
    "15.1,-2.3,2025-04-14T08:05:00,Eva",
    "11.9,1.2,2025-04-14T08:10:00,Adam",
    "7.0,-5.4,2025-04-14T08:15:00,Eva",
    "9.4,0.8,2025-04-14T08:20:00,Adam",
    "6.6,-0.7,2025-04-14T08:25:00,Eva",
]

SAMPLE_COVID_STATS = [
    {"date": "2025-03-01", "positive": 21, "city": "Maribor"},
    {"date": "2025-03-02", "positive": 25, "city": "Maribor"},
    {"date": "2025-03-03", "positive": 17, "city": "Ljubljana"},
    {"date": "2025-03-04", "positive": 14, "city": "Maribor"},
    {"date": "2025-03-05", "positive": 11, "city": "Maribor"},
    {"date": "2025-03-06", "positive": 9, "city": "Maribor"},
    {"date": "2025-03-07", "positive": 13, "city": "Maribor"},
    {"date": "2025-03-08", "positive": 12, "city": "Maribor"},
]

SAMPLE_LOG_LINES = [
    "INFO 2025-04-10 user=ana action=login",
    "WARNING 2025-04-10 user=eva action=timeout",
    "ERROR 2025-04-10 user=adam action=disconnect",
]


# NALOGA: helper / grupiranje podatkov
# OPIS: Skupine elemente po izbranem kljucu; uporabno pri JSON in tag-based analizah.
def grouped_by(items: Iterable[dict], key: str) -> dict[str, list[dict]]:
    result: dict[str, list[dict]] = defaultdict(list)
    for item in items:
        result[str(item[key])].append(item)
    return dict(result)


# NALOGA: socket / helper / primerjava vsebin
# OPIS: Vrne daljso od dveh vsebin, kar je tocno odgovor iz vaje 2 o headerjih.
def choose_longer_text(a: str, b: str) -> str:
    return a if len(a) >= len(b) else b


# NALOGA: InfluxDB / helper / datoteka temperatur
# OPIS: Pretvori vrstico oblike T1,T2,cas,oseba v InfluxDB point za kolokvijsko nalogo z Evo in Adamom.
def parse_temperature_line(line: str) -> dict[str, Any]:
    left, person = line.rsplit(",", maxsplit=1)
    t1, t2, ts = [part.strip() for part in left.split(",")]
    return {
        "measurement": "Temperature",
        "tags": {"oseba": person.strip()},
        "time": ts,
        "fields": {
            "T1": float(t1),
            "T2": float(t2),
        },
    }


# NALOGA: InfluxDB / helper / priprava za graf
# OPIS: Iz pointov pripravi x in y sezname za risanje time series v Pythonu.
def points_to_xy(points: list[dict[str, Any]], field: str) -> tuple[list[float], list[float]]:
    xs = []
    ys = []
    for point in points:
        xs.append(parse_iso_seconds(point["time"]))
        ys.append(float(point[field]))
    if xs:
        base = xs[0]
        xs = [value - base for value in xs]
    return xs, ys


register("helpers", "make_header", "Priprava 10-byte headerja za socket sporocila.")
register("helpers", "decode_double_frame", "Dekodiranje dveh zaporednih framed sporocil.")
register("helpers", "restore_triplicated_payload", "Popravljanje 1-byte napake z glasovanjem vecine.")
register("helpers", "xor_checksum", "Preprost checksum za lastni protokol.")
register("helpers", "parse_temperature_line", "Pretvorba vrstice iz datoteke v InfluxDB point.")


# NALOGA: socket / vaja 1 / client echo
# OPIS: Pripravi konkreten client primer za povezavo na 149.62.71.186:1234 in posiljanje UTF-8 sporocila "Zivjo!".
def socket_vaja1_client_message(message: str = "Zivjo!") -> dict[str, Any]:
    payload = message.encode("utf-8")
    return {
        "host": SOCKET_HOST,
        "port": SOCKET_PORT_ECHO,
        "payload": payload,
        "decoded": payload.decode("utf-8"),
    }


# NALOGA: socket / vaja 1 / server uppercase
# OPIS: Resi serverski del vaje 1: prejeto sporocilo vrne z velikimi crkami.
def socket_vaja1_uppercase_response(message: str) -> str:
    return message.upper()


# NALOGA: socket / vaja 1 / server zanka
# OPIS: Pokaze, kako bi server zaporedno obdelal vec sporocil in za vsako vrnil uppercase odgovor.
def socket_vaja1_server_iteration(messages: list[str]) -> list[str]:
    return [socket_vaja1_uppercase_response(message) for message in messages]


# NALOGA: socket / vaja 2 / headerji
# OPIS: Sestavi paket header1+vsebina1+header2+vsebina2 za nalogo o dveh zaporednih sporocilih.
def socket_vaja2_build_packet(message1: str, message2: str) -> bytes:
    first = encode_framed(message1.encode("utf-8"))
    second = encode_framed(message2.encode("utf-8"))
    return first + second


# NALOGA: socket / vaja 2 / izbira daljse vsebine
# OPIS: Dekodira obe vsebini iz paketa in vrne daljso, kot zahteva serverski del vaje 2.
def socket_vaja2_server_parse_and_answer(packet: bytes) -> str:
    first, second = decode_double_frame(packet)
    text1 = first.decode("utf-8")
    text2 = second.decode("utf-8")
    return choose_longer_text(text1, text2)


# NALOGA: socket / vaja 2 / celoten primer
# OPIS: Zdruzi sestavo paketa in serverski odgovor v enem konkretnem testnem primeru.
def socket_vaja2_round_trip(message1: str, message2: str) -> dict[str, Any]:
    packet = socket_vaja2_build_packet(message1, message2)
    longer = socket_vaja2_server_parse_and_answer(packet)
    return {
        "packet": packet,
        "answer": longer,
    }


# NALOGA: socket / chatroom / username frame
# OPIS: Zakodira uporabnisko ime kot header+ime za chatroom protokol iz vaj.
def socket_chat_encode_username(username: str) -> bytes:
    return encode_framed(username.encode("utf-8"))


# NALOGA: socket / chatroom / message frame
# OPIS: Zakodira chat sporocilo kot header+sporocilo za chatroom clienta.
def socket_chat_encode_message(message: str) -> bytes:
    return encode_framed(message.encode("utf-8"))


# NALOGA: socket / chatroom / outgoing packets
# OPIS: Pripravi oba izhodna paketa, ki ju client potrebuje: username packet in message packet.
def socket_chat_build_outgoing(username: str, message: str) -> dict[str, bytes]:
    return {
        "username_packet": socket_chat_encode_username(username),
        "message_packet": socket_chat_encode_message(message),
    }


# NALOGA: socket / chatroom / incoming decode
# OPIS: Dekodira prejeto kombinacijo username+message iz chatroom streznika.
def socket_chat_decode_incoming(packet: bytes) -> dict[str, str]:
    username, message = decode_double_frame(packet)
    return {
        "username": username.decode("utf-8"),
        "message": message.decode("utf-8"),
    }


# NALOGA: socket / chatroom / broadcast
# OPIS: Vrne seznam vseh prejemnikov razen posiljatelja; to je tipicna logika chatroom streznika.
def socket_chat_broadcast_targets(sender: str, users: list[str]) -> list[str]:
    return [user for user in users if user != sender]


# NALOGA: socket / chatroom / cleanup
# OPIS: Odstrani uporabnika iz seznama aktivnih povezav po prekinitvi povezave.
def socket_chat_disconnect_cleanup(active: dict[str, str], username: str) -> dict[str, str]:
    remaining = dict(active)
    remaining.pop(username, None)
    return remaining


# NALOGA: socket / chatroom / zgodovina
# OPIS: Doda novo vrstico v zgodovino klepeta oblike uporabnik: sporocilo.
def socket_chat_history_append(history: list[str], username: str, message: str) -> list[str]:
    return history + [f"{username}: {message}"]


# NALOGA: socket / kolokvij / redundanten payload
# OPIS: Sestavi paket s trojno kopijo sporocila za protokol, odporen na eno napako v vsebini.
def socket_crc_build_packet(message: str) -> bytes:
    payload = triplicate_payload(message.encode("utf-8"))
    return encode_framed(payload)


# NALOGA: socket / kolokvij / popravilo payloada
# OPIS: Iz prejetega paketa obnovi pravilno sporocilo z vecinskim glasovanjem po bytih.
def socket_crc_repair_from_packet(packet: bytes) -> str:
    payload, _ = decode_single_frame(packet)
    repaired = restore_triplicated_payload(payload)
    return repaired.decode("utf-8")


# NALOGA: socket / dodatni primer / checksum
# OPIS: Sestavi paket s payloadom in dodatnim checksum fieldom kot alternativo trojni redundanci.
def socket_checksum_build_packet(message: str) -> bytes:
    payload = message.encode("utf-8")
    checksum = xor_checksum(payload)
    body = encode_framed(payload) + encode_framed(str(checksum).encode("utf-8"))
    return body


# NALOGA: socket / dodatni primer / checksum verify
# OPIS: Preveri, ali se prejeti checksum ujema s ponovno izracunanim checksumom payloada.
def socket_checksum_validate_packet(packet: bytes) -> bool:
    payload, rest = decode_single_frame(packet)
    checksum_text, _ = decode_single_frame(rest)
    expected = int(checksum_text.decode("utf-8"))
    actual = xor_checksum(payload)
    return actual == expected


# NALOGA: socket / pomembna past / recv ni nujno cel
# OPIS: Simulira recv v vec kosih in pokaze, kako iz buffra postopoma izlusci vec framed sporocil.
def socket_partial_read_simulation(chunks: list[bytes]) -> list[bytes]:
    buffer = b"".join(chunks)
    messages = []
    while buffer:
        payload, buffer = decode_single_frame(buffer)
        messages.append(payload)
    return messages


# NALOGA: socket / dodatni primer / reconnect
# OPIS: Generira zamike za ponovne poizkuse povezave, npr. pri padcu serverja ali time-outu.
def socket_retry_policy(max_attempts: int, initial_delay: float) -> list[float]:
    delays = []
    delay = initial_delay
    for _ in range(max_attempts):
        delays.append(delay)
        delay *= 2
    return delays


# NALOGA: socket / socketserver / handler
# OPIS: Vrne primer handler razreda za socketserver, kjer server vraca uppercase echo odgovor.
def socketserver_example_handler_class() -> type[socketserver.BaseRequestHandler]:
    class UpperHandler(socketserver.BaseRequestHandler):
        # NALOGA: socket / socketserver / handle method
        # OPIS: Notranja metoda handlerja, ki sprejme podatke od clienta in vrne uppercase echo odgovor.
        def handle(self) -> None:
            data = self.request.recv(1024)
            self.request.sendall(data.decode("utf-8").upper().encode("utf-8"))

    return UpperHandler


# NALOGA: socket / dodatni primer / vrsticni tok
# OPIS: Pretvori tok bytov v tekstovne vrstice, kar pride prav pri line-based protokolih.
def socket_stream_to_lines(stream: bytes) -> list[str]:
    return [line.decode("utf-8") for line in stream.splitlines() if line.strip()]


# NALOGA: socket / dodatni primer / posiljanje datoteke
# OPIS: Razdeli datoteko na manjse kose za simulacijo posiljanja po socketu.
def socket_file_sender_chunks(path: Path, chunk_size: int = 8) -> list[bytes]:
    data = path.read_bytes()
    return [data[index : index + chunk_size] for index in range(0, len(data), chunk_size)]


register("socket", "socket_vaja1_client_message", "Enostaven client za posiljanje UTF-8 sporocila.")
register("socket", "socket_vaja2_build_packet", "Sporocilo tipa header1 body1 header2 body2.")
register("socket", "socket_chat_decode_incoming", "Dekodiranje prejetega chatroom paketa.")
register("socket", "socket_crc_repair_from_packet", "Primer protokola, odpornega na 1-byte napako.")
register("socket", "socket_checksum_validate_packet", "Preverjanje checksuma pri sprejemu.")
register("socket", "socket_partial_read_simulation", "Vadba za nepopolne recv() klice.")
register("socket", "socketserver_example_handler_class", "socketserver handler za echo/uppercase primer.")


# NALOGA: JSON / API / requests zacetek
# OPIS: Vrne osnovni requests.get + response.json template za naloge s JSON API-jem.
def json_requests_template(url: str) -> str:
    return (
        "import requests\n"
        f"response = requests.get({url!r})\n"
        "data = response.json()\n"
    )


# NALOGA: JSON / covid / dnevni pozitivni
# OPIS: Iz JSON podatkov pripravi pare datum-stevilo pozitivnih za dnevni graf.
def json_extract_daily_positive(rows: list[dict[str, Any]]) -> list[tuple[str, int]]:
    return [(row["date"], int(row["positive"])) for row in rows]


# NALOGA: JSON / covid / filtriranje mesta
# OPIS: Iz seznama JSON zapisov izbere samo vrstice za izbrano mesto, npr. Maribor.
def json_filter_city(rows: list[dict[str, Any]], city: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["city"] == city]


# NALOGA: JSON / covid / tedensko povprecje
# OPIS: Izracuna povprecje pozitivnih primerov za izbrano mesto, kot pri nalogi za Maribor.
def json_weekly_average_city(rows: list[dict[str, Any]], city: str) -> float:
    city_rows = json_filter_city(rows, city)
    positives = [int(row["positive"]) for row in city_rows]
    if not positives:
        return 0.0
    return statistics.mean(positives)


# NALOGA: JSON / covid / maksimumi
# OPIS: Vrne dneve z najvec pozitivnimi primeri za hitro statistiko ali graf.
def json_top_positive_days(rows: list[dict[str, Any]], top_n: int = 3) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda row: int(row["positive"]), reverse=True)[:top_n]


# NALOGA: JSON / ciscenje podatkov
# OPIS: Zapolni manjkajoce vrednosti positive, da analiza ne pade zaradi nepopolnih JSON zapisov.
def json_fill_missing_positive(rows: list[dict[str, Any]], default: int = 0) -> list[dict[str, Any]]:
    fixed = []
    for row in rows:
        item = dict(row)
        item["positive"] = int(item.get("positive", default))
        fixed.append(item)
    return fixed


# NALOGA: JSON / priprava za graf
# OPIS: Iz JSON seznamov pripravi x in y polji za risanje v matplotlib ali podobnem orodju.
def json_build_plot_series(rows: list[dict[str, Any]]) -> dict[str, list[Any]]:
    return {
        "x": [row["date"] for row in rows],
        "y": [int(row["positive"]) for row in rows],
    }


# NALOGA: JSON / grupiranje po mestu
# OPIS: Zdruzi zapise po mestu, kadar hoces primerjati vec lokacij.
def json_group_by_city(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    return grouped_by(rows, "city")


# NALOGA: JSON / helper / ugnezden dostop
# OPIS: Varno dostopa do globlje ugnezdenih kljucev brez KeyError napake.
def json_nested_lookup(data: dict[str, Any], path: list[str], default: Any = None) -> Any:
    current = data
    for key in path:
        if not isinstance(current, dict) or key not in current:
            return default
        current = current[key]
    return current


# NALOGA: JSON / statistika
# OPIS: Vrne count, min, max in average za numericna polja v JSON naboru.
def json_stats_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    positives = [int(row["positive"]) for row in rows]
    return {
        "count": len(rows),
        "max": max(positives),
        "min": min(positives),
        "avg": statistics.mean(positives),
    }


register("json", "json_extract_daily_positive", "Priprava dnevne serije za risanje.")
register("json", "json_weekly_average_city", "Tedensko povprecje za izbrano mesto.")
register("json", "json_top_positive_days", "Najvecji dnevi po stevilu pozitivnih.")
register("json", "json_nested_lookup", "Varno branje ugnezdenih JSON podatkov.")
register("json", "json_stats_summary", "Hiter pregled minimum, maksimum, povprecje.")


# NALOGA: RabbitMQ / helper / povezava
# OPIS: Pripravi pika ConnectionParameters z gostiteljem in credentials za vse RabbitMQ naloge.
def rabbit_connection_parameters():
    require_package("pika", pika)
    credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASSWORD)
    return pika.ConnectionParameters(RABBIT_HOST, credentials=credentials)


# NALOGA: RabbitMQ / osnove / hello_queue
# OPIS: Najosnovnejsi sending primer: kaj se poslje na queue in s katerim routing keyem.
def rabbit_hello_publish(queue: str, body: str) -> dict[str, Any]:
    return {
        "exchange": "",
        "routing_key": queue,
        "body": body,
    }


# NALOGA: RabbitMQ / helper / unikatno ime
# OPIS: Sestavi unikatno ime queuea iz prefixa in uporabnika, kot pogosto zahtevajo vaje.
def rabbit_unique_queue_name(prefix: str, user: str) -> str:
    safe_user = user.lower().replace(" ", "_")
    return f"{prefix}_{safe_user}"


# NALOGA: RabbitMQ / osnove / stevec sporocil
# OPIS: Pripravi zaporedna stevila 1,2,3,... za producer, ki posilja vsako sekundo novo sporocilo.
def rabbit_counter_messages(count: int) -> list[str]:
    return [str(index) for index in range(1, count + 1)]


# NALOGA: RabbitMQ / work queue / random taski
# OPIS: Naredi nakljucna stevila med 5 in 15 za vajo, kjer worker spi N sekund.
def rabbit_workqueue_task_numbers(count: int, low: int = 5, high: int = 15) -> list[int]:
    return [random.randint(low, high) for _ in range(count)]


# NALOGA: RabbitMQ / work queue / durable publish
# OPIS: Pripravi seznam persistent sporocil za durable queue v producer-worker scenariju.
def rabbit_workqueue_publish_payloads(numbers: list[int]) -> list[dict[str, Any]]:
    return [
        {
            "exchange": "",
            "routing_key": "task",
            "body": str(number),
            "persistent": True,
        }
        for number in numbers
    ]


# NALOGA: RabbitMQ / work queue / worker obnasanje
# OPIS: Opise workerja, ki za vsako nalogo spi N sekund, uporablja manual ack in prefetch_count=1.
def rabbit_worker_sleep_plan(number: int) -> dict[str, Any]:
    return {
        "seconds_to_sleep": number,
        "manual_ack": True,
        "prefetch_count": 1,
    }


# NALOGA: RabbitMQ / kolokvij / mnozenje para
# OPIS: Sestavi job z a,b,job_id in results_queue za nalogo, kjer dva workerja racunata zmnozek.
def rabbit_mul_job(a: int, b: int, results_queue: str, job_id: int) -> str:
    return safe_json_dumps({"a": a, "b": b, "results_queue": results_queue, "job_id": job_id})


# NALOGA: RabbitMQ / kolokvij / rezultat workerja
# OPIS: Iz JSON joba sestavi besedilo oblike 3x5=15 in doda ime workerja.
def rabbit_mul_result(body: str, worker: str) -> dict[str, Any]:
    job = json.loads(body)
    return {
        "job_id": job["job_id"],
        "worker": worker,
        "text": f'{job["a"]}x{job["b"]}={job["a"] * job["b"]}',
    }


# NALOGA: RabbitMQ / kolokvij / worker se boji 1
# OPIS: Preveri, ali job vsebuje stevilo 1 in zato predstavlja problem za drugega workerja.
def rabbit_worker_scared_of_one(body: str) -> bool:
    job = json.loads(body)
    return 1 in (job["a"], job["b"])


# NALOGA: RabbitMQ / direct exchange / print all
# OPIS: Vrne bindinge info, warning in error za aplikacijo, ki izpisuje vsa sporocila.
def rabbit_direct_exchange_bindings_all() -> list[str]:
    return ["info", "warning", "error"]


# NALOGA: RabbitMQ / direct exchange / save warnings
# OPIS: Vrne bindinge warning in error za aplikacijo, ki zapisuje samo pomembne dogodke.
def rabbit_direct_exchange_bindings_warn_error() -> list[str]:
    return ["warning", "error"]


# NALOGA: RabbitMQ / direct exchange / generiranje loga
# OPIS: Ustvari sporocilo z nivojem in trenutnim casom za direct exchange nalogo.
def rabbit_direct_log_line(level: str) -> str:
    now = datetime.now().isoformat(timespec="seconds")
    return f"{level.upper()} {now}"


# NALOGA: RabbitMQ / direct exchange / datoteka
# OPIS: Doda warning ali error v besedilo datoteke, info pa ignorira; to je tocno druga aplikacija iz vaj.
def rabbit_direct_file_consumer_append(existing: str, level: str, body: str) -> str:
    if level not in {"warning", "error"}:
        return existing
    line = f"{level.upper()} {body}"
    if not existing:
        return line
    return existing + "\n" + line


# NALOGA: RabbitMQ / fanout / chatroom sender
# OPIS: Pripravi sporocilo uporabnik:sporocilo za fanout exchange logs.
def rabbit_fanout_chat_publish(username: str, message: str) -> dict[str, str]:
    return {
        "exchange": "logs",
        "body": f"{username}: {message}",
    }


# NALOGA: RabbitMQ / fanout / chatroom receiver
# OPIS: Opise receiver setup z exclusive queue, vezanim na fanout exchange logs.
def rabbit_fanout_receiver_setup() -> dict[str, Any]:
    return {
        "exchange": "logs",
        "exchange_type": "fanout",
        "queue": "",
        "exclusive": True,
    }


# NALOGA: RabbitMQ / topic / fox binding
# OPIS: Vrne binding *.fox.* za nalogo, kjer lovimo samo sporocila o lisici.
def rabbit_topic_binding_fox() -> str:
    return "*.fox.*"


# NALOGA: RabbitMQ / topic / big.fox resend logika
# OPIS: Preveri, ali je routing key big.fox.*, kar pomeni da moramo sporocilo poslati se enkrat.
def rabbit_topic_should_resend(routing_key: str) -> bool:
    size, animal, _ = routing_key.split(".")
    return size == "big" and animal == "fox"


# NALOGA: RabbitMQ / topic / resend key
# OPIS: Iz routing keya naredi novo obliko big.fox.resend ali small.fox.resend.
def rabbit_topic_resend_key(routing_key: str) -> str:
    size, animal, _ = routing_key.split(".")
    return f"{size}.{animal}.resend"


# NALOGA: RabbitMQ / kolokvij / filtriranje vprasanj
# OPIS: Resi pravilo: odgovarjamo na matematika.*, biologija.deljenje.* ali *.*.ja ne.
def rabbit_quiz_should_answer(routing_key: str) -> bool:
    area, subarea, question_type = routing_key.split(".")
    return (
        area == "matematika"
        or (area == "biologija" and subarea == "deljenje")
        or question_type == "ja ne"
    )


# NALOGA: RabbitMQ / kolokvij / potrebni bindingi
# OPIS: Vrne tri bindinge, s katerimi ujamemo dovoljena kviz vprasanja cim prej.
def rabbit_quiz_bindings() -> list[str]:
    return ["matematika.#", "biologija.deljenje.*", "*.*.ja ne"]


# NALOGA: RabbitMQ / kolokvij / queue za odgovore
# OPIS: Sestavi queue oblike "ime priimek znam" za posiljanje odgovorov nazaj.
def rabbit_quiz_answer_queue(full_name: str) -> str:
    return f"{full_name} znam"


# NALOGA: RabbitMQ / fanout / ena aplikacija
# OPIS: Pokaze tezjo varianto chatrooma, kjer en program hkrati posilja in prejema sporocila.
def rabbit_single_program_chat_step(username: str, outgoing: str, incoming: list[str]) -> dict[str, Any]:
    return {
        "published": rabbit_fanout_chat_publish(username, outgoing),
        "received": incoming,
    }


# NALOGA: RabbitMQ / JSON sporocilo
# OPIS: Pripravi JSON body s senzorjem, vrednostjo in casom za posiljanje prek queuea.
def rabbit_json_message(sensor: str, value: float) -> str:
    return safe_json_dumps(
        {
            "sensor": sensor,
            "value": value,
            "time": datetime.now().isoformat(timespec="seconds"),
        }
    )


# NALOGA: RabbitMQ + InfluxDB / bridge
# OPIS: Pretvori prejeto RabbitMQ JSON sporocilo v InfluxDB point za nadaljnje shranjevanje.
def rabbit_message_to_influx_point(body: str) -> dict[str, Any]:
    data = json.loads(body)
    return {
        "measurement": "sensor_data",
        "tags": {"sensor": data["sensor"]},
        "time": data["time"],
        "fields": {"value": float(data["value"])},
    }


register("rabbitmq", "rabbit_hello_publish", "Najosnovnejsi queue primer hello_queue.")
register("rabbitmq", "rabbit_workqueue_publish_payloads", "Durable queue in persistent messages.")
register("rabbitmq", "rabbit_mul_job", "Kolokvijski producer za pare stevil.")
register("rabbitmq", "rabbit_worker_scared_of_one", "Worker, ki se izogiba stevilu 1.")
register("rabbitmq", "rabbit_direct_exchange_bindings_all", "Direct exchange za info/warning/error.")
register("rabbitmq", "rabbit_direct_file_consumer_append", "Consumer, ki warning/error zapisuje v datoteko.")
register("rabbitmq", "rabbit_fanout_chat_publish", "Chatroom prek fanout exchange.")
register("rabbitmq", "rabbit_single_program_chat_step", "Lazja in tezja fanout chat varianta v enem mestu.")
register("rabbitmq", "rabbit_topic_should_resend", "Topic naloga z big.fox.* resend logiko.")
register("rabbitmq", "rabbit_quiz_should_answer", "Filtriranje vprasanj iz kolokvija.")
register("rabbitmq", "rabbit_message_to_influx_point", "Pretvorba RabbitMQ JSON v InfluxDB point.")


# NALOGA: regex / vaje / zacetek stavka ali po and
# OPIS: Poisce besede, ki so na zacetku stavka ali sledijo besedi "and".
def regex_words_at_sentence_start_or_after_and(text: str) -> list[str]:
    pattern = re.compile(r"(^\w+\b)|and\s*(\b\w+\b)|[.]\s+(\b\w+\b)", re.IGNORECASE)
    result = []
    for groups in pattern.findall(text):
        result.extend([group for group in groups if group])
    return result


# NALOGA: regex / vaje / samoglasnik-soglasnik
# OPIS: Poisce besede, ki se zacnejo s samoglasnikom in koncajo s soglasnikom.
def regex_words_start_vowel_end_consonant(text: str) -> list[str]:
    pattern = re.compile(r"\b[aeiou]\w+[^aeiou\s]\b", re.IGNORECASE)
    return pattern.findall(text)


# NALOGA: regex / vaje / znotraj oklepajev
# OPIS: Vrne vsebino v oklepajih brez samih oklepajev z uporabo non-greedy iskanja.
def regex_inside_parentheses(text: str) -> list[str]:
    pattern = re.compile(r"(?<=\().*?(?=\))")
    return pattern.findall(text)


# NALOGA: regex / dodatni helper / palindromske skupine
# OPIS: Vrne ujemajoce skupine za petmestna palindromska stevila s povratnimi referencami.
def regex_five_digit_palindromes(text: str) -> list[str]:
    pattern = re.compile(r"(\d)(\d)(\d)(\2)(\1)")
    return pattern.findall(text)


# NALOGA: regex / vaje / petmestna palindromska stevila
# OPIS: Vrne konkretne nize kot 12321 ali 11111 iz vhodnega besedila.
def regex_five_digit_palindrome_strings(text: str) -> list[str]:
    pattern = re.compile(r"\b(\d)(\d)(\d)(\2)(\1)\b")
    return [match.group(0) for match in pattern.finditer(text)]


# NALOGA: regex / vaje / trimestni stringi brez sosednjih stevil
# OPIS: Poisce 3-znakovne nize, ki jim ne sledi stevilo in pred njimi ni stevila.
def regex_three_char_not_near_digits(text: str) -> list[str]:
    pattern = re.compile(r"(?<!\d)\w{3}(?!\d)")
    return pattern.findall(text)


# NALOGA: regex / dodatni primer / podvojena beseda
# OPIS: Najde zaporedno ponovljeno besedo z named group in backreference.
def regex_repeated_word(text: str) -> list[str]:
    pattern = re.compile(r"\b(?P<word>\w+)\s+(?P=word)\b", re.IGNORECASE)
    return pattern.findall(text)


# NALOGA: regex / kolokvij / parsanje bibliografije
# OPIS: Iz bibliografskih vrstic izloci avtorja, letnico in naslov v strukturirani obliki.
def regex_extract_bibliography_entries(text: str) -> list[dict[str, str]]:
    pattern = re.compile(
        r"^(?P<author>.+?)\s+\((?P<year>\d{4})\)\.\s+(?P<title>.+)$",
        re.MULTILINE,
    )
    return [match.groupdict() for match in pattern.finditer(text)]


# NALOGA: regex / kolokvij / sortiranje bibliografije
# OPIS: Uporabi parsanje z regexom in vrne bibliografijo sortirano po letnici.
def regex_sort_bibliography_by_year(entries: list[str]) -> list[str]:
    text = "\n".join(entries)
    parsed = regex_extract_bibliography_entries(text)
    by_line = {entry["title"]: entry for entry in parsed}
    sorted_entries = sorted(parsed, key=lambda item: int(item["year"]))
    rebuilt = []
    for entry in sorted_entries:
        rebuilt.append(f'{entry["author"]} ({entry["year"]}). {entry["title"]}')
    return rebuilt


# NALOGA: regex / kolokvij / preveden regex za palindrome
# OPIS: Sestavi re.compile vzorec, ki prepozna palindrome do izbrane dolzine.
def regex_compile_palindromes_up_to(max_len: int) -> re.Pattern[str]:
    letter = r"[A-Za-z]"
    parts = []
    for size in range(1, max_len + 1):
        half = size // 2
        prefix = "".join(f"(?P<g{size}_{index}>{letter})" for index in range(1, half + 1))
        middle = letter if size % 2 else ""
        suffix = "".join(f"(?P=g{size}_{index})" for index in range(half, 0, -1))
        parts.append("^" + prefix + middle + suffix + "$")
    return re.compile("|".join(parts), re.IGNORECASE)


# NALOGA: regex / kolokvij / preverjanje palindroma
# OPIS: S pomocjo prevedenega regexa pove, ali je dana beseda palindrom.
def regex_match_palindrome(word: str, max_len: int = 9) -> bool:
    pattern = regex_compile_palindromes_up_to(max_len)
    return bool(pattern.match(word))


# NALOGA: regex / dodatni primer / log line
# OPIS: S pomocjo named groups razbere level, datum, user in action iz log vrstice.
def regex_parse_log_line(line: str) -> dict[str, str] | None:
    pattern = re.compile(
        r"^(?P<level>INFO|WARNING|ERROR)\s+(?P<date>\d{4}-\d{2}-\d{2})\s+user=(?P<user>\w+)\s+action=(?P<action>\w+)$"
    )
    match = pattern.match(line)
    return match.groupdict() if match else None


# NALOGA: regex / dodatni primer / emaili
# OPIS: Iz besedila izloci email naslove kot primer prakticne validacije.
def regex_extract_emails(text: str) -> list[str]:
    pattern = re.compile(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b")
    return pattern.findall(text)


# NALOGA: regex / dodatni primer / ipv4 validacija
# OPIS: Preveri, ali niz predstavlja veljaven IPv4 naslov.
def regex_validate_ipv4(text: str) -> bool:
    chunk = r"(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
    pattern = re.compile(rf"^{chunk}\.{chunk}\.{chunk}\.{chunk}$")
    return bool(pattern.match(text))


# NALOGA: regex / dodatni primer / csv razrez
# OPIS: Razbije CSV vrstico po vejicah, a pusti cele dele znotraj narekovajev.
def regex_split_csv_but_keep_quotes(line: str) -> list[str]:
    pattern = re.compile(r',(?=(?:[^"]*"[^"]*")*[^"]*$)')
    return [part.strip().strip('"') for part in pattern.split(line)]


register("regex", "regex_words_at_sentence_start_or_after_and", "Lookbehind/alternativa iz vaj.")
register("regex", "regex_words_start_vowel_end_consonant", "Samoglasnik na zacetku in soglasnik na koncu.")
register("regex", "regex_inside_parentheses", "Vsebina znotraj oklepajev brez oklepajev.")
register("regex", "regex_five_digit_palindrome_strings", "Iskanje petmestnih palindromskih stevil.")
register("regex", "regex_three_char_not_near_digits", "3-znakovni nizi brez sosednjih stevil.")
register("regex", "regex_sort_bibliography_by_year", "Parsanje bibliografije za kolokvij.")
register("regex", "regex_match_palindrome", "Preveden regex za palindrome.")
register("regex", "regex_parse_log_line", "Named groups in parsanje logov.")
register("regex", "regex_validate_ipv4", "Dodaten tip validacijske naloge.")


# NALOGA: InfluxDB / helper / parametri klienta
# OPIS: Vrne host, port, username in password za vzpostavitev InfluxDB povezave.
def influx_client_kwargs() -> dict[str, Any]:
    return {
        "host": INFLUX_HOST,
        "port": INFLUX_PORT,
        "username": INFLUX_USER,
        "password": INFLUX_PASSWORD,
    }


# NALOGA: InfluxDB / client / povezava
# OPIS: Ustvari InfluxDBClient objekt za nadaljnje create_database, write_points in query operacije.
def influx_create_client():
    require_package("influxdb", InfluxDBClient)
    return InfluxDBClient(INFLUX_HOST, INFLUX_PORT, INFLUX_USER, INFLUX_PASSWORD)


# NALOGA: InfluxDB / vaja / create + switch
# OPIS: Pripravi koraka za ustvarjanje svoje baze in preklop nanjo.
def influx_create_and_switch_database(database: str) -> list[tuple[str, str]]:
    return [
        ("create_database", database),
        ("switch_database", database),
    ]


# NALOGA: InfluxDB / vaja / en point
# OPIS: Sestavi en sam point z measurement, tagom user in enim fieldom.
def influx_single_point(measurement: str, user: str, field: str, value: float) -> list[dict[str, Any]]:
    return [
        {
            "measurement": measurement,
            "tags": {"user": user},
            "fields": {field: value},
        }
    ]


# NALOGA: InfluxDB / vaja / T1 T2 P1 P2
# OPIS: Pripravi batch s stirimi meritvami, kot pri vaji z rednim posiljanjem podatkov vsako sekundo.
def influx_temperature_pressure_batch(user: str) -> list[dict[str, Any]]:
    return [
        {"measurement": "Temperature", "tags": {"user": user}, "fields": {"T1": random.uniform(-3, 15)}},
        {"measurement": "Temperature", "tags": {"user": user}, "fields": {"T2": random.uniform(-3, 15)}},
        {"measurement": "Pressure", "tags": {"user": user}, "fields": {"P1": random.uniform(980, 1030)}},
        {"measurement": "Pressure", "tags": {"user": user}, "fields": {"P2": random.uniform(980, 1030)}},
    ]


# NALOGA: InfluxDB / WHERE / zadnja minuta
# OPIS: Zgradi query za nalogo narisi_zadnjo_minuto.
def influx_query_last_minute(database: str, measurement: str, field: str) -> str:
    return f'SELECT "{field}" FROM "{database}".."{measurement}" WHERE "time" > now() - 1m'


# NALOGA: InfluxDB / WHERE + AND / predzadnja minuta
# OPIS: Zgradi query za nalogo narisi_predzadnjo_minuto.
def influx_query_previous_minute(database: str, measurement: str, field: str) -> str:
    return (
        f'SELECT "{field}" FROM "{database}".."{measurement}" '
        'WHERE "time" > now() - 2m AND "time" < now() - 1m'
    )


# NALOGA: InfluxDB / WHERE / vecje od nic
# OPIS: Zgradi query za nalogo, kjer risemo samo vrednosti vecje od 0.
def influx_query_greater_than_zero(database: str, measurement: str, field: str) -> str:
    return f'SELECT "{field}" FROM "{database}".."{measurement}" WHERE "{field}" > 0'


# NALOGA: InfluxDB / GROUP BY / tag
# OPIS: Zgradi query za pristop, kjer po tagu grupiramo rezultate in jih nato parsamo v Pythonu.
def influx_query_group_by_tag(database: str, measurement: str, field: str, tag_type: str) -> str:
    return f'SELECT "{field}" FROM "{database}".."{measurement}" GROUP BY "{tag_type}"'


# NALOGA: InfluxDB / SELECT * / Python filtriranje
# OPIS: Vrne query za alternativen pristop, kjer vse vrnemo in nato filtriramo v Pythonu.
def influx_query_select_all(database: str, measurement: str) -> str:
    return f'SELECT * FROM "{database}".."{measurement}"'


# NALOGA: InfluxDB / WHERE po tagu / direkten query
# OPIS: Vrne query, ki ze na strani baze filtrira po tagu in je navadno najbolj ekonomicen.
def influx_query_direct_where(database: str, measurement: str, field: str, tag_type: str, tag_value: str) -> str:
    return (
        f'SELECT "{field}" FROM "{database}".."{measurement}" '
        f'WHERE "{tag_type}"=\'{tag_value}\''
    )


# NALOGA: InfluxDB / Python filtriranje / tag
# OPIS: Filtrira tocke po tagu v Pythonu, ko query uporabi SELECT *.
def influx_filter_points_by_tag(points: list[dict[str, Any]], tag_type: str, tag_value: str) -> list[dict[str, Any]]:
    return [point for point in points if point.get(tag_type) == tag_value]


# NALOGA: InfluxDB / kolokvij / Eva in negativne T2
# OPIS: Vrne tocno tip querya za meritve temperature 2 od Eve, ki so manjse od nic.
def influx_negative_eva_t2_query() -> str:
    return 'SELECT "T2" FROM "Temperature" WHERE "oseba"=\'Eva\' AND "T2" < 0'


# NALOGA: InfluxDB / kolokvij / vhodna datoteka
# OPIS: Prebere vrstice datoteke temperatur in jih pretvori v InfluxDB pointe.
def influx_parse_temperature_file(lines: list[str]) -> list[dict[str, Any]]:
    return [parse_temperature_line(line) for line in lines if line.strip()]


# NALOGA: InfluxDB / CURL / line protocol temperature
# OPIS: Sestavi eno vrstico line protocol za measurement Temperature.
def influx_line_protocol_temperature(person: str, t1: float, t2: float) -> str:
    return f"Temperature,oseba={person} T1={t1},T2={t2}"


# NALOGA: InfluxDB / CURL / line protocol pressure
# OPIS: Sestavi eno vrstico line protocol za measurement Pressure.
def influx_line_protocol_pressure(user: str, p1: float, p2: float) -> str:
    return f"Pressure,user={user} P1={p1},P2={p2}"


# NALOGA: InfluxDB / CURL / vec vrstic
# OPIS: Iz seznama vhodnih vrstic pripravi vecvrsticni line protocol za bulk write.
def influx_bulk_line_protocol(lines: list[str]) -> str:
    parsed = influx_parse_temperature_file(lines)
    protocol = []
    for point in parsed:
        person = point["tags"]["oseba"]
        t1 = point["fields"]["T1"]
        t2 = point["fields"]["T2"]
        protocol.append(influx_line_protocol_temperature(person, t1, t2))
    return "\n".join(protocol)


# NALOGA: InfluxDB / Python / priprava grafa
# OPIS: Tocke pretvori v sezname x in y za risanje s pravilno casovno osjo.
def influx_points_for_plotting(points: list[dict[str, Any]], field: str) -> dict[str, list[float]]:
    xs, ys = points_to_xy(points, field)
    return {"x": xs, "y": ys}


# NALOGA: InfluxDB / CURL / create database
# OPIS: Zgradi konkreten curl ukaz za ustvarjanje nove InfluxDB baze.
def influx_curl_create_database_command(database: str) -> str:
    return (
        "curl -u admin:fis_influx -i -XPOST "
        f'http://{INFLUX_HOST}:{INFLUX_PORT}/query --data-urlencode "q=CREATE DATABASE {database}"'
    )


# NALOGA: InfluxDB / CURL / write point
# OPIS: Zgradi curl ukaz za vpis ene tocke ali line protocol vrstice v bazo.
def influx_curl_write_point_command(database: str, line_protocol: str) -> str:
    return (
        "curl -u admin:fis_influx -i -XPOST "
        f"'http://{INFLUX_HOST}:{INFLUX_PORT}/write?db={database}' "
        f"--data-binary '{line_protocol}'"
    )


# NALOGA: InfluxDB / CURL / query to file
# OPIS: Zgradi curl ukaz, ki izvede query in rezultat shrani v lokalno datoteko.
def influx_curl_query_to_file_command(database: str, query: str, target_file: str) -> str:
    return (
        "curl -u admin:fis_influx -G "
        f"'http://{INFLUX_HOST}:{INFLUX_PORT}/query?pretty=true' "
        f'--data-urlencode "db={database}" '
        f'--data-urlencode "q={query}" '
        f"--output {target_file}"
    )


# NALOGA: Grafana / paneli / temperatura in pritisk
# OPIS: Vrne poizvedbi za dva panela: T1/T2 in P1/P2.
def grafana_panel_queries(database: str) -> dict[str, str]:
    return {
        "temperature_panel": f'SELECT "T1","T2" FROM "{database}".."Temperature"',
        "pressure_panel": f'SELECT "P1","P2" FROM "{database}".."Pressure"',
    }


# NALOGA: InfluxDB / simulacija toka meritev
# OPIS: Pripravi vec zaporednih batchov za simulacijo posiljanja meritev skozi cas.
def influx_random_stream(user: str, count: int) -> list[list[dict[str, Any]]]:
    batches = []
    for _ in range(count):
        batches.append(influx_temperature_pressure_batch(user))
    return batches


# NALOGA: InfluxDB / tag metoda A / grouped results
# OPIS: Iz rezultatov, grupiranih po tagu, pripravi polja vrednosti za vsak tag posebej.
def influx_tag_method_group_by(points_by_tag: dict[str, list[dict[str, Any]]], field: str) -> dict[str, list[float]]:
    result = {}
    for tag_value, points in points_by_tag.items():
        result[tag_value] = [float(point[field]) for point in points]
    return result


# NALOGA: InfluxDB / primer result.items()
# OPIS: Naredi majhen primer strukture, kot jo dobis pri GROUP BY query-jih.
def influx_example_result_items() -> dict[str, list[dict[str, Any]]]:
    return {
        "user1": [
            {"time": "2025-04-14T08:00:00Z", "T1": 4.2, "user": "user1"},
            {"time": "2025-04-14T08:00:05Z", "T1": 4.8, "user": "user1"},
        ],
        "user2": [
            {"time": "2025-04-14T08:00:00Z", "T1": 2.2, "user": "user2"},
            {"time": "2025-04-14T08:00:05Z", "T1": 2.9, "user": "user2"},
        ],
    }


# NALOGA: RabbitMQ + InfluxDB / consumer point
# OPIS: Pretvori RabbitMQ JSON message v point za measurement RabbitSensor.
def influx_rabbit_consumer_point(body: str) -> dict[str, Any]:
    data = json.loads(body)
    return {
        "measurement": "RabbitSensor",
        "tags": {"source": data["sensor"]},
        "time": data["time"],
        "fields": {"value": float(data["value"])},
    }


register("influxdb", "influx_create_and_switch_database", "Ustvarjanje in preklop na svoj database.")
register("influxdb", "influx_temperature_pressure_batch", "Posiljanje T1, T2, P1, P2 vsako sekundo.")
register("influxdb", "influx_query_last_minute", "WHERE time > now() - 1m.")
register("influxdb", "influx_query_previous_minute", "WHERE z AND za predzadnjo minuto.")
register("influxdb", "influx_query_greater_than_zero", "Filtriranje numeričnih vrednosti.")
register("influxdb", "influx_query_group_by_tag", "GROUP BY tag pristop.")
register("influxdb", "influx_query_select_all", "SELECT * in filtriranje v Pythonu.")
register("influxdb", "influx_query_direct_where", "Direkten WHERE po tagu.")
register("influxdb", "influx_negative_eva_t2_query", "Kolokvijski query za Evo in negativne T2.")
register("influxdb", "influx_bulk_line_protocol", "Pisanje vec tock prek line protocol.")
register("influxdb", "influx_curl_create_database_command", "InfluxDB preko CURL: create database.")
register("influxdb", "influx_curl_write_point_command", "InfluxDB preko CURL: write point.")
register("influxdb", "influx_curl_query_to_file_command", "InfluxDB preko CURL: query v datoteko.")
register("influxdb", "grafana_panel_queries", "Grafana panela za T1/T2 in P1/P2.")
register("influxdb", "influx_random_stream", "Vec zaporednih batchov za simulacijo meritev.")


# NALOGA: mesano / socket + regex
# OPIS: Zdruzi socket chat paket z regex validacijo uporabniskega imena.
def mixed_socket_then_regex_validation(username: str, message: str) -> dict[str, Any]:
    packet = socket_chat_encode_username(username) + socket_chat_encode_message(message)
    parsed = socket_chat_decode_incoming(packet)
    allowed = bool(re.match(r"^[A-Za-z0-9_]{3,20}$", parsed["username"]))
    return {
        "parsed": parsed,
        "username_valid": allowed,
    }


# NALOGA: mesano / JSON + RabbitMQ
# OPIS: Iz JSON statistike pripravi RabbitMQ sporocila za izbrano mesto.
def mixed_json_to_rabbit(city: str) -> list[str]:
    rows = json_filter_city(SAMPLE_COVID_STATS, city)
    messages = []
    for row in rows:
        body = safe_json_dumps({"city": city, "date": row["date"], "positive": row["positive"]})
        messages.append(body)
    return messages


# NALOGA: mesano / datoteka + InfluxDB
# OPIS: Prebere datoteko in jo pretvori v pointe, pripravljene za write_points.
def mixed_file_to_influx_points(path: Path) -> list[dict[str, Any]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    return influx_parse_temperature_file(lines)


# NALOGA: mesano / RabbitMQ rezultati v tekst
# OPIS: Seznam rezultatov workerjev pretvori v lep tekstovni povzetek.
def mixed_rabbit_results_to_text(results: list[dict[str, Any]]) -> str:
    return "\n".join(f'#{result["job_id"]} {result["text"]} ({result["worker"]})' for result in results)


# NALOGA: mesano / regex + datoteka
# OPIS: Sortira bibliografijo po letnici in jo hkrati zapise v ciljno datoteko.
def mixed_bibliography_to_sorted_file(entries: list[str], target: Path) -> list[str]:
    sorted_entries = regex_sort_bibliography_by_year(entries)
    target.write_text("\n".join(sorted_entries) + "\n", encoding="utf-8")
    return sorted_entries


# NALOGA: mesano / tagi + graf
# OPIS: Skupine tocke po tagu in za vsako skupino pripravi podatke za risanje.
def mixed_influx_points_grouped_for_plot(points: list[dict[str, Any]], tag_name: str) -> dict[str, dict[str, list[float]]]:
    grouped = defaultdict(list)
    for point in points:
        grouped[point[tag_name]].append(point)
    result = {}
    for tag_value, group in grouped.items():
        result[tag_value] = influx_points_for_plotting(group, "T1")
    return dict(result)


# NALOGA: mesano / ucenje / kombinacije tem
# OPIS: Vrne pare tem, ki jih je smiselno vaditi skupaj za izpit.
def mixed_generate_exam_pairs() -> list[tuple[str, str]]:
    return [
        ("socket", "RabbitMQ"),
        ("regex", "InfluxDB"),
        ("JSON", "RabbitMQ"),
        ("socket", "regex"),
        ("InfluxDB", "Grafana"),
    ]


# NALOGA: mesano / checklist / kaj znati
# OPIS: Vrne konkreten seznam znanj, ki jih je dobro predelati pred izpitom.
def mixed_study_checklist() -> list[str]:
    return [
        "Znam narediti client in server za preprost echo.",
        "Znam dekodirati sporocilo s fiksnim 10-byte headerjem.",
        "Znam napisati durable queue in manual ack worker.",
        "Znam razlikovati direct, fanout in topic exchange.",
        "Znam napisati regex za oklepaje, palindrom in lookaround.",
        "Znam ustvariti database, write_points in query v InfluxDB.",
        "Znam filtrirati query po casu, field-u in tag-u.",
        "Znam iz datoteke pretvoriti vrstice v JSON ali InfluxDB pointe.",
    ]


# NALOGA: mesano / mock exam scenarij
# OPIS: Prikaze en mesani primer, kjer se prepletajo RabbitMQ sporocilo, Influx point in topic kviz pravila.
def mixed_mock_exam_case() -> dict[str, Any]:
    rabbit_body = rabbit_json_message("temperature_sensor", -2.4)
    influx_point = rabbit_message_to_influx_point(rabbit_body)
    quiz_key = "biologija.deljenje.opisno"
    return {
        "rabbit_body": rabbit_body,
        "influx_point": influx_point,
        "quiz_key": quiz_key,
        "should_answer_quiz": rabbit_quiz_should_answer(quiz_key),
    }


# NALOGA: mesano / dataset za vajo
# OPIS: Na enem mestu pripravi vzorcne bibliografije, temperature, covid in log podatke za testiranje funkcij.
def mixed_prepare_practice_dataset() -> dict[str, Any]:
    return {
        "bibliography": SAMPLE_BIBLIOGRAPHY,
        "temperature_lines": SAMPLE_TEMPERATURE_LINES,
        "covid_stats": SAMPLE_COVID_STATS,
        "log_lines": SAMPLE_LOG_LINES,
    }


register("mixed", "mixed_socket_then_regex_validation", "Socket paket + regex validacija uporabnika.")
register("mixed", "mixed_json_to_rabbit", "JSON podatki kot RabbitMQ sporocila.")
register("mixed", "mixed_file_to_influx_points", "Datoteka v InfluxDB pointe.")
register("mixed", "mixed_bibliography_to_sorted_file", "Regex parsanje z zapisom v datoteko.")
register("mixed", "mixed_mock_exam_case", "Mesani scenarij RabbitMQ + InfluxDB + topic filter.")
register("mixed", "mixed_study_checklist", "Kontrolni seznam za pred izpitom.")


# NALOGA: demo / socket
# OPIS: Zbere kratek demonstracijski rezultat za glavne socket primere v tej datoteki.
def demo_socket_section() -> dict[str, Any]:
    packet = socket_vaja2_build_packet("kratek", "to je daljse sporocilo")
    chat_packet = socket_chat_encode_username("ana") + socket_chat_encode_message("zivjo")
    return {
        "vaja2_answer": socket_vaja2_server_parse_and_answer(packet),
        "chat_decoded": socket_chat_decode_incoming(chat_packet),
        "checksum_ok": socket_checksum_validate_packet(socket_checksum_build_packet("test")),
    }


# NALOGA: demo / JSON
# OPIS: Zbere kratek demonstracijski rezultat za JSON/covid primere.
def demo_json_section() -> dict[str, Any]:
    return {
        "daily": json_extract_daily_positive(SAMPLE_COVID_STATS[:3]),
        "avg_maribor": json_weekly_average_city(SAMPLE_COVID_STATS, "Maribor"),
        "top_days": json_top_positive_days(SAMPLE_COVID_STATS, 2),
    }


# NALOGA: demo / RabbitMQ
# OPIS: Zbere kratek demonstracijski rezultat za queue, kviz in topic primere.
def demo_rabbit_section() -> dict[str, Any]:
    body = rabbit_mul_job(3, 5, "results_jure", 1)
    return {
        "hello": rabbit_hello_publish("hello_queue", "Hello World!"),
        "mul_result": rabbit_mul_result(body, "worker_ok"),
        "quiz_bindings": rabbit_quiz_bindings(),
        "resend_for_big_fox": rabbit_topic_resend_key("big.fox.original"),
    }


# NALOGA: demo / regex
# OPIS: Zbere kratek demonstracijski rezultat za vec regex nalog.
def demo_regex_section() -> dict[str, Any]:
    text = "Ana and Eva walk. Bob runs. 12321 appears. Word word."
    return {
        "after_and": regex_words_at_sentence_start_or_after_and(text),
        "inside_parentheses": regex_inside_parentheses("ena (dva) tri (stiri)"),
        "palindromes": regex_five_digit_palindrome_strings("11111 12321 12521 12345"),
        "repeated": regex_repeated_word(text),
    }


# NALOGA: demo / InfluxDB
# OPIS: Zbere kratek demonstracijski rezultat za query in plotting primere.
def demo_influx_section() -> dict[str, Any]:
    points = [
        {"time": "2025-04-14T08:00:00Z", "T1": 1.5, "user": "user1"},
        {"time": "2025-04-14T08:00:05Z", "T1": 1.9, "user": "user1"},
        {"time": "2025-04-14T08:00:10Z", "T1": 2.1, "user": "user1"},
    ]
    return {
        "last_minute": influx_query_last_minute("Naloga 0", "Temperature", "T1"),
        "greater_than_zero": influx_query_greater_than_zero("Naloga 0", "Temperature", "T1"),
        "plotting": influx_points_for_plotting(points, "T1"),
    }


# NALOGA: demo / mesani scenariji
# OPIS: Zbere kratek pregled parov tem, checklist in mock exam primera.
def demo_mixed_section() -> dict[str, Any]:
    return {
        "exam_pairs": mixed_generate_exam_pairs(),
        "checklist": mixed_study_checklist(),
        "mock_case": mixed_mock_exam_case(),
    }


# NALOGA: demo / katalog po temah
# OPIS: Zdruzi imena funkcij po temah, da je iskanje po datoteki lazje.
def tasks_by_topic() -> dict[str, list[str]]:
    result: dict[str, list[str]] = defaultdict(list)
    for task in TASKS:
        result[task.topic].append(task.name)
    return dict(result)


# NALOGA: demo / izpis kataloga
# OPIS: Izpise vse funkcije po temah, da lahko s Ctrl+F hitro skačes med nalogami.
def print_task_catalog() -> None:
    print(f"Skupno registriranih primerov: {len(TASKS)}")
    grouped = tasks_by_topic()
    for topic in sorted(grouped):
        print(f"\n[{topic}]")
        for name in grouped[topic]:
            print(f"- {name}")


# NALOGA: demo / kratek JSON pregled
# OPIS: Izpise povzetek rezultatov iz vseh glavnih sekcij v eni JSON strukturi.
def print_short_demo() -> None:
    demo = {
        "socket": demo_socket_section(),
        "json": demo_json_section(),
        "rabbitmq": demo_rabbit_section(),
        "regex": demo_regex_section(),
        "influxdb": demo_influx_section(),
        "mixed": demo_mixed_section(),
    }
    print(json.dumps(demo, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    print_task_catalog()
    print("\n--- DEMO ---")
    print_short_demo()
