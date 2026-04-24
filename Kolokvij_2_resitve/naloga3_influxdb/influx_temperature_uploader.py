import os
from pathlib import Path

from influxdb import InfluxDBClient


INPUT_FILE = Path("temperature data.txt")
HOST = "149.62.71.186"
USER = "admin"
PASSWORD = "fis_influx"
PORT = 8086
DATABASE_NAME = os.getenv("INFLUX_DB_NAME", "jure_kolokvij_2")
MEASUREMENT = "temperature"


def parse_line(line: str) -> dict:
    left, right = line.strip().rsplit(",", maxsplit=1)
    parts = [part.strip() for part in left.split(",")]
    if len(parts) != 3:
        raise ValueError(f"Napacen zapis vrstice: {line!r}")

    person = right.strip()
    if person not in {"Adam", "Eva"}:
        raise ValueError(f"Neznana oseba: {person!r}")

    return {
        "measurement": MEASUREMENT,
        "tags": {"oseba": person},
        "time": parts[2],
        "fields": {
            "temperatura_1": float(parts[0]),
            "temperatura_2": float(parts[1]),
        },
    }


def upload_points(client: InfluxDBClient) -> None:
    with INPUT_FILE.open("r", encoding="utf-8") as handle:
        for raw_line in handle:
            stripped = raw_line.strip()
            if not stripped:
                continue
            point = parse_line(stripped)
            client.write_points([point])
            print(f"Nalozeno: {point}")


def query_negative_eva_t2(client: InfluxDBClient):
    query = (
        'SELECT "temperatura_2" '
        f'FROM "{MEASUREMENT}" '
        'WHERE "oseba"=\'Eva\' AND "temperatura_2" < 0'
    )
    return client.query(query)


def main() -> None:
    client = InfluxDBClient(HOST, PORT, USER, PASSWORD)
    client.create_database(DATABASE_NAME)
    client.switch_database(DATABASE_NAME)

    upload_points(client)

    result = query_negative_eva_t2(client)
    print("\nMeritve temperature_2 od Eve, ki so manjse od 0:")
    for point in result.get_points():
        print(point)


if __name__ == "__main__":
    main()
