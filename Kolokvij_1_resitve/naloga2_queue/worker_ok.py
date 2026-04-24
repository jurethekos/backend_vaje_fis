import json
import os

import pika


HOST = "149.62.71.186"
USER = os.getenv("RABBIT_USER", "martin")
PASSWORD = os.getenv("RABBIT_PASSWORD", "martin00")
SAFE_QUEUE = os.getenv("SAFE_QUEUE", "")
RISKY_QUEUE = os.getenv("RISKY_QUEUE", "")


def publish_result(channel: pika.adapters.blocking_connection.BlockingChannel, job: dict) -> None:
    text = f'{job["a"]}x{job["b"]}={job["a"] * job["b"]}'
    result = {
        "job_id": job["job_id"],
        "worker": "worker_ok",
        "text": text,
    }
    channel.basic_publish(
        exchange="",
        routing_key=job["results_queue"],
        body=json.dumps(result).encode("utf-8"),
    )


def callback(ch, method, properties, body) -> None:
    job = json.loads(body.decode("utf-8"))
    publish_result(ch, job)
    print(f'worker_ok resen: {job["a"]},{job["b"]}')
    ch.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    if not SAFE_QUEUE:
        raise ValueError("Nastavi okoljsko spremenljivko SAFE_QUEUE.")

    credentials = pika.PlainCredentials(USER, PASSWORD)
    parameters = pika.ConnectionParameters(HOST, credentials=credentials)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(queue=SAFE_QUEUE, on_message_callback=callback, auto_ack=False)
    if RISKY_QUEUE:
        channel.basic_consume(queue=RISKY_QUEUE, on_message_callback=callback, auto_ack=False)

    print("worker_ok caka na naloge.")
    channel.start_consuming()


if __name__ == "__main__":
    main()
