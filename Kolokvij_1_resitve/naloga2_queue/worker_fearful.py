import json
import os

import pika


HOST = "149.62.71.186"
USER = os.getenv("RABBIT_USER", "martin")
PASSWORD = os.getenv("RABBIT_PASSWORD", "martin00")
SAFE_QUEUE = os.getenv("SAFE_QUEUE", "")
MAX_SEEN_ONES = 2


seen_ones = 0


def callback(ch, method, properties, body) -> None:
    global seen_ones

    job = json.loads(body.decode("utf-8"))
    if 1 in (job["a"], job["b"]):
        seen_ones += 1
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        print("worker_fearful je videl stevilo 1 in nalogo vrnil nazaj.")
        if seen_ones >= MAX_SEEN_ONES:
            print("worker_fearful daje odpoved.")
            ch.stop_consuming()
        return

    result = {
        "job_id": job["job_id"],
        "worker": "worker_fearful",
        "text": f'{job["a"]}x{job["b"]}={job["a"] * job["b"]}',
    }
    ch.basic_publish(
        exchange="",
        routing_key=job["results_queue"],
        body=json.dumps(result).encode("utf-8"),
    )
    print(f'worker_fearful resen: {job["a"]},{job["b"]}')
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
    print("worker_fearful caka samo na varne naloge brez stevila 1.")
    channel.start_consuming()


if __name__ == "__main__":
    main()
