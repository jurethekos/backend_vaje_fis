import json
import os
import random
import time

import pika


HOST = "149.62.71.186"
USER = os.getenv("RABBIT_USER", "martin")
PASSWORD = os.getenv("RABBIT_PASSWORD", "martin00")
PAIR_COUNT = 10


def contains_one(pair: tuple[int, int]) -> bool:
    return 1 in pair


def main() -> None:
    credentials = pika.PlainCredentials(USER, PASSWORD)
    parameters = pika.ConnectionParameters(HOST, credentials=credentials)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    safe_queue = channel.queue_declare(
        queue="", durable=True, auto_delete=False
    ).method.queue
    risky_queue = channel.queue_declare(
        queue="", durable=True, auto_delete=False
    ).method.queue
    results_queue = channel.queue_declare(
        queue="", durable=True, auto_delete=False
    ).method.queue

    print(f"SAFE_QUEUE={safe_queue}")
    print(f"RISKY_QUEUE={risky_queue}")
    print(f"RESULTS_QUEUE={results_queue}")
    print("Worker 1 naj poslusa safe in risky queue, worker 2 pa samo safe queue.")

    persistent = pika.BasicProperties(
        delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE
    )

    sent_pairs = []
    for index in range(PAIR_COUNT):
        pair = (random.randint(1, 5), random.randint(1, 5))
        sent_pairs.append(pair)

        job = {
            "a": pair[0],
            "b": pair[1],
            "job_id": index + 1,
            "results_queue": results_queue,
        }
        body = json.dumps(job).encode("utf-8")

        target_queue = risky_queue if contains_one(pair) else safe_queue
        channel.basic_publish(
            exchange="",
            routing_key=target_queue,
            body=body,
            properties=persistent,
        )
        print(f"Poslano v {target_queue}: {pair[0]},{pair[1]}")
        time.sleep(1)

    print("\nCakam na rezultate:")
    received = {}
    while len(received) < len(sent_pairs):
        method_frame, _, body = channel.basic_get(queue=results_queue, auto_ack=False)
        if method_frame is None:
            time.sleep(0.2)
            continue

        result = json.loads(body.decode("utf-8"))
        received[result["job_id"]] = result
        channel.basic_ack(method_frame.delivery_tag)
        print(f'#{result["job_id"]}: {result["text"]} ({result["worker"]})')

    connection.close()


if __name__ == "__main__":
    main()
