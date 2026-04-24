import os

import pika


HOST = "149.62.71.186"
USER = os.getenv("RABBIT_USER", "martin")
PASSWORD = os.getenv("RABBIT_PASSWORD", "martin00")
EXCHANGE = "nagradna_igra"
PLAYER_NAME = os.getenv("PLAYER_NAME", "Jure Student")
ANSWER_QUEUE = f"{PLAYER_NAME} znam"


def callback(ch, method, properties, body) -> None:
    question = body.decode("utf-8")
    print(f"Prejeto: {method.routing_key} -> {question}")
    ch.basic_publish(exchange="", routing_key=ANSWER_QUEUE, body=body)
    ch.basic_ack(delivery_tag=method.delivery_tag)
    print(f"Odgovor poslan v queue: {ANSWER_QUEUE}")


def main() -> None:
    credentials = pika.PlainCredentials(USER, PASSWORD)
    parameters = pika.ConnectionParameters(HOST, credentials=credentials)
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic")
    channel.queue_declare(queue=ANSWER_QUEUE, durable=True)

    result = channel.queue_declare(queue="", exclusive=True)
    question_queue = result.method.queue

    bindings = [
        "matematika.#",
        "biologija.deljenje.*",
        "*.*.ja ne",
    ]

    for binding in bindings:
        channel.queue_bind(exchange=EXCHANGE, queue=question_queue, routing_key=binding)
        print(f"Vezava: {binding}")

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=question_queue, on_message_callback=callback, auto_ack=False)
    print(f"Poslusam vprasanja. Odgovori gredo v queue: {ANSWER_QUEUE}")
    channel.start_consuming()


if __name__ == "__main__":
    main()
