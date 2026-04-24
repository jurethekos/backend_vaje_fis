# 1. kolokvij - resitve

V tej mapi so resitve za vse tri naloge iz `1. Kolokvij-2.pdf`.

Struktura:

- `naloga1_socket/`: odjemalec in streznik z odpornostjo na 1 pokvarjen byte v vsebini sporocila.
- `naloga2_queue/`: producer in dva workerja za RabbitMQ work queues.
- `naloga3_exchange/`: topic exchange resitev, ki odgovarja samo na dovoljena vprasanja.

Opomba:

- Kjer je potrebna povezava na RabbitMQ ali InfluxDB streznik, so skripte napisane v istem slogu kot vaje, vendar jih tukaj nisem mogel dejansko pognati brez zunanje povezave.
