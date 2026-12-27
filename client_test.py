#!/usr/bin/env python3
"""Открывает три TCP-подключения одновременно и проверяет echo-ответы."""

import socket
import threading

HOST = "127.0.0.1"
PORT = 8080


def run_client(number: int) -> None:
    try:
        with socket.create_connection((HOST, PORT), timeout=5) as connection:
            welcome = connection.recv(1024).decode("utf-8", errors="replace").strip()
            message = f"Hello from client {number}\n"
            connection.sendall(message.encode("utf-8"))

            response = connection.recv(1024).decode("utf-8", errors="replace").strip()
            print(f"Client {number}: {welcome}")
            print(f"Client {number}: {response}")
    except OSError as error:
        print(f"Client {number}: connection error: {error}")


threads = [
    threading.Thread(target=run_client, args=(number,))
    for number in range(1, 4)
]

for thread in threads:
    thread.start()

for thread in threads:
    thread.join()
