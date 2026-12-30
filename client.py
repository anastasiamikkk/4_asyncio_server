#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронный TCP-эхо-клиент на основе asyncio.

Клиент подключается к серверу, отправляет строки (из --message или со
стандартного ввода) и для каждой строки принимает ровно столько же байт эха.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import sys

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9095
DEFAULT_TIMEOUT = 5.0


def log(event: str, message: str) -> None:
    print(f"[CLIENT] {event}: {message}", flush=True)


async def receive_exact(reader: asyncio.StreamReader, expected_length: int) -> bytes:
    """Прочитать ровно expected_length байт или сообщить об обрыве соединения."""
    chunks: list[bytes] = []
    received_length = 0
    while received_length < expected_length:
        data = await reader.read(min(1024, expected_length - received_length))
        if not data:
            raise ConnectionError("сервер закрыл соединение, не вернув сообщение целиком")
        chunks.append(data)
        received_length += len(data)
        log("ПРИЁМ ДАННЫХ ОТ СЕРВЕРА", f"получено {len(data)} байт (всего {received_length} из {expected_length})")
    return b"".join(chunks)


async def send_and_receive(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    message: str,
) -> bytes:
    """Отправить строку в UTF-8 и получить эхо той же длины."""
    payload = message.encode("utf-8")
    writer.write(payload)
    await writer.drain()
    log("ОТПРАВКА ДАННЫХ СЕРВЕРУ", f"отправлено {len(payload)} байт: {message!r}")
    return await receive_exact(reader, len(payload))


async def tcp_echo_client(
    host: str,
    port: int,
    messages: list[str],
    connect_timeout: float = DEFAULT_TIMEOUT,
) -> list[str]:
    """Подключиться к серверу, отправить сообщения и вернуть полученные ответы."""
    reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=connect_timeout)
    log("СОЕДИНЕНИЕ С СЕРВЕРОМ", f"подключено к {host}:{port}")
    replies: list[str] = []
    try:
        for message in messages:
            data = await send_and_receive(reader, writer, message)
            text = data.decode("utf-8", errors="replace")
            replies.append(text)
            log("ЭХО ПОЛУЧЕНО", f"{text!r}")
        log("РАЗРЫВ СОЕДИНЕНИЯ С СЕРВЕРОМ", "все сообщения отправлены и подтверждены")
    finally:
        if not writer.is_closing():
            writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await writer.wait_closed()
    return replies


async def collect_messages_interactively() -> list[str]:
    """Прочитать строки со стандартного ввода до команды выхода."""
    messages: list[str] = []
    print("Введите сообщения (exit, quit или выход — завершить ввод):", flush=True)
    while True:
        try:
            line = await asyncio.to_thread(input, "> ")
        except (EOFError, KeyboardInterrupt):
            break
        stripped = line.strip()
        if stripped.lower() in ("exit", "quit", "выход"):
            break
        if stripped:
            messages.append(line)
    return messages


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Асинхронный TCP-эхо-клиент на asyncio.")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"адрес сервера (по умолчанию {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"порт сервера (по умолчанию {DEFAULT_PORT})")
    parser.add_argument(
        "-m",
        "--message",
        action="append",
        default=None,
        help="сообщение для отправки; можно указать несколько раз (если не задано — чтение со стандартного ввода)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"тайм-аут подключения в секундах (по умолчанию {DEFAULT_TIMEOUT})",
    )
    return parser.parse_args(argv)


async def run_client(args: argparse.Namespace) -> int:
    messages = args.message
    if messages is None:
        messages = await collect_messages_interactively()
    if not messages:
        print("Сообщений для отправки нет.", flush=True)
        return 0
    try:
        replies = await tcp_echo_client(args.host, args.port, messages, connect_timeout=args.timeout)
    except (OSError, asyncio.TimeoutError, ConnectionError) as error:
        detail = str(error) or error.__class__.__name__
        print(f"[CLIENT] ОШИБКА: не удалось выполнить обмен с {args.host}:{args.port}: {detail}", file=sys.stderr, flush=True)
        return 1
    print(f"[CLIENT] ГОТОВО: получено эхо для {len(replies)} из {len(messages)} сообщений", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not (1 <= args.port <= 65535):
        print("Ошибка: порт должен быть в диапазоне 1..65535", file=sys.stderr)
        return 2
    if args.timeout <= 0:
        print("Ошибка: тайм-аут должен быть больше 0", file=sys.stderr)
        return 2
    try:
        return asyncio.run(run_client(args))
    except KeyboardInterrupt:
        print("\nРабота клиента прервана пользователем.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
