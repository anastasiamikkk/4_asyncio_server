#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронный клиент чата (дополнительное задание 2).

Проходит аутентификацию (или регистрацию нового пользователя), печатает
историю сообщений, затем параллельно принимает входящие сообщения и
отправляет введённые. В неинтерактивном режиме сообщения задаются
повторяемым параметром --message, после чего клиент некоторое время (--linger)
принимает ответы и завершает работу.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import getpass
import sys
from typing import TextIO

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9096
DEFAULT_TIMEOUT = 5.0


class AuthError(Exception):
    """Сервер отклонил аутентификацию или регистрацию."""


def log(event: str, message: str, output: TextIO | None = None) -> None:
    print(f"[CLIENT] {event}: {message}", file=output or sys.stdout, flush=True)


async def read_line(reader: asyncio.StreamReader) -> str | None:
    raw = await reader.readline()
    if not raw:
        return None
    return raw.decode("utf-8", errors="replace").rstrip("\r\n")


async def send_line(writer: asyncio.StreamWriter, text: str) -> None:
    writer.write((text + "\n").encode("utf-8"))
    await writer.drain()


async def authenticate(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    username: str,
    password: str,
    output: TextIO,
) -> None:
    """Пройти приглашения сервера: имя пользователя, затем пароль."""
    line = await read_line(reader)
    if line is None:
        raise ConnectionError("сервер закрыл соединение до начала аутентификации")
    if line != "AUTH_USER":
        raise AuthError(f"неожиданный ответ сервера: {line!r}")
    log("АУТЕНТИФИКАЦИЯ", f"отправка имени пользователя {username!r}", output)
    await send_line(writer, username)
    line = await read_line(reader)
    if line is None:
        raise ConnectionError("сервер закрыл соединение во время аутентификации")
    if line in ("AUTH_PASSWORD", "AUTH_REGISTER"):
        stage = "ввод пароля" if line == "AUTH_PASSWORD" else "регистрация нового пользователя"
        log("АУТЕНТИФИКАЦИЯ", f"сервер запросил {stage}; пароль не отображается в выводе", output)
        await send_line(writer, password)
        line = await read_line(reader)
    if line is None:
        raise ConnectionError("сервер закрыл соединение после ввода пароля")
    if line.startswith("OK "):
        log("ВХОД ВЫПОЛНЕН", line[3:], output)
        return
    if line.startswith("ERROR "):
        raise AuthError(line[len("ERROR "):])
    raise AuthError(f"неожиданный ответ сервера: {line!r}")


async def read_history(reader: asyncio.StreamReader, output: TextIO) -> None:
    """Прочитать историю сообщений между маркерами HISTORY_BEGIN и HISTORY_END."""
    line = await read_line(reader)
    if line != "HISTORY_BEGIN":
        raise ConnectionError(f"ожидалось начало истории, получено: {line!r}")
    entries: list[str] = []
    while True:
        line = await read_line(reader)
        if line is None:
            raise ConnectionError("сервер закрыл соединение при передаче истории")
        if line == "HISTORY_END":
            break
        entries.append(line)
    if entries:
        log("ИСТОРИЯ СООБЩЕНИЙ", f"получено записей: {len(entries)}", output)
        for entry in entries:
            print(f"  [ИСТОРИЯ] {entry}", file=output, flush=True)
    else:
        log("ИСТОРИЯ СООБЩЕНИЙ", "история пуста", output)


async def receive_messages(reader: asyncio.StreamReader, output: TextIO) -> None:
    """Печатать все входящие строки сервера, пока соединение открыто."""
    try:
        while True:
            line = await read_line(reader)
            if line is None:
                log("СОЕДИНЕНИЕ ЗАВЕРШЕНО", "сервер закрыл соединение", output)
                return
            print(f"[ВХОДЯЩЕЕ] {line}", file=output, flush=True)
    except asyncio.CancelledError:
        raise
    except (ConnectionError, OSError) as error:
        log("ОШИБКА ПРИЁМА", str(error), output)


async def run_chat_client(
    host: str,
    port: int,
    username: str,
    password: str,
    messages: list[str] | None = None,
    linger: float = 0.5,
    delay: float = 0.05,
    socket_timeout: float = DEFAULT_TIMEOUT,
    output: TextIO | None = None,
) -> int:
    """Подключиться к чату, аутентифицироваться и обменяться сообщениями."""
    out = output or sys.stdout
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=socket_timeout)
    except (OSError, asyncio.TimeoutError) as error:
        detail = str(error) or error.__class__.__name__
        print(f"[CLIENT] ОШИБКА: не удалось подключиться к {host}:{port}: {detail}", file=sys.stderr, flush=True)
        return 1
    log("СОЕДИНЕНИЕ", f"подключено к {host}:{port}", out)
    receiver: asyncio.Task[None] | None = None
    try:
        await authenticate(reader, writer, username, password, out)
        await read_history(reader, out)
        receiver = asyncio.create_task(receive_messages(reader, out), name="chat-receiver")
        if messages is not None:
            for message in messages:
                await send_line(writer, message)
                log("ОТПРАВЛЕНО", message, out)
                if delay > 0:
                    await asyncio.sleep(delay)
            if linger > 0:
                await asyncio.sleep(linger)
        else:
            log("ЧАТ", "вводите сообщения; /users — список онлайн, /history — история, /quit — выход", out)
            while True:
                try:
                    line = await asyncio.to_thread(input, "")
                except (EOFError, KeyboardInterrupt):
                    line = "/quit"
                command = line.strip()
                if not command:
                    continue
                await send_line(writer, command)
                log("ОТПРАВЛЕНО", command, out)
                if command == "/quit":
                    await asyncio.sleep(0.2)
                    break
    except AuthError as error:
        print(f"[CLIENT] ОШИБКА АУТЕНТИФИКАЦИИ: {error}", file=sys.stderr, flush=True)
        return 2
    except (ConnectionError, OSError) as error:
        detail = str(error) or error.__class__.__name__
        print(f"[CLIENT] ОШИБКА ОБМЕНА: {detail}", file=sys.stderr, flush=True)
        return 1
    finally:
        if receiver is not None:
            await asyncio.sleep(0.05)
            receiver.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await receiver
        if not writer.is_closing():
            writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await writer.wait_closed()
        log("СОЕДИНЕНИЕ ЗАКРЫТО", "клиент завершил работу", out)
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Асинхронный клиент чата (asyncio).")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"адрес сервера (по умолчанию {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"порт сервера (по умолчанию {DEFAULT_PORT})")
    parser.add_argument("--username", required=True, help="имя пользователя")
    parser.add_argument("--password", default=None, help="пароль (если не задан — запрос без отображения)")
    parser.add_argument(
        "-m",
        "--message",
        action="append",
        default=None,
        help="сообщение для отправки; можно указать несколько раз (если не задано — интерактивный режим)",
    )
    parser.add_argument(
        "--linger",
        type=float,
        default=0.5,
        help="сколько секунд принимать входящие сообщения после отправки (по умолчанию 0.5)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.05,
        help="пауза между отправляемыми сообщениями в секундах (по умолчанию 0.05)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"тайм-аут подключения в секундах (по умолчанию {DEFAULT_TIMEOUT})",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not (1 <= args.port <= 65535):
        print("Ошибка: порт должен быть в диапазоне 1..65535", file=sys.stderr)
        return 2
    if args.linger < 0 or args.delay < 0:
        print("Ошибка: --linger и --delay не могут быть отрицательными", file=sys.stderr)
        return 2
    password = args.password
    if password is None:
        try:
            password = getpass.getpass(f"Пароль для {args.username}: ")
        except (EOFError, KeyboardInterrupt):
            print("\nВвод пароля отменён.", file=sys.stderr)
            return 130
    try:
        return asyncio.run(
            run_chat_client(
                host=args.host,
                port=args.port,
                username=args.username,
                password=password,
                messages=args.message,
                linger=args.linger,
                delay=args.delay,
                socket_timeout=args.timeout,
            )
        )
    except KeyboardInterrupt:
        print("\nРабота клиента прервана пользователем.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
