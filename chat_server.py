#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронный чат-сервер с аутентификацией (дополнительное задание 2).

Сервер реализован на asyncio и поддерживает:
* подключение многих пользователей одновременно (задача-корутина на клиента);
* аутентификацию по файлу идентификации: новый пользователь регистрируется,
  существующий — подтверждает пароль;
* отслеживание имён пользователей (список онлайн, запрет дубликатов);
* историю сообщений (последние history_limit сообщений, выдаётся при входе);
* пересылку каждого сообщения всем остальным пользователям (broadcast).

Протокол (текстовые строки UTF-8, разделитель — перевод строки):
    S -> C: AUTH_USER
    C -> S: <имя пользователя>
    S -> C: AUTH_PASSWORD (если пользователь уже зарегистрирован) или
            AUTH_REGISTER (если имя новое)
    C -> S: <пароль>
    S -> C: OK <приветствие>  или  ERROR <причина> (соединение закрывается)
    S -> C: HISTORY_BEGIN, строки истории, HISTORY_END
    S -> C: [ЧЧ:ММ:СС] имя: текст  — сообщения других пользователей,
            *** имя присоединился к чату / покинул чат — системные уведомления,
            Пользователи онлайн (N): ... — ответ на команду /users
    C -> S: /users, /history, /quit или обычное сообщение
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import sys
import time
from collections import deque
from dataclasses import dataclass
from itertools import count
from pathlib import Path
from typing import Any

from auth import IdentityStore

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9096
DEFAULT_HISTORY_LIMIT = 100


@dataclass
class ClientSession:
    """Сессия аутентифицированного пользователя чата."""

    username: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    peer: str


class ChatServer:
    """Асинхронный чат-сервер с аутентификацией, историей и рассылкой сообщений."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        identity_file: str | Path = "identity.json",
        history_limit: int = DEFAULT_HISTORY_LIMIT,
        log_file: str | Path | None = None,
    ) -> None:
        if history_limit < 0:
            raise ValueError("размер истории не может быть отрицательным")
        self.host = host
        self.port = port
        self.identity = IdentityStore(identity_file)
        self.history_limit = history_limit
        self.history: deque[dict[str, str]] = deque(maxlen=history_limit)
        self.log_file = Path(log_file) if log_file is not None else None
        self.clients: dict[str, ClientSession] = {}
        self._server: asyncio.AbstractServer | None = None
        self._paused_servers: list[asyncio.AbstractServer] = []
        self._stop_event = asyncio.Event()
        self._stopped = False
        self._stopping = False
        self._client_tasks: set[asyncio.Task[None]] = set()
        self._client_ids = count(1)
        self._logs: deque[str] = deque(maxlen=2000)

    # ------------------------------------------------------------------ журнал
    @property
    def actual_port(self) -> int:
        if self._server is not None and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self.port

    @property
    def stopping(self) -> bool:
        return self._stopping

    @property
    def online_users(self) -> list[str]:
        return sorted(self.clients)

    def get_logs(self, limit: int | None = None) -> list[str]:
        lines = list(self._logs)
        return lines[-limit:] if limit else lines

    def log(self, message: str, source: str = "SERVER") -> None:
        line = f"[{time.strftime('%H:%M:%S')}] [{source}] {message}"
        self._logs.append(line)
        print(line, flush=True)
        if self.log_file is not None:
            self.log_file.parent.mkdir(parents=True, exist_ok=True)
            with self.log_file.open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")

    # ------------------------------------------------------------------ запуск
    async def start(self) -> None:
        if self._server is not None:
            return
        self._stopped = False
        self._stopping = False
        self._stop_event.clear()
        self._server = await asyncio.start_server(self._on_connect, self.host, self.port)
        self.port = self.actual_port
        self.log(
            f"СЕРВЕР ЗАПУЩЕН: {self.host}:{self.port}; файл идентификации: {self.identity.path}; "
            f"история: до {self.history_limit} сообщений"
        )

    def _on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        client_id = next(self._client_ids)
        task = asyncio.create_task(
            self._handle_client(client_id, reader, writer),
            name=f"client-{client_id}",
        )
        self._client_tasks.add(task)
        task.add_done_callback(self._client_tasks.discard)

    # ------------------------------------------------------------------ утилиты
    @staticmethod
    async def _send(writer: asyncio.StreamWriter, text: str) -> None:
        writer.write((text + "\n").encode("utf-8"))
        await writer.drain()

    @staticmethod
    async def _readline(reader: asyncio.StreamReader) -> str | None:
        try:
            raw = await reader.readline()
        except (ConnectionError, OSError, ValueError, asyncio.LimitOverrunError):
            return None
        if not raw:
            return None
        return raw.decode("utf-8", errors="replace").strip()

    async def _send_history(self, writer: asyncio.StreamWriter) -> None:
        await self._send(writer, "HISTORY_BEGIN")
        for entry in self.history:
            await self._send(writer, f"[{entry['time']}] {entry['user']}: {entry['text']}")
        await self._send(writer, "HISTORY_END")

    async def broadcast(self, text: str, exclude: str | None = None) -> None:
        """Отправить строку всем аутентифицированным пользователям, кроме exclude."""
        targets = [session for name, session in list(self.clients.items()) if name != exclude]
        if not targets:
            return
        await asyncio.gather(
            *(self._send(session.writer, text) for session in targets),
            return_exceptions=True,
        )

    # ------------------------------------------------------------------ клиент
    async def _handle_client(
        self,
        client_id: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        current = asyncio.current_task()
        source = current.get_name() if current is not None else f"client-{client_id}"
        peer = writer.get_extra_info("peername")
        peer_text = f"{peer[0]}:{peer[1]}" if peer else "неизвестно"
        username: str | None = None
        self.log(f"подключение клиента #{client_id} ({peer_text})", source)
        try:
            # ------------------------- аутентификация / регистрация
            await self._send(writer, "AUTH_USER")
            raw_name = await self._readline(reader)
            if raw_name is None:
                return
            try:
                username = self.identity.validate_username(raw_name)
            except ValueError as error:
                await self._send(writer, f"ERROR {error}")
                self.log(f"отклонено некорректное имя {raw_name!r}: {error}", source)
                return
            if username in self.clients:
                await self._send(writer, f"ERROR Пользователь {username} уже в сети")
                self.log(f"отклонён вход: пользователь {username} уже в сети", source)
                return

            if self.identity.exists(username):
                await self._send(writer, "AUTH_PASSWORD")
                password = await self._readline(reader)
                if password is None:
                    return
                if not self.identity.verify(username, password):
                    await self._send(writer, "ERROR Неверный пароль")
                    self.log(f"неудачная аутентификация: неверный пароль для {username}", source)
                    return
                is_new = False
            else:
                await self._send(writer, "AUTH_REGISTER")
                password = await self._readline(reader)
                if password is None:
                    return
                try:
                    self.identity.register(username, password)
                except ValueError as error:
                    await self._send(writer, f"ERROR {error}")
                    self.log(f"ошибка регистрации {username}: {error}", source)
                    return
                is_new = True

            session = ClientSession(username=username, reader=reader, writer=writer, peer=peer_text)
            self.clients[username] = session
            welcome = f"OK {'Регистрация выполнена. ' if is_new else ''}Добро пожаловать, {username}!"
            await self._send(writer, welcome)
            self.log(
                f"ВХОД ПОЛЬЗОВАТЕЛЯ: {username} ({'новый пользователь' if is_new else 'пароль подтверждён'}); "
                f"онлайн: {len(self.clients)}",
                source,
            )
            await self._send_history(writer)
            await self.broadcast(f"*** {username} присоединился к чату", exclude=username)

            # ------------------------- обмен сообщениями
            while not self._stopping:
                line = await self._readline(reader)
                if line is None:
                    break
                if not line:
                    continue
                if line == "/quit":
                    await self._send(writer, "BYE До свидания!")
                    break
                if line == "/users":
                    names = ", ".join(self.online_users)
                    await self._send(writer, f"Пользователи онлайн ({len(self.clients)}): {names}")
                    continue
                if line == "/history":
                    await self._send_history(writer)
                    continue
                entry = {"time": time.strftime("%H:%M:%S"), "user": username, "text": line}
                self.history.append(entry)
                self.log(f"СООБЩЕНИЕ от {username}: {line!r}; онлайн: {len(self.clients)}", source)
                await self.broadcast(f"[{entry['time']}] {username}: {line}", exclude=username)
        except (ConnectionError, OSError) as error:
            if not self._stopping:
                self.log(f"соединение клиента #{client_id} ({peer_text}) прервано: {error}", source)
        except asyncio.CancelledError:
            raise
        finally:
            if username is not None and username in self.clients and self.clients[username].writer is writer:
                del self.clients[username]
                self.log(f"ВЫХОД ПОЛЬЗОВАТЕЛЯ: {username}; онлайн: {len(self.clients)}", source)
                if not self._stopping:
                    with contextlib.suppress(ConnectionError, OSError):
                        await self.broadcast(f"*** {username} покинул чат", exclude=username)
            else:
                self.log(f"клиент #{client_id} отключён до завершения аутентификации", source)
            if not writer.is_closing():
                writer.close()
            with contextlib.suppress(ConnectionError, OSError):
                await writer.wait_closed()

    # ------------------------------------------------------------------ остановка
    async def stop(self) -> None:
        """Остановить сервер: закрыть слушающий сокет, соединения и задачи."""
        if self._stopped:
            return
        self._stopped = True
        self._stopping = True
        self._stop_event.set()
        server = self._server
        self._server = None
        if server is not None:
            server.close()
        for session in list(self.clients.values()):
            if not session.writer.is_closing():
                session.writer.close()
        current = asyncio.current_task()
        tasks = [task for task in self._client_tasks if task is not current and not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.clients.clear()
        servers = ([server] if server is not None else []) + self._paused_servers
        self._paused_servers = []
        for old_server in servers:
            with contextlib.suppress(asyncio.TimeoutError, ConnectionError, OSError):
                await asyncio.wait_for(old_server.wait_closed(), timeout=2)
        self.log("СЕРВЕР ОСТАНОВЛЕН: прослушивание прекращено, все соединения закрыты")

    async def serve_forever(self) -> None:
        await self.start()
        try:
            await self._stop_event.wait()
        finally:
            await self.stop()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Асинхронный чат-сервер с аутентификацией (asyncio).")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"адрес прослушивания (по умолчанию {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"порт (по умолчанию {DEFAULT_PORT})")
    parser.add_argument(
        "--identity-file",
        default="identity.json",
        help="файл идентификации пользователей (по умолчанию identity.json)",
    )
    parser.add_argument(
        "--history-limit",
        type=int,
        default=DEFAULT_HISTORY_LIMIT,
        help=f"сколько последних сообщений хранить в истории (по умолчанию {DEFAULT_HISTORY_LIMIT})",
    )
    parser.add_argument("--log-file", default=None, help="файл для записи журнала (по умолчанию не ведётся)")
    return parser.parse_args(argv)


def validate_args(args: argparse.Namespace) -> None:
    if not (1 <= args.port <= 65535):
        raise ValueError("порт должен быть в диапазоне 1..65535")
    if args.history_limit < 0:
        raise ValueError("размер истории не может быть отрицательным")


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        validate_args(args)
        server = ChatServer(
            host=args.host,
            port=args.port,
            identity_file=args.identity_file,
            history_limit=args.history_limit,
            log_file=args.log_file,
        )
    except ValueError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 2
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        print("\nРабота чат-сервера прервана пользователем.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
