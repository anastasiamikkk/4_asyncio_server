#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронный TCP-эхо-сервер на основе asyncio.

Сервер принимает подключения через asyncio.start_server. Для каждого клиента
создаётся отдельная задача-корутина client-N, которая читает данные порциями
и сразу возвращает их отправителю (эхо). Все клиенты обслуживаются конкурентно
в одном потоке управления событийного цикла.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import sys
import time
from collections import deque
from itertools import count
from pathlib import Path

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9095
DEFAULT_CHUNK = 1024


def preview(data: bytes, limit: int = 80) -> str:
    """Безопасное текстовое представление порции данных для лога."""
    text = data[:limit].decode("utf-8", errors="replace")
    text = text.replace("\r", "\\r").replace("\n", "\\n")
    if len(data) > limit:
        text += "..."
    return text


class EchoServer:
    """Асинхронный эхо-сервер с журналированием и корректной остановкой."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        max_chunk: int = DEFAULT_CHUNK,
        log_file: str | Path | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.max_chunk = max_chunk
        self.log_file = Path(log_file) if log_file is not None else None
        self._server: asyncio.AbstractServer | None = None
        self._stop_event = asyncio.Event()
        self._stopped = False
        self._client_tasks: set[asyncio.Task[None]] = set()
        self._writers: set[asyncio.StreamWriter] = set()
        self._client_ids = count(1)
        self._active_clients = 0
        self._logs: deque[str] = deque(maxlen=2000)

    # ------------------------------------------------------------------ журнал
    @property
    def actual_port(self) -> int:
        """Фактический порт прослушивания (важно при port=0)."""
        if self._server is not None and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self.port

    @property
    def active_clients(self) -> int:
        return self._active_clients

    def get_logs(self, limit: int | None = None) -> list[str]:
        """Вернуть последние строки журнала (или все, если limit не задан)."""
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
        """Запустить прослушивание порта."""
        if self._server is not None:
            return
        self._stopped = False
        self._server = await asyncio.start_server(self._on_connect, self.host, self.port)
        self.port = self.actual_port
        self.log(f"ЗАПУСК СЕРВЕРА: сервер слушает {self.host}:{self.port}; размер порции: {self.max_chunk} байт")

    def _on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Callback start_server: создаёт отдельную задачу-корутину на клиента."""
        client_id = next(self._client_ids)
        task = asyncio.create_task(
            self._handle_client(client_id, reader, writer),
            name=f"client-{client_id}",
        )
        self._client_tasks.add(task)
        task.add_done_callback(self._client_tasks.discard)

    async def _handle_client(
        self,
        client_id: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Обслуживание одного клиента: чтение порций и немедленное эхо."""
        current = asyncio.current_task()
        task_name = current.get_name() if current is not None else f"client-{client_id}"
        peer = writer.get_extra_info("peername")
        peer_text = f"{peer[0]}:{peer[1]}" if peer else "неизвестно"
        self._writers.add(writer)
        self._active_clients += 1
        self.log(
            f"ПОДКЛЮЧЕНИЕ КЛИЕНТА: клиент #{client_id} ({peer_text}) обслуживается в задаче {task_name}; "
            f"активных клиентов: {self._active_clients}",
            source=task_name,
        )
        received_total = 0
        try:
            while not self._stop_event.is_set():
                data = await reader.read(self.max_chunk)
                if not data:
                    break
                received_total += len(data)
                self.log(
                    f"ПРИЁМ ДАННЫХ: от клиента #{client_id} получено {len(data)} байт "
                    f"(всего {received_total}): {preview(data)}",
                    source=task_name,
                )
                writer.write(data)
                await writer.drain()
                self.log(
                    f"ОТПРАВКА ДАННЫХ: клиенту #{client_id} возвращено {len(data)} байт (эхо)",
                    source=task_name,
                )
        except (ConnectionError, OSError) as error:
            if not self._stop_event.is_set():
                self.log(
                    f"ОШИБКА ОБМЕНА: соединение с клиентом #{client_id} прервано: {error}",
                    source=task_name,
                )
        except asyncio.CancelledError:
            # Задача отменяется при остановке сервера; ошибка не логируется.
            raise
        finally:
            self._writers.discard(writer)
            if not writer.is_closing():
                writer.close()
            with contextlib.suppress(ConnectionError, OSError):
                await writer.wait_closed()
            self._active_clients = max(0, self._active_clients - 1)
            self.log(
                f"ОТКЛЮЧЕНИЕ КЛИЕНТА: клиент #{client_id} отключён; активных клиентов: "
                f"{self._active_clients}; всего получено {received_total} байт",
                source=task_name,
            )

    async def serve_forever(self) -> None:
        """Запустить сервер и работать до внешней остановки или Ctrl+C."""
        await self.start()
        try:
            await self._stop_event.wait()
        finally:
            await self.stop()

    async def stop(self) -> None:
        """Корректно остановить сервер: закрыть сокеты, отменить задачи клиентов."""
        if self._stopped:
            return
        self._stopped = True
        self._stop_event.set()
        server = self._server
        self._server = None
        if server is not None:
            server.close()
        for writer in list(self._writers):
            if not writer.is_closing():
                writer.close()
        current = asyncio.current_task()
        tasks = [task for task in self._client_tasks if task is not current and not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if server is not None:
            with contextlib.suppress(asyncio.TimeoutError, ConnectionError, OSError):
                await asyncio.wait_for(server.wait_closed(), timeout=2)
        self.log("СЕРВЕР ОСТАНОВЛЕН: прослушивание порта прекращено, задачи клиентов завершены")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Асинхронный TCP-эхо-сервер на asyncio (для каждого клиента — отдельная задача)."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"адрес прослушивания (по умолчанию {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"порт (по умолчанию {DEFAULT_PORT})")
    parser.add_argument(
        "--chunk",
        type=int,
        default=DEFAULT_CHUNK,
        help=f"размер порции чтения в байтах (по умолчанию {DEFAULT_CHUNK})",
    )
    parser.add_argument("--log-file", default=None, help="файл для записи журнала (по умолчанию не ведётся)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not (1 <= args.port <= 65535):
        print("Ошибка: порт должен быть в диапазоне 1..65535", file=sys.stderr)
        return 2
    if args.chunk < 1:
        print("Ошибка: размер порции должен быть не меньше 1", file=sys.stderr)
        return 2
    server = EchoServer(host=args.host, port=args.port, max_chunk=args.chunk, log_file=args.log_file)
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        print("\nРабота сервера прервана пользователем.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
