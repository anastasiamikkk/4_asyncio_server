#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Асинхронный сканер TCP-портов на asyncio (дополнительное задание 1).

Программа запрашивает имя хоста или IP-адрес и проверяет порты диапазона,
подключаясь к каждому через asyncio.open_connection с тайм-аутом. Число
одновременных подключений ограничено семафором (--workers), поэтому проверка
идёт параллельно, но не создаёт тысячи соединений разом. Открытые порты
выводятся по возрастанию номеров, прогресс отображается прогресс-баром.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import socket
import sys
from typing import TextIO

DEFAULT_HOST = "127.0.0.1"
DEFAULT_START_PORT = 1
DEFAULT_END_PORT = 65535
DEFAULT_WORKERS = 500
DEFAULT_TIMEOUT = 0.5


class ProgressBar:
    """Прогресс-бар в одной строке терминала (обновление не чаще 1% прогресса)."""

    def __init__(
        self,
        total: int,
        width: int = 30,
        stream: TextIO | None = None,
        enabled: bool = True,
    ) -> None:
        self.total = max(1, total)
        self.width = width
        self.stream = stream if stream is not None else sys.stdout
        self.enabled = enabled
        self.done = 0
        self.open_ports = 0
        self.frames: list[str] = []
        self._last_percent = -1

    def _line(self, percent: int) -> str:
        filled = int(self.width * self.done / self.total)
        bar = "#" * filled + "-" * (self.width - filled)
        return f"[{bar}] {percent:3d}% ({self.done}/{self.total}), открыто: {self.open_ports}"

    def update(self, done: int | None = None, open_ports: int | None = None) -> None:
        """Обновить прогресс-бар (перерисовка только при изменении процента)."""
        if done is not None:
            self.done = done
        if open_ports is not None:
            self.open_ports = open_ports
        percent = min(100, self.done * 100 // self.total)
        if percent == self._last_percent:
            return
        self._last_percent = percent
        line = self._line(percent)
        self.frames.append(line)
        if self.enabled:
            self.stream.write("\r" + line)
            self.stream.flush()

    def finish(self, open_ports: int | None = None) -> None:
        """Завершить прогресс-бар: гарантированно показать 100% и перевести строку."""
        if open_ports is not None:
            self.open_ports = open_ports
        self.done = self.total
        if self._last_percent != 100:
            self._last_percent = 100
            line = self._line(100)
            self.frames.append(line)
            if self.enabled:
                self.stream.write("\r" + line)
        if self.enabled:
            self.stream.write("\n")
            self.stream.flush()


def validate_scan_args(start_port: int, end_port: int, workers: int, timeout: float) -> None:
    if not (1 <= start_port <= 65535):
        raise ValueError("начальный порт должен быть в диапазоне 1..65535")
    if not (1 <= end_port <= 65535):
        raise ValueError("конечный порт должен быть в диапазоне 1..65535")
    if start_port > end_port:
        raise ValueError("начальный порт не может быть больше конечного")
    if workers < 1:
        raise ValueError("число параллельных проверок (--workers) должно быть не меньше 1")
    if timeout <= 0:
        raise ValueError("тайм-аут (--timeout) должен быть больше 0")


async def resolve_host(host: str) -> str:
    """Разрешить имя хоста в IP-адрес (предпочтительно IPv4)."""
    host = host.strip()
    if not host:
        raise ValueError("имя хоста не может быть пустым")
    try:
        infos = await asyncio.to_thread(socket.getaddrinfo, host, None, type=socket.SOCK_STREAM)
    except OSError as error:
        raise ValueError(f"не удалось разрешить хост {host!r}: {error}") from error
    if not infos:
        raise ValueError(f"не удалось разрешить хост {host!r}")
    for family, _type, _proto, _canonname, sockaddr in infos:
        if family == socket.AF_INET:
            return str(sockaddr[0])
    return str(infos[0][4][0])


async def scan_port(address: str, port: int, timeout: float = DEFAULT_TIMEOUT) -> bool:
    """Проверить один порт: True, если удалось установить TCP-соединение."""
    writer: asyncio.StreamWriter | None = None
    try:
        _reader, writer = await asyncio.wait_for(asyncio.open_connection(address, port), timeout=timeout)
        return True
    except (OSError, asyncio.TimeoutError):
        return False
    finally:
        if writer is not None:
            if not writer.is_closing():
                writer.close()
            with contextlib.suppress(ConnectionError, OSError, asyncio.TimeoutError):
                await writer.wait_closed()


async def scan_ports(
    host: str,
    start_port: int = DEFAULT_START_PORT,
    end_port: int = DEFAULT_END_PORT,
    timeout: float = DEFAULT_TIMEOUT,
    workers: int = DEFAULT_WORKERS,
    progress: ProgressBar | None = None,
) -> list[int]:
    """Просканировать диапазон портов и вернуть отсортированный список открытых.

    Семафор ограничивает число одновременно открытых соединений значением
    workers; все проверки являются задачами asyncio и выполняются конкурентно.
    """
    validate_scan_args(start_port, end_port, workers, timeout)
    address = await resolve_host(host)
    total = end_port - start_port + 1
    if progress is None:
        progress = ProgressBar(total, enabled=False)
    semaphore = asyncio.Semaphore(min(workers, total))
    done = 0
    found = 0

    async def check(port: int) -> tuple[int, bool]:
        nonlocal done, found
        async with semaphore:
            is_open = await scan_port(address, port, timeout)
        done += 1
        if is_open:
            found += 1
        progress.update(done, found)
        return port, is_open

    results = await asyncio.gather(*(check(port) for port in range(start_port, end_port + 1)))
    open_ports = sorted(port for port, is_open in results if is_open)
    progress.finish(len(open_ports))
    return open_ports


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Асинхронный сканер TCP-портов на asyncio.")
    parser.add_argument("--host", default=None, help="имя хоста или IP-адрес (если не задан — запрос в консоли)")
    parser.add_argument("--start-port", type=int, default=DEFAULT_START_PORT, help="начальный порт (по умолчанию 1)")
    parser.add_argument("--end-port", type=int, default=DEFAULT_END_PORT, help="конечный порт (по умолчанию 65535)")
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help=f"максимум одновременных проверок (по умолчанию {DEFAULT_WORKERS})",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"тайм-аут подключения к порту в секундах (по умолчанию {DEFAULT_TIMEOUT})",
    )
    parser.add_argument("--no-progress", action="store_true", help="не показывать прогресс-бар")
    return parser.parse_args(argv)


async def run_scanner(args: argparse.Namespace, host: str) -> int:
    total = args.end_port - args.start_port + 1
    enabled = (not args.no_progress) and sys.stdout.isatty()
    progress = ProgressBar(total, enabled=enabled)
    print(
        f"Сканирование хоста {host} (порты {args.start_port}–{args.end_port}): "
        f"параллельных проверок {min(args.workers, total)}, тайм-аут {args.timeout} с",
        flush=True,
    )
    open_ports = await scan_ports(
        host,
        start_port=args.start_port,
        end_port=args.end_port,
        timeout=args.timeout,
        workers=args.workers,
        progress=progress,
    )
    for port in open_ports:
        print(f"Порт {port} открыт", flush=True)
    if open_ports:
        listed = ", ".join(str(port) for port in open_ports)
        print(f"Сканирование завершено: проверено {total} портов, открыто {len(open_ports)}: {listed}", flush=True)
    else:
        print(f"Сканирование завершено: проверено {total} портов, открытых портов не найдено", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        validate_scan_args(args.start_port, args.end_port, args.workers, args.timeout)
    except ValueError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 2
    host = args.host
    if host is None:
        try:
            entered = input("Введите имя хоста или IP-адрес [127.0.0.1]: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nВвод отменён.", file=sys.stderr)
            return 130
        host = entered or DEFAULT_HOST
    try:
        return asyncio.run(run_scanner(args, host))
    except ValueError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\nСканирование прервано пользователем.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
