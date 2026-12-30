#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Сервер с управляющим контуром на asyncio (дополнительное задание 3).

Прослушивание порта и обслуживание клиентов выполняются в событийном цикле
asyncio (фоновые задачи), а главная корутина тем временем читает команды
оператора. Команды:
    1 / shutdown      — отключение сервера (завершение программы);
    2 / pause         — пауза (остановка прослушивания порта, активные клиенты
                        продолжают работу);
    3 / resume        — возобновление прослушивания порта после паузы;
    4 / logs          — показ журнала (последние записи, по умолчанию 50);
    5 / clear-logs    — очистка журнала (памяти и файла);
    6 / clear-identity — очистка файла идентификации пользователей;
    help              — справка.

Клиенты чата аутентифицируются по файлу идентификации (см. auth.py и
chat_server.py), поэтому команда очистки файла идентификации имеет смысл:
после неё новые пользователи регистрируются заново.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import threading

from chat_server import ChatServer, DEFAULT_HISTORY_LIMIT, DEFAULT_HOST

DEFAULT_CONTROL_PORT = 9097
DEFAULT_LOG_FILE = "control_server.log"


class ControlServer(ChatServer):
    """Чат-сервер с консольным управляющим контуром."""

    HELP = (
        "Команды управления сервером:\n"
        "  1 / shutdown       — отключение сервера (завершение программы)\n"
        "  2 / pause          — пауза (остановка прослушивания порта)\n"
        "  3 / resume         — возобновление прослушивания порта\n"
        "  4 / logs           — показ логов\n"
        "  5 / clear-logs     — очистка логов\n"
        "  6 / clear-identity — очистка файла идентификации\n"
        "  help               — эта справка"
    )

    ALIASES = {
        "1": "shutdown",
        "2": "pause",
        "3": "resume",
        "4": "logs",
        "5": "clear-logs",
        "6": "clear-identity",
        "exit": "shutdown",
        "quit": "shutdown",
        "stop": "shutdown",
        "off": "shutdown",
        "log": "logs",
        "show-logs": "logs",
        "clearlogs": "clear-logs",
        "clear-logs": "clear-logs",
        "clearidentity": "clear-identity",
        "clear-identity": "clear-identity",
        "?": "help",
    }

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_CONTROL_PORT,
        identity_file: str = "identity.json",
        history_limit: int = DEFAULT_HISTORY_LIMIT,
        log_file: str | None = DEFAULT_LOG_FILE,
    ) -> None:
        super().__init__(
            host=host,
            port=port,
            identity_file=identity_file,
            history_limit=history_limit,
            log_file=log_file,
        )
        self.paused = False

    # ------------------------------------------------------------------ команды
    async def pause(self) -> str:
        """Остановить прослушивание порта, не закрывая активные соединения."""
        if self.paused or self._server is None:
            return "Сервер уже на паузе."
        server = self._server
        self._server = None
        server.close()  # закрывает слушающий сокет; активные соединения работают
        self._paused_servers.append(server)
        self.paused = True
        self.log(
            f"ПРОСЛУШИВАНИЕ ПРИОСТАНОВЛЕНО: порт {self.port} не принимает новые подключения; "
            f"активных клиентов: {len(self.clients)}"
        )
        return f"Прослушивание порта {self.port} приостановлено (пауза). Активные клиенты продолжают работу."

    async def resume(self) -> str:
        """Возобновить прослушивание порта после паузы."""
        if not self.paused:
            return "Сервер уже слушает порт."
        try:
            server = await asyncio.start_server(self._on_connect, self.host, self.port)
        except OSError as error:
            self.log(f"НЕ УДАЛОСЬ ВОЗОБНОВИТЬ ПРОСЛУШИВАНИЕ: {error}")
            return f"Ошибка возобновления прослушивания: {error}"
        self._server = server
        self.paused = False
        self.log(f"ПРОСЛУШИВАНИЕ ВОЗОБНОВЛЕНО: {self.host}:{self.port}")
        return f"Прослушивание возобновлено: {self.host}:{self.port}."

    def get_logs_text(self, limit: int | None = None) -> str:
        lines = self.get_logs(limit)
        return "\n".join(lines) if lines else "Логи пусты."

    def clear_logs(self) -> None:
        """Очистить журнал в памяти и файл журнала."""
        self._logs.clear()
        if self.log_file is not None:
            self.log_file.parent.mkdir(parents=True, exist_ok=True)
            self.log_file.write_text("", encoding="utf-8")

    async def execute_command(self, raw: str) -> str:
        """Выполнить одну команду управляющего контура и вернуть текст ответа."""
        stripped = raw.strip()
        command = self.ALIASES.get(stripped.lower(), stripped.lower())
        if command == "shutdown":
            await self.stop()
            return "Сервер остановлен."
        if command == "pause":
            return await self.pause()
        if command == "resume":
            return await self.resume()
        if command == "logs":
            return self.get_logs_text()
        if command == "clear-logs":
            self.clear_logs()
            return "Логи очищены."
        if command == "clear-identity":
            self.identity.clear()
            self.log(f"ФАЙЛ ИДЕНТИФИКАЦИИ ОЧИЩЕН: {self.identity.path}")
            return f"Файл идентификации {self.identity.path} очищен."
        if command in ("help", ""):
            return self.HELP
        return f"Неизвестная команда: {stripped!r}. Введите help для списка команд."

    # ------------------------------------------------------------------ консоль
    @staticmethod
    def _console_reader(lines: "asyncio.Queue[str | None]", loop: asyncio.AbstractEventLoop) -> None:
        """Фоновый демон-поток: читает строки stdin и передаёт их в очередь asyncio."""
        while True:
            try:
                line = input("> ")
            except (EOFError, KeyboardInterrupt):
                line = None
            except Exception:
                line = None
            loop.call_soon_threadsafe(lines.put_nowait, line)
            if line is None:
                return

    async def control_loop(self) -> None:
        """Главная корутина: принимать и выполнять команды пользователя."""
        loop = asyncio.get_running_loop()
        lines: "asyncio.Queue[str | None]" = asyncio.Queue()
        threading.Thread(
            target=self._console_reader,
            args=(lines, loop),
            name="control-console",
            daemon=True,
        ).start()
        print(self.HELP, flush=True)
        while not self._stopping:
            raw = await lines.get()
            if raw is None:
                print("\nВвод команд завершён — остановка сервера.", flush=True)
                await self.stop()
                break
            if not raw.strip():
                continue
            result = await self.execute_command(raw)
            print(result, flush=True)

    async def serve_with_control(self) -> None:
        await self.start()
        try:
            await self.control_loop()
        finally:
            await self.stop()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Асинхронный чат-сервер с управляющим контуром (asyncio).")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"адрес прослушивания (по умолчанию {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_CONTROL_PORT, help=f"порт (по умолчанию {DEFAULT_CONTROL_PORT})")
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
    parser.add_argument(
        "--log-file",
        default=DEFAULT_LOG_FILE,
        help=f"файл журнала (по умолчанию {DEFAULT_LOG_FILE})",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        if not (1 <= args.port <= 65535):
            raise ValueError("порт должен быть в диапазоне 1..65535")
        if args.history_limit < 0:
            raise ValueError("размер истории не может быть отрицательным")
        server = ControlServer(
            host=args.host,
            port=args.port,
            identity_file=args.identity_file,
            history_limit=args.history_limit,
            log_file=args.log_file,
        )
        asyncio.run(server.serve_with_control())
    except ValueError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\nРабота сервера прервана пользователем.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
