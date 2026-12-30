"""Тесты асинхронного эхо-сервера и клиента (server.py, client.py)."""

from __future__ import annotations

import asyncio
import contextlib
import io
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

import client as echo_client  # noqa: E402
import server as echo_server  # noqa: E402

SERVER_SCRIPT = BASE_DIR / "server.py"
CLIENT_SCRIPT = BASE_DIR / "client.py"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_port(port: int, timeout: float = 6.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"порт {port} не открылся за {timeout} с")


class EchoServerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().slow_callback_duration = 5.0
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.log_path = self.tmp_path / "echo.log"
        self.server = echo_server.EchoServer(port=0, log_file=self.log_path)
        await self.server.start()
        self.port = self.server.port
        self.assertNotEqual(self.port, 0)

    async def asyncTearDown(self) -> None:
        await self.server.stop()
        self._tmp.cleanup()

    async def _wait_active(self, expected: int, timeout: float = 3.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while self.server.active_clients != expected:
            if asyncio.get_running_loop().time() > deadline:
                self.fail(f"активных клиентов {self.server.active_clients}, ожидалось {expected}")
            await asyncio.sleep(0.01)

    def _logs_text(self) -> str:
        return "\n".join(self.server.get_logs())

    async def test_echo_roundtrip_in_one_connection(self) -> None:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        first = "Привет, асинхронный сервер!"
        payload = first.encode("utf-8")
        writer.write(payload)
        await writer.drain()
        echoed = await asyncio.wait_for(reader.readexactly(len(payload)), timeout=3)
        self.assertEqual(echoed.decode("utf-8"), first)

        second = "Второе сообщение в том же соединении"
        payload2 = second.encode("utf-8")
        writer.write(payload2)
        await writer.drain()
        echoed2 = await asyncio.wait_for(reader.readexactly(len(payload2)), timeout=3)
        self.assertEqual(echoed2.decode("utf-8"), second)

        writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await writer.wait_closed()
        await self._wait_active(0)

        logs = self._logs_text()
        self.assertIn("ЗАПУСК СЕРВЕРА", logs)
        self.assertIn("ПОДКЛЮЧЕНИЕ КЛИЕНТА", logs)
        self.assertIn("эхо", logs)
        self.assertIn("ОТКЛЮЧЕНИЕ КЛИЕНТА", logs)
        self.assertIn("[client-1]", logs)
        self.assertTrue(self.log_path.exists())
        file_text = self.log_path.read_text(encoding="utf-8")
        self.assertIn("ОТПРАВКА ДАННЫХ", file_text)
        self.assertIn("клиент #1", file_text)

    async def test_large_message_is_echoed_in_chunks(self) -> None:
        message = b"A" * 2500
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        writer.write(message)
        await writer.drain()
        echoed = await asyncio.wait_for(reader.readexactly(len(message)), timeout=5)
        self.assertEqual(echoed, message)
        writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await writer.wait_closed()
        await self._wait_active(0)

        logs = self.server.get_logs()
        receive_lines = [line for line in logs if "ПРИЁМ ДАННЫХ" in line]
        self.assertGreaterEqual(len(receive_lines), 3)
        total = 0
        for line in receive_lines:
            marker = "получено "
            start = line.index(marker) + len(marker)
            total += int(line[start:].split(" ", 1)[0])
        self.assertEqual(total, 2500)
        self.assertIn("всего 2500", "\n".join(logs))

    async def test_several_clients_are_served_concurrently(self) -> None:
        clients: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []
        for _ in range(3):
            reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
            clients.append((reader, writer))
        await self._wait_active(3)
        self.assertEqual(self.server.active_clients, 3)

        # Клиенты 1 и 3 молчат, а клиент 2 в это время получает эхо.
        message = "Сообщение от клиента 2, пока клиенты 1 и 3 молчат"
        payload = message.encode("utf-8")
        clients[1][1].write(payload)
        await clients[1][1].drain()
        echoed = await asyncio.wait_for(clients[1][0].readexactly(len(payload)), timeout=3)
        self.assertEqual(echoed.decode("utf-8"), message)
        self.assertEqual(self.server.active_clients, 3)

        # Теперь отправляет клиент 1 — соединение по-прежнему работает.
        message1 = "Клиент 1 тоже получил эхо"
        payload1 = message1.encode("utf-8")
        clients[0][1].write(payload1)
        await clients[0][1].drain()
        echoed1 = await asyncio.wait_for(clients[0][0].readexactly(len(payload1)), timeout=3)
        self.assertEqual(echoed1.decode("utf-8"), message1)

        logs = self._logs_text()
        self.assertIn("активных клиентов: 3", logs)
        for client_id in (1, 2, 3):
            self.assertIn(f"[client-{client_id}]", logs)

        for _reader, writer in clients:
            writer.close()
        for _reader, writer in clients:
            with contextlib.suppress(ConnectionError, OSError):
                await writer.wait_closed()
        await self._wait_active(0)

    async def test_client_functions_echo_multiple_messages(self) -> None:
        messages = ["Привет", "asyncio", "12345"]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            replies = await echo_client.tcp_echo_client("127.0.0.1", self.port, messages)
        self.assertEqual(replies, messages)
        text = output.getvalue()
        self.assertIn("СОЕДИНЕНИЕ С СЕРВЕРОМ", text)
        self.assertIn("ЭХО ПОЛУЧЕНО", text)
        self.assertIn("РАЗРЫВ СОЕДИНЕНИЯ С СЕРВЕРОМ", text)
        await self._wait_active(0)

    async def test_cli_client_exchange(self) -> None:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-X",
            "utf8",
            str(CLIENT_SCRIPT),
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--message",
            "Hello, asyncio!",
            "--message",
            "Привет, сервер!",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        out = stdout.decode("utf-8", errors="replace")
        err = stderr.decode("utf-8", errors="replace")
        self.assertEqual(process.returncode, 0, out + err)
        self.assertIn("ЭХО ПОЛУЧЕНО", out)
        self.assertIn("'Hello, asyncio!'", out)
        self.assertIn("'Привет, сервер!'", out)
        self.assertIn("ГОТОВО: получено эхо для 2 из 2 сообщений", out)
        await self._wait_active(0)

    async def test_cli_client_reports_connection_error(self) -> None:
        closed_port = find_free_port()
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-X",
            "utf8",
            str(CLIENT_SCRIPT),
            "--host",
            "127.0.0.1",
            "--port",
            str(closed_port),
            "--message",
            "никто не слушает",
            "--timeout",
            "0.5",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        err = stderr.decode("utf-8", errors="replace")
        self.assertEqual(process.returncode, 1)
        self.assertIn("ОШИБКА", err)
        self.assertIn("не удалось выполнить обмен", err)

    async def test_argument_validation(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(echo_server.main(["--port", "0"]), 2)
            self.assertEqual(echo_server.main(["--chunk", "0"]), 2)
            self.assertEqual(echo_client.main(["--port", "70000", "--message", "x"]), 2)
            self.assertEqual(echo_client.main(["--timeout", "0", "--message", "x"]), 2)
        self.assertIn("порт должен быть в диапазоне", err.getvalue())


class EchoServerSubprocessTests(unittest.TestCase):
    def test_server_and_client_programs_work_together(self) -> None:
        port = find_free_port()
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "server.log"
            server_process = subprocess.Popen(
                [
                    sys.executable,
                    "-X",
                    "utf8",
                    str(SERVER_SCRIPT),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(port),
                    "--log-file",
                    str(log_path),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                wait_for_port(port)
                completed = subprocess.run(
                    [
                        sys.executable,
                        "-X",
                        "utf8",
                        str(CLIENT_SCRIPT),
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(port),
                        "--message",
                        "Привет через CLI",
                        "--message",
                        "second message",
                    ],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=25,
                )
                self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
                self.assertIn("ЭХО ПОЛУЧЕНО", completed.stdout)
                self.assertIn("Привет через CLI", completed.stdout)
                self.assertIn("ГОТОВО: получено эхо для 2 из 2 сообщений", completed.stdout)
                self.assertTrue(log_path.exists())
                log_text = log_path.read_text(encoding="utf-8")
                self.assertIn("ЗАПУСК СЕРВЕРА", log_text)
                self.assertIn("ОТПРАВКА ДАННЫХ", log_text)
                self.assertIn("Привет через CLI", log_text)
            finally:
                if server_process.poll() is None:
                    server_process.terminate()
                    try:
                        server_process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        server_process.kill()
                        server_process.wait(timeout=5)
                if server_process.stderr is not None:
                    server_process.stderr.close()


if __name__ == "__main__":
    unittest.main()
