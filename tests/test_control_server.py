"""Тесты сервера с управляющим контуром (control_server.py)."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from control_server import ControlServer  # noqa: E402
from tests.test_chat import (  # noqa: E402
    close_writer,
    connect_and_auth,
    login,
    read_line,
    send_line,
    wait_until,
)

CONTROL_SCRIPT = BASE_DIR / "control_server.py"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class ControlServerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().slow_callback_duration = 5.0
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.identity_path = self.tmp_path / "identity.json"
        self.log_path = self.tmp_path / "control.log"
        self.server = ControlServer(
            port=0,
            identity_file=self.identity_path,
            history_limit=10,
            log_file=self.log_path,
        )
        await self.server.start()
        self.port = self.server.port

    async def asyncTearDown(self) -> None:
        await self.server.stop()
        self._tmp.cleanup()

    async def test_pause_blocks_new_connections_and_existing_client_continues(self) -> None:
        alice_reader, alice_writer, _resp, _ = await login("127.0.0.1", self.port, "alice", "secret")
        bob_reader, bob_writer, _resp, _ = await login("127.0.0.1", self.port, "bob", "qwerty")
        self.assertIn("bob присоединился к чату", await read_line(alice_reader))

        pause_result = await self.server.execute_command("2")
        self.assertIn("приостановлено", pause_result)
        self.assertTrue(self.server.paused)
        self.assertIsNone(self.server._server)

        # Новое подключение к приостановленному серверу невозможно.
        with self.assertRaises((OSError, asyncio.TimeoutError)):
            await asyncio.wait_for(asyncio.open_connection("127.0.0.1", self.port), timeout=0.7)

        # Активные клиенты продолжают обмениваться сообщениями.
        await send_line(alice_writer, "Сообщение во время паузы")
        self.assertIn("alice: Сообщение во время паузы", await read_line(bob_reader))
        await send_line(bob_writer, "Ответ во время паузы")
        self.assertIn("bob: Ответ во время паузы", await read_line(alice_reader))

        resume_result = await self.server.execute_command("3")
        self.assertIn("возобновлено", resume_result)
        self.assertFalse(self.server.paused)
        self.assertIsNotNone(self.server._server)

        # После возобновления новые подключения снова принимаются.
        charlie_reader, charlie_writer, charlie_resp, _ = await login(
            "127.0.0.1", self.port, "charlie", "charlie1"
        )
        self.assertTrue(charlie_resp.startswith("OK "))
        self.assertIn("charlie присоединился к чату", await read_line(alice_reader))
        self.assertIn("charlie присоединился к чату", await read_line(bob_reader))
        self.assertIn("charlie", self.server.online_users)

        await send_line(charlie_writer, "Сообщение после возобновления")
        self.assertIn("charlie: Сообщение после возобновления", await read_line(alice_reader))
        self.assertIn("charlie: Сообщение после возобновления", await read_line(bob_reader))

        logs = "\n".join(self.server.get_logs())
        self.assertIn("ПРОСЛУШИВАНИЕ ПРИОСТАНОВЛЕНО", logs)
        self.assertIn("ПРОСЛУШИВАНИЕ ВОЗОБНОВЛЕНО", logs)

        for writer in (alice_writer, bob_writer, charlie_writer):
            await close_writer(writer)
        await wait_until(lambda: self.server.online_users == [])

    async def test_logs_show_and_clear(self) -> None:
        logs_text = await self.server.execute_command("4")
        self.assertIn("СЕРВЕР ЗАПУЩЕН", logs_text)
        self.assertIn("[SERVER]", logs_text)
        self.assertGreater(self.log_path.stat().st_size, 0)

        clear_result = await self.server.execute_command("5")
        self.assertIn("Логи очищены", clear_result)
        self.assertEqual(self.server.get_logs(), [])
        self.assertEqual(self.log_path.read_text(encoding="utf-8"), "")

        empty_result = await self.server.execute_command("4")
        self.assertEqual(empty_result, "Логи пусты.")

        # Новые события снова попадают в журнал и в файл.
        reader, writer, _resp, _ = await login("127.0.0.1", self.port, "alice", "secret")
        await send_line(writer, "сообщение для журнала")
        await close_writer(writer)
        await wait_until(lambda: self.server.online_users == [])
        await asyncio.sleep(0.05)
        new_logs = await self.server.execute_command("logs")
        self.assertIn("ВХОД ПОЛЬЗОВАТЕЛЯ: alice", new_logs)
        self.assertIn("СООБЩЕНИЕ от alice", new_logs)
        self.assertIn("ВЫХОД ПОЛЬЗОВАТЕЛЯ: alice", new_logs)
        self.assertIn("ВХОД ПОЛЬЗОВАТЕЛЯ: alice", self.log_path.read_text(encoding="utf-8"))

    async def test_clear_identity_file(self) -> None:
        _reader, writer, resp, _ = await login("127.0.0.1", self.port, "olduser", "oldpass")
        self.assertIn("Регистрация выполнена", resp)
        self.assertTrue(self.identity_path.exists())
        self.assertTrue(self.server.identity.exists("olduser"))
        await close_writer(writer)
        await wait_until(lambda: self.server.online_users == [])

        clear_result = await self.server.execute_command("6")
        self.assertIn("очищен", clear_result.lower())
        self.assertFalse(self.identity_path.exists())
        self.assertEqual(self.server.identity.count, 0)
        self.assertFalse(self.server.identity.exists("olduser"))
        self.assertIn("ФАЙЛ ИДЕНТИФИКАЦИИ ОЧИЩЕН", "\n".join(self.server.get_logs()))

        # После очистки пользователь с тем же именем регистрируется заново.
        reader2, writer2, resp2, _ = await login("127.0.0.1", self.port, "olduser", "newpass")
        self.assertIn("Регистрация выполнена", resp2)
        self.assertTrue(self.identity_path.exists())
        self.assertTrue(self.server.identity.verify("olduser", "newpass"))
        self.assertFalse(self.server.identity.verify("olduser", "oldpass"))
        await close_writer(writer2)
        await wait_until(lambda: self.server.online_users == [])

    async def test_shutdown_stops_server_and_disconnects_clients(self) -> None:
        reader, writer, _resp, _ = await login("127.0.0.1", self.port, "alice", "secret")
        result = await self.server.execute_command("1")
        self.assertIn("остановлен", result.lower())
        self.assertTrue(self.server.stopping)
        self.assertIsNone(self.server._server)
        self.assertEqual(self.server.online_users, [])
        self.assertEqual(await asyncio.wait_for(reader.read(100), timeout=2), b"")
        await close_writer(writer)

        with self.assertRaises((OSError, asyncio.TimeoutError)):
            await asyncio.wait_for(asyncio.open_connection("127.0.0.1", self.port), timeout=0.7)

        logs = "\n".join(self.server.get_logs())
        self.assertIn("СЕРВЕР ОСТАНОВЛЕН", logs)
        self.assertIn("СЕРВЕР ОСТАНОВЛЕН", self.log_path.read_text(encoding="utf-8"))

        # Повторная остановка безопасна.
        await self.server.stop()

    async def test_help_and_unknown_commands(self) -> None:
        help_text = await self.server.execute_command("help")
        self.assertIn("shutdown", help_text)
        self.assertIn("clear-identity", help_text)
        self.assertIn("pause", help_text)
        unknown = await self.server.execute_command("сделай-что-нибудь")
        self.assertIn("Неизвестная команда", unknown)
        # Команда pause по номеру и по слову работает одинаково.
        self.assertIn("приостановлено", await self.server.execute_command("2"))
        self.assertIn("уже на паузе", await self.server.execute_command("pause"))
        self.assertIn("возобновлено", await self.server.execute_command("resume"))

    async def test_auth_rejected_client_does_not_appear_online(self) -> None:
        self.server.identity.register("alice", "secret")
        _reader, writer, response, _ = await connect_and_auth(
            "127.0.0.1", self.port, "alice", "wrong"
        )
        self.assertEqual(response, "ERROR Неверный пароль")
        await close_writer(writer)
        self.assertEqual(self.server.online_users, [])
        # Сервер продолжает принимать корректные подключения.
        reader2, writer2, response2, _ = await login("127.0.0.1", self.port, "alice", "secret")
        self.assertTrue(response2.startswith("OK "))
        await close_writer(writer2)
        await wait_until(lambda: self.server.online_users == [])


class ControlServerCliTests(unittest.TestCase):
    def test_control_server_reads_commands_from_stdin(self) -> None:
        port = find_free_port()
        with tempfile.TemporaryDirectory() as tmp:
            identity = Path(tmp) / "identity.json"
            log_file = Path(tmp) / "control.log"
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-X",
                    "utf8",
                    str(CONTROL_SCRIPT),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(port),
                    "--identity-file",
                    str(identity),
                    "--log-file",
                    str(log_file),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            try:
                stdout, stderr = process.communicate(input="4\n5\n4\n1\n", timeout=20)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
            self.assertEqual(process.returncode, 0, stdout + stderr)
            self.assertIn("СЕРВЕР ЗАПУЩЕН", stdout)
            self.assertIn("СЕРВЕР ЗАПУЩЕН", stdout)
            self.assertIn("Логи очищены", stdout)
            self.assertIn("Логи пусты.", stdout)
            self.assertIn("Сервер остановлен.", stdout)
            self.assertIn("СЕРВЕР ОСТАНОВЛЕН", stdout)
            self.assertTrue(log_file.exists())
            self.assertTrue(identity.parent.exists())


if __name__ == "__main__":
    unittest.main()
