"""Тесты хранилища идентификации, чат-сервера и клиента чата."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from auth import IdentityStore  # noqa: E402
from chat_server import ChatServer  # noqa: E402

CHAT_CLIENT_SCRIPT = BASE_DIR / "chat_client.py"


# --------------------------------------------------------------------- helpers
async def read_line(reader: asyncio.StreamReader, timeout: float = 5.0) -> str:
    raw = await asyncio.wait_for(reader.readline(), timeout=timeout)
    if not raw:
        raise ConnectionError("сервер закрыл соединение")
    return raw.decode("utf-8", errors="replace").rstrip("\r\n")


async def no_line(reader: asyncio.StreamReader, timeout: float = 0.2) -> None:
    """Убедиться, что за timeout сервер не прислал клиенту ни одной строки."""
    with contextlib.suppress(asyncio.TimeoutError):
        raw = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if raw:
            raise AssertionError(f"получена неожиданная строка: {raw!r}")


async def send_line(writer: asyncio.StreamWriter, text: str) -> None:
    writer.write((text + "\n").encode("utf-8"))
    await writer.drain()


async def read_history_block(reader: asyncio.StreamReader) -> list[str]:
    start = await read_line(reader)
    assert start == "HISTORY_BEGIN", f"ожидалось HISTORY_BEGIN, получено {start!r}"
    entries: list[str] = []
    while True:
        line = await read_line(reader)
        if line == "HISTORY_END":
            return entries
        entries.append(line)


async def connect_and_auth(
    host: str,
    port: int,
    username: str,
    password: str,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, str, list[str]]:
    """Подключиться к чату и пройти аутентификацию; вернуть (reader, writer, ответ, история)."""
    reader, writer = await asyncio.open_connection(host, port)
    greeting = await read_line(reader)
    assert greeting == "AUTH_USER", f"ожидалось AUTH_USER, получено {greeting!r}"
    await send_line(writer, username)
    prompt = await read_line(reader)
    if prompt in ("AUTH_PASSWORD", "AUTH_REGISTER"):
        await send_line(writer, password)
        response = await read_line(reader)
    else:
        response = prompt
    history: list[str] = []
    if response.startswith("OK "):
        history = await read_history_block(reader)
    return reader, writer, response, history


async def login(
    host: str,
    port: int,
    username: str,
    password: str,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, str, list[str]]:
    reader, writer, response, history = await connect_and_auth(host, port, username, password)
    assert response.startswith("OK "), f"вход не выполнен: {response!r}"
    return reader, writer, response, history


async def close_writer(writer: asyncio.StreamWriter) -> None:
    if not writer.is_closing():
        writer.close()
    with contextlib.suppress(ConnectionError, OSError):
        await writer.wait_closed()


async def wait_until(predicate, timeout: float = 3.0, message: str = "условие не выполнилось") -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError(message)
        await asyncio.sleep(0.01)


# --------------------------------------------------------------------- auth
class IdentityStoreTests(unittest.TestCase):
    def test_register_verify_reload_and_clear(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "identity.json"
            store = IdentityStore(path)
            self.assertEqual(store.count, 0)
            self.assertFalse(store.exists("alice"))

            store.register("alice", "secret")
            self.assertTrue(path.exists())
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertIn("alice", data)
            self.assertNotIn("secret", path.read_text(encoding="utf-8"))
            self.assertIn("salt", data["alice"])
            self.assertIn("hash", data["alice"])
            self.assertTrue(store.exists("alice"))
            self.assertTrue(store.verify("alice", "secret"))
            self.assertFalse(store.verify("alice", "wrong"))
            self.assertFalse(store.verify("unknown", "secret"))
            self.assertEqual(store.usernames, ["alice"])

            with self.assertRaisesRegex(ValueError, "уже зарегистрирован"):
                store.register("alice", "another")

            reloaded = IdentityStore(path)
            self.assertTrue(reloaded.verify("alice", "secret"))
            reloaded.register("bob", "qwerty")
            self.assertEqual(reloaded.usernames, ["alice", "bob"])

            reloaded.clear()
            self.assertFalse(path.exists())
            self.assertEqual(reloaded.count, 0)
            self.assertFalse(reloaded.exists("alice"))
            reloaded.clear()  # повторная очистка не должна падать
            self.assertEqual(reloaded.count, 0)

            # После очистки имя можно зарегистрировать заново с другим паролем.
            reloaded.register("alice", "newpass")
            self.assertTrue(reloaded.verify("alice", "newpass"))
            self.assertFalse(reloaded.verify("alice", "secret"))

    def test_validation_and_broken_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "identity.json"
            store = IdentityStore(path)
            with self.assertRaisesRegex(ValueError, "от 1 до 32"):
                store.register("", "secret")
            with self.assertRaisesRegex(ValueError, "пробелы"):
                store.register("bad name", "secret")
            with self.assertRaisesRegex(ValueError, "не менее 4"):
                store.register("alice", "123")
            self.assertFalse(path.exists())

            path.write_text("{broken json", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "не удалось прочитать файл идентификации"):
                IdentityStore(path)


# --------------------------------------------------------------------- chat server
class ChatServerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().slow_callback_duration = 5.0
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmp.name)
        self.identity_path = self.tmp_path / "identity.json"
        self.log_path = self.tmp_path / "chat.log"
        self.server = ChatServer(
            port=0,
            identity_file=self.identity_path,
            history_limit=5,
            log_file=self.log_path,
        )
        await self.server.start()
        self.port = self.server.port

    async def asyncTearDown(self) -> None:
        await self.server.stop()
        self._tmp.cleanup()

    async def test_registration_login_history_and_broadcast(self) -> None:
        alice_reader, alice_writer, alice_resp, alice_history = await login(
            "127.0.0.1", self.port, "alice", "secret"
        )
        self.assertIn("Регистрация выполнена", alice_resp)
        self.assertEqual(alice_history, [])
        self.assertTrue(self.identity_path.exists())
        self.assertEqual(self.server.online_users, ["alice"])

        bob_reader, bob_writer, bob_resp, bob_history = await login(
            "127.0.0.1", self.port, "bob", "qwerty"
        )
        self.assertIn("Регистрация выполнена", bob_resp)
        self.assertEqual(bob_history, [])
        self.assertEqual(self.server.online_users, ["alice", "bob"])
        self.assertIn("bob присоединился к чату", await read_line(alice_reader))

        # Сообщение Алисы получает Боб, но не сама Алиса (рассылка «всем остальным»).
        await send_line(alice_writer, "Привет всем!")
        bob_incoming = await read_line(bob_reader)
        self.assertIn("alice: Привет всем!", bob_incoming)
        await no_line(alice_reader)

        # Сообщение Боба получает Алиса, но не сам Боб.
        await send_line(bob_writer, "Привет, Алиса!")
        alice_incoming = await read_line(alice_reader)
        self.assertIn("bob: Привет, Алиса!", alice_incoming)
        await no_line(bob_reader)

        # Список пользователей онлайн.
        await send_line(alice_writer, "/users")
        self.assertEqual(await read_line(alice_reader), "Пользователи онлайн (2): alice, bob")

        # Новый пользователь получает историю из двух сообщений.
        charlie_reader, charlie_writer, charlie_resp, charlie_history = await login(
            "127.0.0.1", self.port, "charlie", "charlie1"
        )
        self.assertIn("Регистрация выполнена", charlie_resp)
        self.assertEqual(len(charlie_history), 2)
        self.assertIn("alice: Привет всем!", charlie_history[0])
        self.assertIn("bob: Привет, Алиса!", charlie_history[1])
        self.assertEqual(self.server.online_users, ["alice", "bob", "charlie"])
        self.assertIn("charlie присоединился к чату", await read_line(alice_reader))
        self.assertIn("charlie присоединился к чату", await read_line(bob_reader))

        await send_line(charlie_writer, "/history")
        self.assertEqual(await read_history_block(charlie_reader), charlie_history)

        # Выход из чата: Боб получает подтверждение и исчезает из списка онлайн.
        await send_line(bob_writer, "/quit")
        self.assertEqual(await read_line(bob_reader), "BYE До свидания!")
        self.assertIn("bob покинул чат", await read_line(alice_reader))
        self.assertIn("bob покинул чат", await read_line(charlie_reader))
        await wait_until(lambda: self.server.online_users == ["alice", "charlie"])

        for writer in (alice_writer, bob_writer, charlie_writer):
            await close_writer(writer)
        await wait_until(lambda: self.server.online_users == [])
        logs = "\n".join(self.server.get_logs())
        self.assertIn("ВХОД ПОЛЬЗОВАТЕЛЯ: alice", logs)
        self.assertIn("СООБЩЕНИЕ от alice", logs)
        self.assertIn("ВЫХОД ПОЛЬЗОВАТЕЛЯ: bob", logs)
        self.assertTrue(self.log_path.exists())

    async def test_existing_user_password_and_duplicate_online(self) -> None:
        _reader, alice_writer, _resp, _history = await login("127.0.0.1", self.port, "alice", "secret")
        await send_line(alice_writer, "/quit")
        await close_writer(alice_writer)
        await wait_until(lambda: self.server.online_users == [])

        bad_reader, bad_writer, bad_resp, _ = await connect_and_auth(
            "127.0.0.1", self.port, "alice", "wrong-password"
        )
        self.assertEqual(bad_resp, "ERROR Неверный пароль")
        self.assertEqual(await asyncio.wait_for(bad_reader.read(100), 2), b"")
        await close_writer(bad_writer)

        reader, existing_writer, resp, _ = await login("127.0.0.1", self.port, "alice", "secret")
        self.assertIn("Добро пожаловать, alice!", resp)
        self.assertNotIn("Регистрация выполнена", resp)

        dup_reader, dup_writer, dup_resp, _ = await connect_and_auth(
            "127.0.0.1", self.port, "alice", "secret"
        )
        self.assertEqual(dup_resp, "ERROR Пользователь alice уже в сети")
        self.assertEqual(await asyncio.wait_for(dup_reader.read(100), 2), b"")
        await close_writer(dup_writer)

        await send_line(existing_writer, "/quit")
        self.assertEqual(await read_line(reader), "BYE До свидания!")
        await close_writer(existing_writer)
        await wait_until(lambda: self.server.online_users == [])

    async def test_history_keeps_last_messages_only(self) -> None:
        alice_reader, alice_writer, _resp, _history = await login(
            "127.0.0.1", self.port, "alice", "secret"
        )
        for number in range(1, 7):
            await send_line(alice_writer, f"сообщение {number}")
        await asyncio.sleep(0.05)

        _bob_reader, bob_writer, _bob_resp, bob_history = await login(
            "127.0.0.1", self.port, "bob", "qwerty"
        )
        self.assertIn("bob присоединился к чату", await read_line(alice_reader))
        self.assertEqual(len(bob_history), 5)
        self.assertIn("сообщение 2", bob_history[0])
        self.assertIn("сообщение 6", bob_history[-1])
        self.assertFalse(any("сообщение 1:" in entry for entry in bob_history))

        await close_writer(alice_writer)
        await close_writer(bob_writer)
        await wait_until(lambda: self.server.online_users == [])

    async def test_invalid_username_and_short_password(self) -> None:
        _r1, w1, resp1, _ = await connect_and_auth("127.0.0.1", self.port, "bad name", "secret")
        self.assertTrue(resp1.startswith("ERROR "))
        self.assertIn("пробелы", resp1)
        await close_writer(w1)

        reader2, w2, resp2, _ = await connect_and_auth("127.0.0.1", self.port, "newuser", "123")
        self.assertEqual(resp2, "ERROR пароль должен содержать не менее 4 символов")
        self.assertEqual(await asyncio.wait_for(reader2.read(100), 2), b"")
        self.assertFalse(self.server.identity.exists("newuser"))
        await close_writer(w2)
        self.assertEqual(self.server.online_users, [])

    async def test_cli_chat_clients_exchange_messages(self) -> None:
        bob_process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-X",
            "utf8",
            str(CHAT_CLIENT_SCRIPT),
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--username",
            "cli_bob",
            "--password",
            "bobpass",
            "--message",
            "Я Боб",
            "--linger",
            "2.0",
            "--delay",
            "0",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        await wait_until(lambda: "cli_bob" in self.server.online_users, timeout=8.0, message="cli_bob не вошёл")

        alice_process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-X",
            "utf8",
            str(CHAT_CLIENT_SCRIPT),
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--username",
            "cli_alice",
            "--password",
            "alicepass",
            "--message",
            "Привет, Боб!",
            "--linger",
            "0.1",
            "--delay",
            "0",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        alice_out, alice_err = await asyncio.wait_for(alice_process.communicate(), timeout=20)
        bob_out, bob_err = await asyncio.wait_for(bob_process.communicate(), timeout=20)
        alice_text = alice_out.decode("utf-8", errors="replace")
        bob_text = bob_out.decode("utf-8", errors="replace")
        self.assertEqual(alice_process.returncode, 0, alice_text + alice_err.decode("utf-8", errors="replace"))
        self.assertEqual(bob_process.returncode, 0, bob_text + bob_err.decode("utf-8", errors="replace"))
        self.assertIn("ВХОД ВЫПОЛНЕН: Регистрация выполнена. Добро пожаловать, cli_alice!", alice_text)
        self.assertIn("ОТПРАВЛЕНО: Привет, Боб!", alice_text)
        self.assertIn("Регистрация выполнена. Добро пожаловать, cli_bob!", bob_text)
        self.assertIn("cli_alice: Привет, Боб!", bob_text)
        self.assertIn("ИСТОРИЯ СООБЩЕНИЙ: получено записей: 1", alice_text)
        await wait_until(lambda: self.server.online_users == [])

    async def test_cli_wrong_password_returns_2(self) -> None:
        self.server.identity.register("existing", "correct")
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-X",
            "utf8",
            str(CHAT_CLIENT_SCRIPT),
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--username",
            "existing",
            "--password",
            "wrong",
            "--message",
            "не пройдёт",
            "--linger",
            "0",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        self.assertEqual(process.returncode, 2, stdout.decode("utf-8", errors="replace"))
        self.assertIn("ОШИБКА АУТЕНТИФИКАЦИИ: Неверный пароль", stderr.decode("utf-8", errors="replace"))
        self.assertEqual(self.server.online_users, [])


if __name__ == "__main__":
    unittest.main()
