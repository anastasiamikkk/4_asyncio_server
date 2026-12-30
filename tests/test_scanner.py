"""Тесты асинхронного сканера TCP-портов (scanner.py)."""

from __future__ import annotations

import asyncio
import contextlib
import io
import socket
import sys
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

import scanner  # noqa: E402

SCANNER_SCRIPT = BASE_DIR / "scanner.py"


def find_three_consecutive_free_ports(start: int = 46000, end: int = 55000) -> int:
    """Найти три подряд свободных порта; вернуть первый из них."""
    for base in range(start, end - 3):
        sockets: list[socket.socket] = []
        try:
            for port in (base, base + 1, base + 2):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.bind(("127.0.0.1", port))
                sockets.append(sock)
            return base
        except OSError:
            continue
        finally:
            for sock in sockets:
                sock.close()
    raise unittest.SkipTest("не удалось найти три свободных порта подряд")


async def _accept_and_close(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        await reader.read(1)
    finally:
        if not writer.is_closing():
            writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await writer.wait_closed()


class ProgressBarTests(unittest.TestCase):
    def test_progress_bar_frames_and_finish(self) -> None:
        stream = io.StringIO()
        bar = scanner.ProgressBar(total=4, width=10, stream=stream, enabled=True)
        bar.update(1, 0)
        bar.update(2, 1)
        bar.update(2, 1)  # тот же процент — повторной перерисовки нет
        bar.finish(2)
        self.assertEqual(len(bar.frames), 3)
        self.assertIn(" 25% (1/4), открыто: 0", bar.frames[0])
        self.assertIn(" 50% (2/4), открыто: 1", bar.frames[1])
        self.assertIn("100% (4/4), открыто: 2", bar.frames[2])
        output = stream.getvalue()
        self.assertTrue(output.startswith("\r"))
        self.assertIn("\r", output)
        self.assertTrue(output.endswith("\n"))
        self.assertIn("#" * 10, output)
        self.assertIn("100% (4/4), открыто: 2", output)

    def test_progress_bar_disabled_writes_nothing(self) -> None:
        stream = io.StringIO()
        bar = scanner.ProgressBar(total=2, stream=stream, enabled=False)
        bar.update(1, 0)
        bar.finish(1)
        self.assertEqual(stream.getvalue(), "")
        self.assertEqual(len(bar.frames), 2)
        self.assertIn("100% (2/2), открыто: 1", bar.frames[-1])


class ScannerArgumentTests(unittest.TestCase):
    def test_validate_scan_args(self) -> None:
        scanner.validate_scan_args(1, 1024, 100, 0.5)
        cases = [
            (0, 10, 1, 0.5),
            (10, 70000, 1, 0.5),
            (20, 10, 1, 0.5),
            (1, 10, 0, 0.5),
            (1, 10, 1, 0.0),
            (1, 10, 1, -1.0),
        ]
        for start, end, workers, timeout in cases:
            with self.subTest(start=start, end=end, workers=workers, timeout=timeout):
                with self.assertRaises(ValueError):
                    scanner.validate_scan_args(start, end, workers, timeout)

    def test_cli_validation_errors(self) -> None:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
            code = scanner.main(["--host", "127.0.0.1", "--start-port", "10", "--end-port", "5", "--no-progress"])
        self.assertEqual(code, 2)
        self.assertIn("начальный порт не может быть больше конечного", err.getvalue())

        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
            code = scanner.main(["--host", "127.0.0.1", "--start-port", "1", "--end-port", "1", "--workers", "0"])
        self.assertEqual(code, 2)
        self.assertIn("должно быть не меньше 1", err.getvalue())


class ScannerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().slow_callback_duration = 5.0

    async def test_resolve_host(self) -> None:
        self.assertEqual(await scanner.resolve_host("127.0.0.1"), "127.0.0.1")
        self.assertEqual(await scanner.resolve_host(" 127.0.0.1 "), "127.0.0.1")
        with self.assertRaises(ValueError):
            await scanner.resolve_host("")
        with self.assertRaises(ValueError):
            await scanner.resolve_host("256.256.256.256")

    async def test_scan_port_open_and_closed(self) -> None:
        server = await asyncio.start_server(_accept_and_close, "127.0.0.1", 0)
        port = int(server.sockets[0].getsockname()[1])
        try:
            self.assertTrue(await scanner.scan_port("127.0.0.1", port, timeout=1.0))
        finally:
            server.close()
            await server.wait_closed()
        self.assertFalse(await scanner.scan_port("127.0.0.1", port, timeout=0.2))

    async def test_scan_ports_parallel_sorted_with_progress(self) -> None:
        base = find_three_consecutive_free_ports()
        server1 = await asyncio.start_server(_accept_and_close, "127.0.0.1", base)
        server2 = await asyncio.start_server(_accept_and_close, "127.0.0.1", base + 2)
        stream = io.StringIO()
        progress = scanner.ProgressBar(total=3, stream=stream, enabled=True)
        try:
            open_ports = await scanner.scan_ports(
                "127.0.0.1",
                start_port=base,
                end_port=base + 2,
                timeout=0.3,
                workers=3,
                progress=progress,
            )
        finally:
            for server in (server1, server2):
                server.close()
            await asyncio.gather(server1.wait_closed(), server2.wait_closed())
        self.assertEqual(open_ports, [base, base + 2])
        self.assertEqual(progress.done, 3)
        self.assertIn("100% (3/3), открыто: 2", progress.frames[-1])
        self.assertIn("100% (3/3), открыто: 2", stream.getvalue())

    async def test_cli_scanner_outputs_open_ports_in_order(self) -> None:
        base = find_three_consecutive_free_ports()
        server1 = await asyncio.start_server(_accept_and_close, "127.0.0.1", base)
        server2 = await asyncio.start_server(_accept_and_close, "127.0.0.1", base + 2)
        try:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-X",
                "utf8",
                str(SCANNER_SCRIPT),
                "--host",
                "127.0.0.1",
                "--start-port",
                str(base),
                "--end-port",
                str(base + 2),
                "--workers",
                "3",
                "--timeout",
                "0.3",
                "--no-progress",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        finally:
            for server in (server1, server2):
                server.close()
            await asyncio.gather(server1.wait_closed(), server2.wait_closed())
        out = stdout.decode("utf-8", errors="replace")
        err = stderr.decode("utf-8", errors="replace")
        self.assertEqual(process.returncode, 0, out + err)
        first_line = f"Порт {base} открыт"
        second_line = f"Порт {base + 2} открыт"
        self.assertIn(first_line, out)
        self.assertIn(second_line, out)
        self.assertLess(out.index(first_line), out.index(second_line))
        self.assertNotIn(f"Порт {base + 1} открыт", out)
        self.assertIn(f"проверено 3 портов, открыто 2: {base}, {base + 2}", out)
        self.assertNotIn("\r", out.replace("\r\n", "\n"))

    async def test_cli_unresolvable_host(self) -> None:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-X",
            "utf8",
            str(SCANNER_SCRIPT),
            "--host",
            "256.256.256.256",
            "--start-port",
            "1",
            "--end-port",
            "1",
            "--no-progress",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        err = stderr.decode("utf-8", errors="replace")
        self.assertEqual(process.returncode, 2, stdout.decode("utf-8", errors="replace") + err)
        self.assertIn("не удалось разрешить хост", err)


if __name__ == "__main__":
    unittest.main()
