#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Хранилище идентификационных данных пользователей (файл identity.json).

Используется чат-сервером и сервером с управляющим контуром. Пароли не
хранятся в открытом виде: для каждого пользователя сохраняются случайная
соль и SHA-256 от соли и пароля. Файл перезаписывается атомарно.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
from pathlib import Path


class IdentityStore:
    """Реестр пользователей: регистрация, проверка пароля, очистка файла."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        self._users: dict[str, dict[str, str]] = self._load()

    @property
    def count(self) -> int:
        return len(self._users)

    @property
    def usernames(self) -> list[str]:
        return sorted(self._users)

    def _load(self) -> dict[str, dict[str, str]]:
        if not self.path.exists():
            return {}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise ValueError(f"не удалось прочитать файл идентификации {self.path}: {error}") from error
        if not isinstance(data, dict):
            raise ValueError(f"файл идентификации {self.path} имеет неверный формат")
        users: dict[str, dict[str, str]] = {}
        for name, record in data.items():
            if isinstance(name, str) and isinstance(record, dict):
                salt = record.get("salt")
                digest = record.get("hash")
                if isinstance(salt, str) and isinstance(digest, str):
                    users[name] = {"salt": salt, "hash": digest}
        return users

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_name(f"{self.path.name}.{os.getpid()}.tmp")
        try:
            temporary.write_text(json.dumps(self._users, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(temporary, self.path)
        finally:
            if temporary.exists():
                try:
                    temporary.unlink()
                except OSError:
                    pass

    @staticmethod
    def validate_username(username: str) -> str:
        name = username.strip()
        if not name or len(name) > 32:
            raise ValueError("имя пользователя должно содержать от 1 до 32 символов")
        if any(ch.isspace() or ord(ch) < 32 for ch in name):
            raise ValueError("имя пользователя не должно содержать пробелы и управляющие символы")
        return name

    @staticmethod
    def validate_password(password: str) -> str:
        if len(password) < 4:
            raise ValueError("пароль должен содержать не менее 4 символов")
        return password

    @staticmethod
    def _hash_password(salt: str, password: str) -> str:
        return hashlib.sha256((salt + password).encode("utf-8")).hexdigest()

    def exists(self, username: str) -> bool:
        return username in self._users

    def register(self, username: str, password: str) -> None:
        """Зарегистрировать нового пользователя и сохранить файл идентификации."""
        name = self.validate_username(username)
        secret = self.validate_password(password)
        if name in self._users:
            raise ValueError(f"пользователь {name} уже зарегистрирован")
        salt = secrets.token_hex(16)
        self._users[name] = {"salt": salt, "hash": self._hash_password(salt, secret)}
        self._save()

    def verify(self, username: str, password: str) -> bool:
        """Проверить пароль пользователя (сравнение за постоянное время)."""
        record = self._users.get(username)
        if record is None:
            return False
        actual = self._hash_password(record["salt"], password)
        return hmac.compare_digest(actual, record["hash"])

    def clear(self) -> None:
        """Очистить реестр и удалить файл идентификации."""
        self._users = {}
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass
