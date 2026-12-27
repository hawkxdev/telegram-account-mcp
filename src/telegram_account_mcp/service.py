import asyncio
import json
import logging
import os
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from hashlib import sha256
from io import BytesIO
from pathlib import Path

from telethon import TelegramClient
from telethon.tl.types import (
    DocumentAttributeFilename, InlineButtonTypeUrl, MessageEntityTextUrl, ReplyInlineMarkup,
)

from .contract import Message, Status
from .telegram_limits import GuardedTelegramClient, TelegramLimits, TelegramRateLimited, media_submitted

FIXTURE = {
    101: [
        (10, False, "Could you confirm Thursday's meeting?"),
        (11, True, "I'll check my schedule and get back to you."),
        (12, False, "Does 2:00 PM work for you?"),
        (13, False, "I'm also available on Friday."),
    ],
    202: [(11, False, "Let's discuss the estimate tomorrow.")],
}


@dataclass(frozen=True)
class Reply:
    chat_id: int
    reply_to: int
    text: str
    filename: str
    attachment: bytes


FIXTURE_APPROVAL = Reply(101, 12, "2:00 PM works for me.", "meeting.txt", b"Meeting at 14:00")
_FIXTURE_APPROVAL_RU = replace(FIXTURE_APPROVAL, text="В 14:00 подойдёт.")


@dataclass(frozen=True)
class AuthorizedReply:
    """Host-owned grant. Its opaque ID is stable and unique to this exact operation."""

    operation_id: str
    account_id: int
    reply: Reply


class ReplyJournal:
    """Use one database in a private directory across all attempts and restarts."""

    def __init__(self, path: Path):
        self.path = path

    def claim(self, grant: AuthorizedReply) -> tuple[bool, str, int | None]:
        reply = grant.reply
        payload = json.dumps((
            grant.account_id, reply.chat_id, reply.reply_to, reply.text,
            reply.filename, reply.attachment.hex(),
        ))
        payload_hash = sha256(payload.encode("utf-8")).digest()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "CREATE TABLE IF NOT EXISTS reply_attempts "
                "(operation_id TEXT PRIMARY KEY, payload_hash BLOB NOT NULL, "
                "message_id INTEGER, verified INTEGER NOT NULL DEFAULT 0)"
            )
            columns = {column[1] for column in db.execute("PRAGMA table_info(reply_attempts)")}
            if "verified" not in columns:
                db.execute("ALTER TABLE reply_attempts ADD COLUMN verified INTEGER NOT NULL DEFAULT 0")
            db.execute(
                "CREATE TABLE IF NOT EXISTS reply_retries "
                "(operation_id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL)"
            )
            existing = db.execute(
                "SELECT operation_id, payload_hash, message_id FROM reply_attempts "
                "WHERE operation_id = ? OR operation_id = "
                "(SELECT attempt_id FROM reply_retries WHERE operation_id = ?)",
                (grant.operation_id, grant.operation_id),
            ).fetchone()
            if existing is not None:
                attempt_id, claimed_hash, message_id = existing
                if claimed_hash != payload_hash:
                    raise PermissionError
                return False, attempt_id, message_id

            pending = db.execute(
                "SELECT operation_id, message_id FROM reply_attempts "
                "WHERE payload_hash = ? AND verified = 0 LIMIT 2", (payload_hash,),
            ).fetchall()
            if len(pending) > 1:
                raise TimeoutError("delivery_unconfirmed")
            if pending:
                attempt_id, message_id = pending[0]
                db.execute("INSERT INTO reply_retries VALUES (?, ?)", (grant.operation_id, attempt_id))
                return False, attempt_id, message_id

            db.execute(
                "INSERT INTO reply_attempts (operation_id, payload_hash) VALUES (?, ?)",
                (grant.operation_id, payload_hash),
            )
            return True, grant.operation_id, None

    def record_acknowledgement(self, operation_id: str, message_id: int) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute(
                "UPDATE reply_attempts SET message_id = ? WHERE operation_id = ?",
                (message_id, operation_id),
            )

    def record_verification(self, operation_id: str) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE reply_attempts SET verified = 1 WHERE operation_id = ?", (operation_id,))

    def release_unsent(self, operation_id: str) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM reply_retries WHERE attempt_id = ?", (operation_id,))
            db.execute(
                "DELETE FROM reply_attempts WHERE operation_id = ? AND message_id IS NULL",
                (operation_id,),
            )


class SyntheticTelegram:
    def __init__(self, *, fl_fixture: bool = False):
        self.fl_fixture = fl_fixture
        self.deliveries: list[Reply] = []
        self.attempted = False

    def send_reply(self, reply: Reply) -> int:
        if reply not in (FIXTURE_APPROVAL, _FIXTURE_APPROVAL_RU):
            raise PermissionError
        if self.attempted:
            if self.deliveries == [reply]:
                return 14
            raise TimeoutError

        self.attempted = True
        self.deliveries.append(reply)
        # The backend accepted the reply but its acknowledgement was lost.
        raise TimeoutError

    async def read(self, scope: Status) -> list[Message]:
        if self.fl_fixture and scope.chat_id == 303:
            return [
                Message(id=message_id, date=datetime(2026, 1, 8, tzinfo=UTC),
                        outgoing=False, text="New order for automating a register.",
                        links=("https://www.fl.ru/projects/?project_id=4826137",))
                for message_id in (10, 11)
                if scope.first_id <= message_id <= scope.last_id
            ]
        return [
            Message(id=message_id, date=datetime(2026, 1, 8, 10, message_id, tzinfo=UTC),
                    outgoing=outgoing, text=text)
            for message_id, outgoing, text in FIXTURE.get(scope.chat_id, ())
            if scope.first_id <= message_id <= scope.last_id
        ]


class TelethonReader:
    def __init__(self, client: TelegramClient):
        self.client = client

    async def send_authorized_reply(
        self, scope: Status, reply: Reply, grant: AuthorizedReply | None, journal: ReplyJournal,
    ) -> int:
        if (
            grant is None or not grant.operation_id or reply != grant.reply
            or reply.chat_id != scope.chat_id
            or not scope.first_id <= reply.reply_to <= scope.last_id
        ):
            raise PermissionError

        reply.attachment.decode("utf-8")
        async with asyncio.timeout(15):
            account = await self.client.get_me()
        if account is None or account.id != grant.account_id:
            raise PermissionError

        first_attempt, attempt_id, message_id = journal.claim(grant)
        marker = media_submitted.set(False)
        try:
            async with asyncio.timeout(15):
                if first_attempt:
                    message = await self.client.send_file(
                        reply.chat_id, BytesIO(reply.attachment), caption=reply.text,
                        reply_to=reply.reply_to, parse_mode=None, force_document=True,
                        mime_type="text/plain",
                        attributes=[DocumentAttributeFilename(reply.filename)],
                    )
                    if message is not None and message.chat_id == reply.chat_id:
                        message_id = message.id
                        journal.record_acknowledgement(attempt_id, message_id)
                if message_id is not None and await self._verify_reply(reply, message_id):
                    journal.record_verification(attempt_id)
                    return message_id
        except TelegramRateLimited as exc:
            if first_attempt and not media_submitted.get():
                journal.release_unsent(attempt_id)
            else:
                raise TelegramRateLimited(f"{exc}; delivery_unconfirmed") from None
            raise
        except Exception:
            raise TimeoutError("delivery_unconfirmed") from None
        finally:
            media_submitted.reset(marker)
        raise TimeoutError("delivery_unconfirmed")

    async def _verify_reply(self, reply: Reply, message_id: int) -> bool:
        message = await self.client.get_messages(reply.chat_id, ids=message_id)
        if (
            message is None or message.id != message_id or message.chat_id != reply.chat_id
            or not message.out or message.reply_to_msg_id != reply.reply_to
            or message.message != reply.text or message.document is None
            or message.file.name != reply.filename or message.file.size != len(reply.attachment)
        ):
            return False
        return await self.client.download_media(message, file=bytes) == reply.attachment

    async def read(self, scope: Status) -> list[Message]:
        messages = []
        async with asyncio.timeout(15):
            async for item in self.client.iter_messages(
                scope.chat_id, limit=scope.last_id - scope.first_id + 1,
                min_id=scope.first_id - 1, max_id=scope.last_id + 1,
            ):
                if item.chat_id == scope.chat_id and scope.first_id <= item.id <= scope.last_id:
                    links = [
                        entity.url for entity in (getattr(item, "entities", None) or ())
                        if isinstance(entity, MessageEntityTextUrl)
                    ]
                    markup = getattr(item, "reply_markup", None)
                    if isinstance(markup, ReplyInlineMarkup):
                        links.extend(
                            button.type.url for row in markup.rows for button in row.buttons
                            if isinstance(button.type, InlineButtonTypeUrl)
                        )
                    messages.append(Message(id=item.id, date=item.date, outgoing=bool(item.out),
                                            text=(item.message or "")[:4096], links=tuple(links)))
        return sorted(messages, key=lambda message: message.id)


def private_session_path() -> Path:
    path = Path(os.environ["TG_SESSION_FILE"])
    if not path.is_absolute() or path.suffix != ".session" or path.is_symlink():
        raise ValueError("An existing private session file is required")
    info = path.stat()
    if (
        not path.is_file() or info.st_uid != os.getuid()
        or info.st_mode & 0o077 or info.st_nlink != 1
    ):
        raise ValueError("An existing private session file is required")
    return path


@asynccontextmanager
async def authorized_reader() -> AsyncIterator[TelethonReader]:
    path = private_session_path()
    logging.getLogger("telethon").disabled = True
    logging.getLogger("telethon").propagate = False
    with TelegramLimits.beside_session(path) as limits:
        limits.check()
        client = GuardedTelegramClient(
            path, int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"], limits=limits,
        )
        try:
            try:
                async with asyncio.timeout(15):
                    await client.connect()
                    if not await client.is_user_authorized():
                        raise TelegramConnectionUnavailable("telegram_session_requires_attention")
            except (OSError, EOFError):
                raise TelegramConnectionUnavailable("telegram_connection_unavailable") from None
            yield TelethonReader(client)
        finally:
            await client.disconnect()
