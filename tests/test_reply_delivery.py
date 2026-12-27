import json
import unittest
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import anyio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from mcp.shared.memory import create_connected_server_and_client_session

from telegram_account_mcp.contract import Status
from telegram_account_mcp.mcp_server import build_launch_server, build_server
from telegram_account_mcp.service import (
    FIXTURE_APPROVAL, AuthorizedReply, ReplyJournal, SyntheticTelegram, TelethonReader,
)
from telegram_account_mcp.telegram_limits import TelegramRateLimited, media_submitted

from test_reply_scope import ARGS, COMMAND

PACKAGE = {
    "chat_id": 101,
    "reply_to": 12,
    "text": "2:00 PM works for me.",
    "filename": "meeting.txt",
    "attachment_text": "Meeting at 14:00",
}

SCOPE = Status(chat_id=101, first_id=11, last_id=12)
GRANT = AuthorizedReply("fixture-operation", 42, FIXTURE_APPROVAL)


class TelegramTransport:
    def __init__(self):
        self.writes = []
        self.reads = []
        self.acknowledge = True
        self.readable = True
        self.account_id = 42
        self.contents = b"Meeting at 14:00"

    async def get_me(self):
        return SimpleNamespace(id=self.account_id)

    async def send_file(self, peer, stream, *, attributes, **options):
        self.writes.append((peer, stream.read(), attributes[0].file_name, options))
        if not self.acknowledge:
            raise TimeoutError
        return SimpleNamespace(chat_id=101, id=14)

    async def get_messages(self, peer, *, ids):
        self.reads.append((peer, ids))
        if self.readable:
            return SimpleNamespace(
                id=14, chat_id=101, out=True, reply_to_msg_id=12,
                message=PACKAGE["text"], document=object(),
                file=SimpleNamespace(name="meeting.txt", size=len(self.contents)),
            )

    async def download_media(self, message, *, file):
        assert file is bytes
        return self.contents


class StageTwoTest(unittest.IsolatedAsyncioTestCase):
    async def test_rate_denial_only_releases_attempt_before_media_submission(self):
        class RateLimitedTransport(TelegramTransport):
            async def send_file(self, *args, **kwargs):
                if self.denied:
                    if self.submitted:
                        media_submitted.set(True)
                    raise TelegramRateLimited("telegram_rate_limited retry_after=1")
                return await super().send_file(*args, **kwargs)

        for submitted in (False, True):
            with self.subTest(submitted=submitted), TemporaryDirectory() as directory:
                transport = RateLimitedTransport()
                transport.denied = True
                transport.submitted = submitted
                reader = TelethonReader(transport)
                path = Path(directory) / "replies.db"
                with self.assertRaisesRegex(TelegramRateLimited, "retry_after=1"):
                    await reader.send_authorized_reply(SCOPE, GRANT.reply, GRANT, ReplyJournal(path))
                transport.denied = False
                if submitted:
                    with self.assertRaisesRegex(TimeoutError, "delivery_unconfirmed"):
                        await reader.send_authorized_reply(SCOPE, GRANT.reply, GRANT, ReplyJournal(path))
                    self.assertEqual(transport.writes, [])
                else:
                    self.assertEqual(
                        await reader.send_authorized_reply(SCOPE, GRANT.reply, GRANT, ReplyJournal(path)),
                        14,
                    )
                    self.assertEqual(len(transport.writes), 1)

    async def test_launch_binds_latest_active_owner_command_and_recovers(self):
        transport = TelegramTransport()
        command = (
            'Отправь ответ на сообщение 12 в чат 101 с текстом "2:00 PM works for me." '
            'и файлом "meeting.txt" с содержимым "Meeting at 14:00".'
        )
        english_command = (
            'Send a reply to message 12 in chat 101 with text "2:00 PM works for me." '
            'and file "meeting.txt" containing "Meeting at 14:00".'
        )
        thread = {"threadId": "thread", "projectId": "project", "activeRunId": "run"}
        item = {
            "itemId": "item", "sourceThreadId": "thread", "runId": "run", "position": 3,
            "type": "user_message", "createdBy": "user", "creationSource": "web",
            "status": "completed", "text": command, "textTruncated": False,
        }
        old = item | {"position": 1, "itemId": "old", "runId": "old-run"}
        read = AsyncMock(return_value={"thread": thread, "items": [old, item]})

        @asynccontextmanager
        async def fake_reader():
            yield TelethonReader(transport)

        async def call(server, package=PACKAGE):
            async with create_connected_server_and_client_session(server._mcp_server) as session:
                return await session.call_tool("telegram_send_reply", package)

        with (
            TemporaryDirectory() as directory,
            patch("telegram_account_mcp.mcp_server.authorized_reader", fake_reader),
            patch("telegram_account_mcp.t3_source.T3CommandSource._read", read),
        ):
            root = Path(directory).resolve()
            config = root / "source.json"
            config.write_text(json.dumps({
                "url": "http://127.0.0.1:3773/mcp", "token": "synthetic",
                "thread_id": "thread", "project_id": "project",
            }))
            config.chmod(0o600)
            launch = dict(t3_config=config, account_id=42, journal_path=root / "journal.db")
            partial = await call(build_launch_server(SCOPE, False, t3_config=config))
            self.assertTrue(partial.isError)
            read.assert_not_awaited()

            server = build_launch_server(SCOPE, False, **launch)
            for key, value in (
                ("chat_id", 202), ("reply_to", 11), ("text", "A different reply"),
                ("filename", "other.txt"), ("attachment_text", "Other"),
            ):
                self.assertTrue((await call(server, PACKAGE | {key: value})).isError)

            for items in (
                [old], [item | {"text": f"«{command}»"}],
                [item | {"text": f"Не выполняй: {command}"}],
                [item | {"textTruncated": True}],
                [item | {"position": 4, "createdBy": "agent", "creationSource": "mcp"}, item],
            ):
                read.return_value = {"thread": thread, "items": items}
                self.assertTrue((await call(server)).isError)
            read.return_value = {"thread": thread | {"activeRunId": None}, "items": [item]}
            self.assertTrue((await call(server)).isError)
            self.assertEqual(transport.writes, [])

            transport.readable = False
            read.return_value = {"thread": thread, "items": [old, item]}
            uncertain = await call(build_launch_server(SCOPE, False, **launch))
            self.assertTrue(uncertain.isError)
            self.assertIn("delivery_unconfirmed", uncertain.content[0].text)

            transport.readable = True
            read.return_value = {
                "thread": thread | {"activeRunId": "retry-run"},
                "items": [item | {"runId": "retry-run", "itemId": "retry-item", "text": english_command}],
            }
            for _ in range(2):
                receipt = await call(build_launch_server(SCOPE, False, **launch))
                self.assertEqual(receipt.structuredContent, {
                    "chat_id": 101, "message_id": 14, "reply_to": 12,
                })
            self.assertEqual(len(transport.writes), 1)
            self.assertEqual(transport.reads, [(101, 14)] * 3)
            read.assert_awaited_with(limit=20, view="messages")

            transport.acknowledge = False
            for run_id in ("lost-ack-run", "lost-ack-retry-run"):
                read.return_value = {
                    "thread": thread | {"activeRunId": run_id},
                    "items": [item | {"runId": run_id, "itemId": run_id + "-item"}],
                }
                result = await call(build_launch_server(SCOPE, False, **launch))
                self.assertTrue(result.isError)
                self.assertIn("delivery_unconfirmed", result.content[0].text)
            self.assertEqual(len(transport.writes), 2)

    async def test_live_mcp_entry_has_no_trusted_grant(self):
        class UnavailableTransport:
            def __getattr__(self, name):
                raise AssertionError(name)

        server = build_server(SCOPE, TelethonReader(UnavailableTransport()))
        async with create_connected_server_and_client_session(server._mcp_server) as session:
            for extra in ({}, {"approved": True, "operation_id": GRANT.operation_id}):
                result = await session.call_tool("telegram_send_reply", PACKAGE | extra)
                self.assertTrue(result.isError)
                self.assertIn("trusted_owner_approval_unavailable", result.content[0].text)

    async def test_mcp_routes_only_server_supplied_instruction_to_telegram(self):
        transport = TelegramTransport()
        instruction = None

        async def owner_instruction(_reply):
            return instruction

        with TemporaryDirectory() as directory:
            path = Path(directory) / "replies.db"
            server = build_server(
                SCOPE, TelethonReader(transport), owner_instruction=owner_instruction,
                journal=ReplyJournal(path),
            )
            async with create_connected_server_and_client_session(server._mcp_server) as session:
                denied = await session.call_tool("telegram_send_reply", PACKAGE)
                self.assertTrue(denied.isError)
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)
                self.assertFalse(path.exists())

                instruction = GRANT
                changed = PACKAGE | {"attachment_text": "Changed"}
                denied = await session.call_tool("telegram_send_reply", changed)
                self.assertTrue(denied.isError)
                self.assertIn("reply_package_not_approved", denied.content[0].text)
                self.assertFalse(path.exists())

                for _ in range(2):
                    delivered = await session.call_tool("telegram_send_reply", PACKAGE)
                    self.assertFalse(delivered.isError)
                    self.assertEqual(delivered.structuredContent, {
                        "chat_id": 101, "message_id": 14, "reply_to": 12,
                    })

                instruction = replace(GRANT, reply=replace(GRANT.reply, attachment=b"Changed"))
                denied = await session.call_tool("telegram_send_reply", changed)
                self.assertTrue(denied.isError)
                self.assertIn("reply_package_not_approved", denied.content[0].text)
                self.assertEqual(transport.reads, [(101, 14)] * 2)
                self.assertEqual(len(transport.writes), 1)

    async def test_exact_transport_and_recovery_after_restart(self):
        transport = TelegramTransport()
        transport.readable = False
        with TemporaryDirectory() as directory:
            path = Path(directory) / "replies.db"
            adapter = TelethonReader(transport)
            for grant, reply in (
                (None, GRANT.reply),
                (GRANT, replace(GRANT.reply, attachment=b"other")),
                (GRANT, replace(GRANT.reply, text="other")),
                (GRANT, replace(GRANT.reply, filename="other.txt")),
                (GRANT, replace(GRANT.reply, reply_to=11)),
                (GRANT, replace(GRANT.reply, chat_id=202)),
                (replace(GRANT, account_id=43), GRANT.reply),
            ):
                with self.assertRaises(PermissionError):
                    await adapter.send_authorized_reply(SCOPE, reply, grant, ReplyJournal(path))
            self.assertFalse(path.exists())
            with self.assertRaisesRegex(TimeoutError, "delivery_unconfirmed"):
                await adapter.send_authorized_reply(SCOPE, GRANT.reply, GRANT, ReplyJournal(path))

            transport.readable = True
            restarted = TelethonReader(transport)
            transport.contents = b"Meeting at 15:00"
            with self.assertRaisesRegex(TimeoutError, "delivery_unconfirmed"):
                await restarted.send_authorized_reply(SCOPE, GRANT.reply, GRANT, ReplyJournal(path))
            transport.contents = GRANT.reply.attachment
            self.assertEqual(
                await restarted.send_authorized_reply(SCOPE, GRANT.reply, GRANT, ReplyJournal(path)),
                14,
            )
            self.assertEqual(transport.reads, [(101, 14)] * 3)
            self.assertEqual(transport.writes, [(101, b"Meeting at 14:00", "meeting.txt", {
                "caption": PACKAGE["text"], "reply_to": 12, "parse_mode": None,
                "force_document": True, "mime_type": "text/plain",
            })])
            for content in (GRANT.reply.attachment, GRANT.reply.text.encode(), b"meeting.txt"):
                self.assertNotIn(content, path.read_bytes())

    async def test_lost_acknowledgement_stays_uncertain_after_restart(self):
        transport = TelegramTransport()
        transport.acknowledge = False
        with TemporaryDirectory() as directory:
            path = Path(directory) / "replies.db"
            for _ in range(2):
                with self.assertRaisesRegex(TimeoutError, "delivery_unconfirmed"):
                    await TelethonReader(transport).send_authorized_reply(
                        SCOPE, GRANT.reply, GRANT, ReplyJournal(path),
                    )
        self.assertEqual(len(transport.writes), 1)
        self.assertEqual(transport.reads, [])

    async def test_exact_package_and_recovery_over_stdio(self):
        params = StdioServerParameters(command=COMMAND, args=["--fixture", *ARGS])
        with anyio.fail_after(10):
            async with stdio_client(params) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    for field, replacement, reason in (
                        ("chat_id", 202, "chat_not_approved"),
                        ("reply_to", 11, "reply_package_not_approved"),
                        ("text", "3:00 PM works for me.", "reply_package_not_approved"),
                        ("filename", "another.txt", "reply_package_not_approved"),
                        ("attachment_text", "Meeting at 15:00", "reply_package_not_approved"),
                    ):
                        result = await session.call_tool(
                            "telegram_send_reply", PACKAGE | {field: replacement},
                        )
                        self.assertTrue(result.isError)
                        self.assertIn(reason, result.content[0].text)
                        print(field, reason)

                    first = await session.call_tool("telegram_send_reply", PACKAGE)
                    self.assertTrue(first.isError)
                    self.assertIn("delivery_unconfirmed", first.content[0].text)
                    print("delivery_unconfirmed")
                    for _ in range(2):
                        result = await session.call_tool("telegram_send_reply", PACKAGE)
                        self.assertFalse(result.isError)
                        self.assertEqual(result.structuredContent, {
                            "chat_id": 101, "reply_to": 12, "message_id": 14,
                        })
                        print("verified", result.structuredContent)

    def test_backend_records_one_delivery_and_refuses_unresolved_retry(self):
        backend = SyntheticTelegram()
        with self.assertRaises(TimeoutError):
            backend.send_reply(FIXTURE_APPROVAL)
        self.assertEqual(backend.send_reply(FIXTURE_APPROVAL), 14)
        self.assertEqual(backend.deliveries, [FIXTURE_APPROVAL])
        print("backend deliveries", len(backend.deliveries))

        backend.deliveries.clear()
        with self.assertRaises(TimeoutError):
            backend.send_reply(FIXTURE_APPROVAL)
        self.assertEqual(backend.deliveries, [])
