import asyncio
import os
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telethon import errors, functions, types
from telethon.network import MTProtoSender
from telethon.sessions import MemorySession, SQLiteSession

from telegram_account_mcp.service import authorized_reader
from telegram_account_mcp.telegram_limits import (
    GuardedTelegramClient, TelegramConnectionUnavailable, TelegramLimits, TelegramRateLimited, media_submitted,
)


class TelegramLimitsTest(unittest.IsolatedAsyncioTestCase):
    async def test_reconnect_does_not_retry_a_failed_transport(self):
        with closing(sqlite3.connect(":memory:")) as db:
            client = GuardedTelegramClient(MemorySession(), 1, "synthetic", limits=TelegramLimits(db))
            disconnected = asyncio.get_running_loop().create_future()
            disconnected.set_exception(ConnectionResetError())
            client._sender = SimpleNamespace(is_connected=lambda: False, disconnected=disconnected)
            client.connect = AsyncMock(side_effect=ConnectionRefusedError)

            for _ in range(2):
                with self.assertRaisesRegex(TelegramConnectionUnavailable, "telegram_connection_unavailable"):
                    await client.ensure_connected()
            client.connect.assert_awaited_once()

    async def test_reconnect_preserves_terminal_session_errors_and_cooldowns(self):
        for reason, limited in ((errors.AuthKeyNotFound(), False), (ConnectionResetError(), True)):
            with self.subTest(reason=type(reason).__name__), closing(sqlite3.connect(":memory:")) as db:
                client = GuardedTelegramClient(MemorySession(), 1, "synthetic", limits=TelegramLimits(db))
                disconnected = asyncio.get_running_loop().create_future()
                disconnected.set_exception(reason)
                self.addCleanup(disconnected.exception)
                client._sender = SimpleNamespace(is_connected=lambda: False, disconnected=disconnected)
                client.connect = AsyncMock()
                if limited:
                    db.execute("UPDATE limits SET blocked_until = -1")
                    with self.assertRaisesRegex(TelegramRateLimited, "telegram_rate_blocked"):
                        await client.ensure_connected()
                else:
                    with self.assertRaisesRegex(TelegramConnectionUnavailable, "telegram_session_requires_attention"):
                        await client.ensure_connected()
                client.connect.assert_not_awaited()

    async def test_cooldown_and_unknown_block_persist_across_instances(self):
        request = functions.help.GetConfigRequest()
        for error, delay in (
            (errors.FloodWaitError(request, 7), 7),
            (errors.SlowModeWaitError(request, 0), 1),
            (errors.PeerFloodError(request), None),
            (errors.FloodError(request, "UNKNOWN", 420), None),
        ):
            with self.subTest(error=type(error).__name__), TemporaryDirectory() as root:
                session = Path(root) / "test.session"
                clock = SimpleNamespace(now=100.0)
                clock.time = clock.monotonic = lambda: clock.now
                attempts = []

                async def send(request, ordered=False):
                    attempts.append(request)
                    if len(attempts) == 1:
                        raise error
                    return "ok"

                with patch("telegram_account_mcp.telegram_limits.time", clock):
                    with TelegramLimits.beside_session(session) as guard:
                        sender = guard.guard_sender(SimpleNamespace(send=send))
                        with self.assertRaises(TelegramRateLimited):
                            await sender.send(request)
                        with self.assertRaisesRegex(TelegramConnectionUnavailable, "telegram_session_busy"):
                            with TelegramLimits.beside_session(session):
                                self.fail("duplicate runtime acquired the session")
                    self.assertEqual(session.with_suffix(".limits.sqlite3").stat().st_mode & 0o777, 0o600)
                    with TelegramLimits.beside_session(session) as guard:
                        sender = guard.guard_sender(SimpleNamespace(send=send))
                        status = "telegram_rate_blocked" if delay is None else f"retry_after={delay}"
                        with self.assertRaisesRegex(TelegramRateLimited, status):
                            await sender.send(request)
                        self.assertEqual(len(attempts), 1)
                        clock.now += 100 if delay is None else delay
                        if delay is None:
                            with self.assertRaisesRegex(TelegramRateLimited, status):
                                await sender.send(request)
                        else:
                            self.assertEqual(await sender.send(request), "ok")

    async def test_factory_and_telethon_call_share_one_pacer(self):
        clock = SimpleNamespace(now=100.0)
        clock.time = clock.monotonic = lambda: clock.now
        sent = []
        pings = []

        async def sleep(delay):
            clock.now += delay

        def send(_sender, request, ordered=False):
            while hasattr(request, "query"):
                request = request.query
            result = asyncio.get_running_loop().create_future()
            if isinstance(request, functions.PingRequest):
                pings.append(request.ping_id)
            else:
                sent.append((clock.now, type(request).__name__))
            if isinstance(request, functions.auth.ExportAuthorizationRequest):
                result.set_result(types.auth.ExportedAuthorization(1, b"synthetic"))
            else:
                result.set_result(True)
            return result

        async def connect(client):
            await client._sender.send(functions.help.GetConfigRequest())

        async def no_op(_client):
            return True

        async def disconnect(client):
            client.session.close()

        async def fake_dc(_client, dc_id, cdn=False):
            return SimpleNamespace(ip_address="127.0.0.1", port=443, id=dc_id)

        async def connect_sender(_sender, _connection):
            return True

        with TemporaryDirectory() as root:
            path = Path(root) / "test.session"
            path.touch(mode=0o600)
            with (
                patch.dict(os.environ, {
                    "TG_SESSION_FILE": str(path), "TG_API_ID": "1", "TG_API_HASH": "synthetic",
                }),
                patch("telegram_account_mcp.telegram_limits.time", clock),
                patch("telegram_account_mcp.telegram_limits.asyncio.sleep", sleep),
                patch.object(MTProtoSender, "send", send),
                patch.object(MTProtoSender, "connect", connect_sender),
                patch.object(SQLiteSession, "clone", return_value=MemorySession()),
                patch("telegram_account_mcp.service.GuardedTelegramClient._get_dc", fake_dc),
                patch("telegram_account_mcp.service.GuardedTelegramClient.connect", connect),
                patch("telegram_account_mcp.service.GuardedTelegramClient.is_user_authorized", no_op),
                patch("telegram_account_mcp.service.GuardedTelegramClient.disconnect", disconnect),
            ):
                async with authorized_reader() as reader:
                    client = reader.client
                    client._sender._keepalive_ping(123)
                    borrowed = await client._create_exported_sender(2)
                    for request in (
                        functions.messages.GetMessagesRequest([1]),
                        functions.upload.SaveFilePartRequest(1, 0, b"a"),
                        functions.messages.SendMediaRequest(
                            types.InputPeerSelf(), types.InputMediaEmpty(), "caption", 1,
                        ),
                        functions.upload.GetFileRequest(
                            types.InputDocumentFileLocation(1, 2, b"", ""), 0, 4096,
                        ),
                    ):
                        await client(request)
                    await client._call(borrowed, functions.help.GetConfigRequest())
                    cdn = await client._get_cdn_client(SimpleNamespace(dc_id=3))
                    await cdn(functions.upload.GetCdnFileRequest(b"synthetic", 0, 4096))
        self.assertEqual(pings, [123])
        self.assertEqual(sent, list(zip(range(100, 109), (
            "GetConfigRequest", "ExportAuthorizationRequest", "ImportAuthorizationRequest",
            "GetMessagesRequest", "SaveFilePartRequest", "SendMediaRequest",
            "GetFileRequest", "GetConfigRequest", "GetCdnFileRequest",
        ))))

    async def test_explicit_rate_rejection_clears_current_media_submission(self):
        request = functions.messages.SendMediaRequest(
            types.InputPeerSelf(), types.InputMediaEmpty(), "caption", 1,
        )

        async def reject(request, ordered=False):
            self.assertTrue(media_submitted.get())
            raise errors.FloodWaitError(request, 10)

        for previous in (False, True):
            marker = media_submitted.set(previous)
            try:
                with TemporaryDirectory() as root:
                    with TelegramLimits.beside_session(Path(root) / "test.session") as guard:
                        sender = guard.guard_sender(SimpleNamespace(send=reject))
                        with self.assertRaisesRegex(TelegramRateLimited, "retry_after=10"):
                            await sender.send(request)
                    self.assertEqual(media_submitted.get(), previous)
            finally:
                media_submitted.reset(marker)
