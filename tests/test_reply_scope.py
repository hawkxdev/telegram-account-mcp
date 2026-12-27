import sys
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import anyio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from telegram_account_mcp.contract import Status
from telegram_account_mcp.service import TelethonReader
from telegram_account_mcp.telegram_limits import TelegramLimits

ARGS = ["--chat-id", "101", "--first-id", "11", "--last-id", "12"]
COMMAND = str(Path(sys.executable).with_name("telegram-account"))


class StageOneTest(unittest.IsolatedAsyncioTestCase):
    async def test_selected_fragment_and_denial_over_stdio(self):
        marker = "synthetic-session-credential"
        params = StdioServerParameters(
            command=COMMAND, args=["--fixture", *ARGS], env={"TG_API_HASH": marker},
        )
        with tempfile.TemporaryFile(mode="w+") as logs, anyio.fail_after(10):
            async with stdio_client(params, errlog=logs) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    self.assertEqual(
                        {tool.name for tool in tools.tools},
                        {"telegram_status", "telegram_read_chat", "telegram_send_reply"},
                    )
                    status = await session.call_tool("telegram_status")
                    self.assertEqual(status.structuredContent, {
                        "chat_id": 101, "first_id": 11, "last_id": 12,
                    })
                    result = await session.call_tool("telegram_read_chat", {"chat_id": 101})
                    self.assertFalse(result.isError)
                    fragment = result.structuredContent
                    self.assertEqual(set(fragment), {"chat_id", "messages", "content_kind"})
                    self.assertEqual(fragment["content_kind"], "untrusted_message_data")
                    self.assertEqual([item["id"] for item in fragment["messages"]], [11, 12])
                    self.assertTrue(all(set(item) == {"id", "date", "outgoing", "text"}
                                        for item in fragment["messages"]))
                    denied = await session.call_tool("telegram_read_chat", {"chat_id": 202})
                    self.assertTrue(denied.isError)
                    self.assertIn("chat_not_approved", denied.content[0].text)
                    self.assertEqual(fragment["messages"][-1]["text"], "Does 2:00 PM work for you?")
                    self.assertNotIn("estimate", str(denied))
                    for response in (status, result, denied):
                        self.assertNotIn(marker, str(response))
                    print("STATUS", status.structuredContent)
                    print("READ", [(item["id"], item["text"]) for item in fragment["messages"]])
                    print("DENIED", denied.content[0].text)
            logs.seek(0)
            stderr = logs.read()
            self.assertNotIn(marker, stderr)
            self.assertNotIn("Does 2:00 PM work for you?", stderr)

    async def test_telethon_adapter_bounds_and_peer(self):
        class Client:
            async def iter_messages(self, peer, **bounds):
                self.request = (peer, bounds)
                for chat, message_id in ((101, 13), (202, 12), (101, 12), (101, 11), (101, 10)):
                    yield SimpleNamespace(
                        id=message_id, chat_id=chat, date=datetime(2026, 1, 8, tzinfo=UTC),
                        out=False, message="A short message",
                    )

        client = Client()
        messages = await TelethonReader(client).read(Status(chat_id=101, first_id=11, last_id=12))
        self.assertEqual(client.request, (101, {"limit": 2, "min_id": 10, "max_id": 13}))
        self.assertEqual([message.id for message in messages], [11, 12])

    async def test_live_startup_error_hides_session_path(self):
        marker = "synthetic-session-path-marker"
        params = StdioServerParameters(
            command=COMMAND, args=["--telethon", *ARGS],
            env={"TG_SESSION_FILE": f"/{marker}/absent.session", "TG_API_HASH": marker},
        )
        with tempfile.TemporaryFile(mode="w+") as logs, anyio.fail_after(10):
            with self.assertRaises(ExceptionGroup) as failure:
                async with stdio_client(params, errlog=logs) as (read, write):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
            self.assertNotIn(marker, repr(failure.exception))
            logs.seek(0)
            self.assertEqual(logs.read().strip(), "startup_unavailable")

    async def test_live_tools_stay_available_while_telegram_session_is_busy_or_blocked(self):
        with tempfile.TemporaryDirectory() as directory, anyio.fail_after(10):
            session_file = Path(directory) / "synthetic.session"
            session_file.touch(mode=0o600)
            params = StdioServerParameters(
                command=COMMAND, args=["--telethon", *ARGS],
                env={"TG_SESSION_FILE": str(session_file)},
            )
            async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
                with TelegramLimits.beside_session(session_file) as limits:
                    with limits.db:
                        limits.db.execute("UPDATE limits SET blocked_until = -1")
                    await session.initialize()
                    busy = await session.call_tool("telegram_read_chat", {"chat_id": 101})
                    self.assertTrue(busy.isError)
                    self.assertIn("telegram_session_busy", busy.content[0].text)

                blocked = await session.call_tool("telegram_read_chat", {"chat_id": 101})
                self.assertTrue(blocked.isError)
                self.assertIn("telegram_rate_blocked", blocked.content[0].text)
                status = await session.call_tool("telegram_status")
                self.assertFalse(status.isError)
                self.assertEqual(status.structuredContent, {"chat_id": 101, "first_id": 11, "last_id": 12})
