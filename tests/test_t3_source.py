import json
import subprocess
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch

from mcp.types import CallToolResult, TextContent

from telegram_account_mcp.t3_source import OwnerCommand, SourceUnavailable, T3CommandSource

from test_reply_scope import COMMAND

URL = "http://127.0.0.1:3773/mcp"
ITEM = {
    "itemId": "item", "sourceThreadId": "thread", "type": "user_message",
    "createdBy": "user", "creationSource": "web", "text": "  Send the file. ",
    "textTruncated": False, "nextTextOffset": None,
}
THREAD = {"threadId": "thread", "projectId": "project"}


class T3SourceTest(unittest.IsolatedAsyncioTestCase):
    async def test_managed_launch_uses_its_t3_thread_and_returns_the_actual_project(self):
        source = T3CommandSource(URL, "fixture-token", "thread", "project")
        owner = ITEM | {"position": 1, "runId": "active", "status": "completed", "visibility": "local"}
        observed = THREAD | {"projectId": "another-project", "activeRunId": "active"}
        with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read:
            read.return_value = {"thread": observed, "items": [owner]}
            self.assertIsNone(await source.read_current_approval())
            scoped = source.for_managed_thread("thread")
            self.assertEqual(await scoped.read_current_approval(),
                             OwnerCommand("another-project", "thread", "item", owner["text"]))
            read.return_value = {"thread": observed, "items": [owner | {"creationSource": "mobile"}]}
            self.assertEqual(await scoped.read_current_approval(),
                             OwnerCommand("another-project", "thread", "item", owner["text"]))
            for changed in (
                {"thread": observed | {"threadId": "foreign"}, "items": [owner]},
                {"thread": observed | {"projectId": ""}, "items": [owner]},
                {"thread": observed, "items": [owner | {"sourceThreadId": "foreign"}]},
                {"thread": observed, "items": [owner | {"visibility": "inherited"}]},
            ):
                read.return_value = changed
                self.assertIsNone(await scoped.read_current_approval())

    async def test_managed_relay_reads_current_direct_owner_grant_in_verified_sender_thread(self):
        source = T3CommandSource(URL, "fixture-token", "executor", None)
        executor = {"threadId": "executor", "projectId": "executor-project", "activeRunId": "child-run"}
        origin = THREAD | {"activeRunId": "owner-run"}
        owner = ITEM | {"position": 1, "runId": "owner-run", "status": "completed", "visibility": "local"}
        relay = ITEM | {
            "sourceThreadId": "executor", "senderThreadId": "thread", "createdBy": "agent",
            "creationSource": "mcp", "text": "Исполни поручение Telegram item.",
            "visibility": "local", "position": 1, "runId": "child-run", "status": "completed",
        }

        async def read(thread, **selection):
            if thread.thread_id == "executor":
                return {"thread": executor, "items": [relay]}
            if thread.thread_id == "thread":
                return {"thread": origin, "items": [owner]}
            raise AssertionError(thread.thread_id)

        with patch.object(T3CommandSource, "_read", autospec=True, side_effect=read):
            self.assertEqual(await source.read_current_approval(),
                             OwnerCommand("project", "thread", "item", owner["text"]))

        with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read_tool:
            english_relay = relay | {"text": "Carry out Telegram instruction item."}
            read_tool.side_effect = [
                {"thread": executor, "items": [english_relay]}, {"thread": origin, "items": [owner]},
            ]
            self.assertEqual(await source.read_current_approval(),
                             OwnerCommand("project", "thread", "item", owner["text"]))
            read_tool.side_effect = None
            for changes in (
                {"senderThreadId": None}, {"creationSource": "web"}, {"visibility": "inherited"},
                {"runId": "previous"}, {"textTruncated": True}, {"sourceThreadId": "another"},
            ):
                read_tool.return_value = {"thread": executor, "items": [relay | changes]}
                self.assertIsNone(await source.read_current_approval())

            receiving = {"thread": executor, "items": [relay]}
            for replacement in (
                {"runId": "previous"}, {"itemId": "new-command"}, {"createdBy": "agent", "creationSource": "mcp"},
            ):
                read_tool.side_effect = [receiving, {"thread": origin, "items": [owner | replacement]}]
                self.assertIsNone(await source.read_current_approval())

    async def test_batch_confirmation_binds_a_visible_proposal_to_the_active_owner(self):
        source = T3CommandSource(URL, "fixture-token", "thread", "project")
        command = 'Выполни Telegram 800 {"action":"read_batch","operations":[{"action":"account"}]}'
        offer = {
            "itemId": "offer", "sourceThreadId": "thread", "type": "assistant_message",
            "createdBy": "agent", "creationSource": "provider", "visibility": "local",
            "status": "completed", "textTruncated": False, "nextTextOffset": None,
            "position": 1, "runId": "offer-run", "text": f"Пакет:\n```text\n{command}\n```",
        }
        acknowledgement = ITEM | {
            "itemId": "ack", "text": "Выполняю.", "position": 2, "runId": "ack-run",
        }
        reminder = offer | {
            "itemId": "reminder", "text": "Пришли подготовленную команду `read_batch`.",
            "position": 3, "runId": "ack-run",
        }
        owner = ITEM | {
            "itemId": "confirm", "text": "Ты показал эту команду. Я тебе её подтверждаю, выполняй.",
            "position": 4, "runId": "active", "status": "completed",
        }
        thread = THREAD | {"activeRunId": "active"}
        with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read:
            read.return_value = {"thread": thread, "items": [offer, acknowledgement, reminder, owner]}
            self.assertEqual(await source.read_current_command(), ("confirm", owner["text"]))
            self.assertEqual(await source.read_current_command(allow_batch_confirmation=True),
                             ("confirm", command))
            autonomous_confirmation = owner | {"text": "Подтверждаю. Дальше делай сам."}
            read.return_value = {"thread": thread, "items": [offer, autonomous_confirmation]}
            self.assertEqual(await source.read_current_command(allow_batch_confirmation=True),
                             ("confirm", command))
            writes = offer | {
                "text": f'```text\nВыполни Telegram 800 {{"action":"delete","chat_id":800}}\n```',
            }
            cases = (
                [offer, owner | {"text": "Я тебе её не подтверждаю."}],
                [offer, owner | {"text": "Я тебе её подтверждаю, но без аккаунта."}],
                [offer, owner | {"text": "Я тебе её подтверждаю?"}],
                [offer, owner | {"text": "Выполняю."}],
                [offer, owner | {"text": "Дальше делай сам."}],
                [offer, autonomous_confirmation | {"text": "Подтверждаю. Дальше делай сам, но без контактов."}],
                [offer, autonomous_confirmation | {"createdBy": "agent", "creationSource": "mcp"}],
                [offer | {"senderThreadId": "other"}, owner],
                [offer | {"visibility": "inherited"}, owner],
                [offer | {"textTruncated": True}, owner],
                [offer | {"text": offer["text"] + "\nЕщё можно выбрать другой вариант."}, owner],
                [offer | {"text": "````markdown\n" + offer["text"] + "\n````"}, owner],
                [offer, acknowledgement | {"text": "У меня другая задача."}, owner],
                [offer, reminder | {"text": "Покажу другой вариант."}, owner],
                [offer, reminder | {"text": "Обсудим другие параметры `read_batch`?"}, owner],
                [offer, owner | {"runId": "older"}],
                [offer, owner | {"createdBy": "agent", "creationSource": "mcp"}],
                [writes, owner],
                [writes, autonomous_confirmation],
            )
            for items in cases:
                with self.subTest(items=items):
                    read.return_value = {"thread": thread, "items": items}
                    result = await source.read_current_command(allow_batch_confirmation=True)
                    self.assertTrue(result is None or not result[1].startswith("Выполни Telegram "))

            continuation = ITEM | {
                "itemId": "resume", "createdBy": "agent", "creationSource": "mcp",
                "visibility": "local", "senderThreadId": "thread", "runId": "active",
                "status": "completed", "position": 5,
                "text": "Продолжи подтверждённое чтение Telegram с позиции 5 по поручению confirm.",
            }
            previous_owner = owner | {"runId": "previous", "visibility": "local"}
            read.return_value = {"thread": thread, "items": [offer, previous_owner, continuation]}
            self.assertIsNone(await source.read_current_command())
            self.assertIsNone(await source.read_current_command(allow_batch_confirmation=True))
            self.assertIsNone(await source.read_current_command(allow_batch_confirmation=True, batch_start_at=4))
            self.assertEqual(
                await source.read_current_command(allow_batch_confirmation=True, batch_start_at=5),
                ("confirm", command),
            )
            restart = continuation | {
                "text": "Продолжи подтверждённое чтение Telegram с позиции 0 по поручению confirm.",
            }
            read.return_value = {"thread": thread, "items": [offer, previous_owner, restart]}
            self.assertIsNone(await source.read_current_command(allow_batch_confirmation=True))
            autonomous_owner = autonomous_confirmation | {"runId": "previous", "visibility": "local"}
            read.return_value = {"thread": thread, "items": [offer, autonomous_owner, restart]}
            self.assertEqual(await source.read_current_command(allow_batch_confirmation=True), ("confirm", command))
            read.return_value = {"thread": thread, "items": [
                offer, autonomous_owner, owner | {"itemId": "revoked", "position": 5, "text": "Стоп."},
                restart | {"position": 6},
            ]}
            self.assertIsNone(await source.read_current_command(allow_batch_confirmation=True))
            read.return_value = {"thread": thread, "items": [
                offer, previous_owner, continuation | {"senderThreadId": "different-thread"},
            ]}
            self.assertIsNone(await source.read_current_command(allow_batch_confirmation=True, batch_start_at=5))
            read.return_value = {"thread": thread, "items": [
                offer, previous_owner, owner | {"itemId": "new-owner", "position": 5, "text": "Стоп."},
                continuation | {"position": 6},
            ]}
            self.assertIsNone(await source.read_current_command(allow_batch_confirmation=True, batch_start_at=5))

    async def test_owner_can_resume_an_approved_read_batch_after_restart(self):
        source = T3CommandSource(URL, "fixture-token", "thread", "project")
        operations = [
            {"action": "account"}, {"action": "sessions"}, {"action": "contacts"},
            {"action": "last_seen_privacy"}, {"action": "stories", "chat_id": 800},
            {"action": "calls", "limit": 1}, {"action": "stars_balance"},
        ]
        command = 'Выполни Telegram 800 ' + json.dumps({"action": "read_batch", "operations": operations})
        offer = {
            "itemId": "offer", "sourceThreadId": "thread", "type": "assistant_message",
            "createdBy": "agent", "creationSource": "provider", "visibility": "local",
            "status": "completed", "textTruncated": False, "position": 1,
            "text": f"```text\n{command}\n```",
        }
        approval = ITEM | {
            "itemId": "approve", "text": "Подтверждаю.", "position": 2, "runId": "prior",
            "visibility": "local", "status": "completed",
        }
        relay = ITEM | {
            "itemId": "resume", "createdBy": "agent", "creationSource": "mcp",
            "visibility": "local", "senderThreadId": "thread", "runId": "prior",
            "status": "completed", "position": 3,
            "text": "Продолжи подтверждённое чтение Telegram с позиции 5 по поручению approve.",
        }
        owner = approval | {
            "itemId": "restart", "runId": "active", "position": 4,
            "text": "Перезапустила. Продолжай с журнала звонков, первые пять не повторяй.",
        }
        thread = THREAD | {"activeRunId": "active"}
        current = {"thread": thread, "items": [owner]}
        history = {"thread": thread, "items": [offer, approval, relay]}

        with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read:
            read.side_effect = [current, history]
            self.assertEqual(await source.read_current_command(allow_batch_confirmation=True, batch_start_at=5),
                             ("restart", command))
            read.assert_awaited_with(beforePosition=4, limit=20, view="messages")

            english = command.replace("Выполни Telegram ", "Run Telegram ", 1)
            english_owner = owner | {"text": "Restarted. Continue with calls, skip the first 5 reads."}
            english_offer = offer | {"text": f"Read this batch.\n\n```telegram\n{english}\n```"}
            english_approval = approval | {"text": "I confirm."}
            english_relay = relay | {"text": "Continue the approved Telegram read at index 5 for instruction approve."}
            read.side_effect = [current | {"items": [english_owner]},
                                history | {"items": [english_offer, english_approval, english_relay]}]
            self.assertEqual(await source.read_current_command(allow_batch_confirmation=True, batch_start_at=5),
                             ("restart", english))

            queued = relay | {
                "itemId": "new-relay", "runId": "active", "position": 5,
                "text": "Продолжи подтверждённое чтение Telegram с позиции 5 по поручению restart.",
            }
            read.side_effect = [current | {"items": [owner | {"runId": "prior"}, queued]}, history]
            self.assertEqual(await source.read_current_command(allow_batch_confirmation=True, batch_start_at=5),
                             ("restart", command))

            invalid = (
                (current, history, True, 4),
                (current, history, True, 0),
                (current, history, False, 5),
                (current, history | {"items": [offer, approval]}, True, 5),
                (current, history | {"items": [offer, approval, relay | {"senderThreadId": "other"}]}, True, 5),
                (current, history | {"items": [offer, approval | {"text": "Стоп."}, relay]}, True, 5),
                (current | {"items": [owner | {"text": owner["text"].replace("журнала звонков", "account")}]},
                 history, True, 5),
                (current | {"items": [owner | {"visibility": "inherited"}]}, history, True, 5),
                (current, history | {"thread": thread | {"activeRunId": "later"}}, True, 5),
            )
            for present, prior, allow_batch, index in invalid:
                with self.subTest(current=present, history=prior, allow_batch=allow_batch, index=index):
                    read.side_effect = [present, prior]
                    result = await source.read_current_command(allow_batch_confirmation=allow_batch,
                                                               batch_start_at=index)
                    self.assertTrue(result is None or not result[1].startswith("Выполни Telegram "))

    async def test_exact_read_and_author_filters(self):
        source = T3CommandSource(URL, "fixture-token", "thread", "project")
        session = AsyncMock()
        payload = {"thread": THREAD, "items": [ITEM]}

        @asynccontextmanager
        async def transport(url, *, http_client):
            self.assertEqual(url, URL)
            self.assertEqual(http_client.headers["Authorization"], "Bearer fixture-token")
            self.assertFalse(http_client.follow_redirects)
            self.assertFalse(http_client.trust_env)
            yield None, None, None

        @asynccontextmanager
        async def session_context(*_streams):
            yield session

        with (
            patch("telegram_account_mcp.t3_source.streamable_http_client", transport),
            patch("telegram_account_mcp.t3_source.ClientSession", session_context),
        ):
            for result in (
                CallToolResult(content=[], structuredContent=payload),
                CallToolResult(content=[TextContent(type="text", text=json.dumps(payload))]),
            ):
                session.call_tool.return_value = result
                self.assertEqual(await source.read_command("item"), ITEM["text"])
            session.call_tool.assert_awaited_with("t3_thread_read", {
                "threadId": "thread", "itemId": "item", "limit": 1, "maxCharsPerItem": 20000,
            })

            rejected = [
                {"thread": THREAD | change, "items": [ITEM]}
                for change in ({"threadId": "wrong"}, {"projectId": "wrong"})
            ] + [
                {"thread": THREAD, "items": [ITEM | change]}
                for change in (
                    {"createdBy": "agent", "creationSource": "mcp"},
                    {"createdBy": "system", "creationSource": "server"},
                    {"creationSource": "mobile"}, {"itemId": "wrong"},
                    {"sourceThreadId": "wrong"}, {"type": "assistant_message"},
                    {"textTruncated": True}, {"nextTextOffset": 4}, {"text": " "},
                )
            ] + [
                {"thread": THREAD, "items": []}, {"thread": THREAD, "items": [ITEM, ITEM]},
            ]
            for candidate in rejected:
                session.call_tool.return_value = CallToolResult(
                    content=[], structuredContent=candidate,
                )
                self.assertIsNone(await source.read_command("item"))
            session.call_tool.return_value = CallToolResult(content=[], isError=True)
            with self.assertRaisesRegex(SourceUnavailable, "^t3_source_unavailable$"):
                await source.read_command("item")
            session.call_tool.side_effect = RuntimeError("fixture-token")
            with self.assertRaisesRegex(SourceUnavailable, "^t3_source_unavailable$"):
                await source.read_command("item")

    def test_diagnostic_fails_closed_without_telegram_or_secret_output(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "source.json"
            path.write_text(json.dumps({
                "url": "http://192.0.2.1:3773/mcp", "token": "fixture-token",
                "thread_id": "thread", "project_id": "project",
            }))
            path.chmod(0o600)
            result = subprocess.run(
                [COMMAND, "check-t3-source", "--config", str(path), "--item-id", "item"],
                capture_output=True, text=True, timeout=5,
            )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "t3_source_unavailable\n")
        self.assertEqual(result.stderr, "")
