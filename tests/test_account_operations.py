import asyncio
import json
import socket
import sqlite3
import tempfile
import unittest
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from mcp.shared.memory import create_connected_server_and_client_session
from telethon import errors as telegram_errors, functions as fn, types as tl, utils
from telethon.sessions import MemorySession
from telethon.tl.types import InlineButtonTypeUrl, KeyboardInlineButton, KeyboardInlineButtonRow

from telegram_account_mcp.account_backend import OperationRejected
from telegram_account_mcp.account_contract import (
    MAX_LOCAL_ATTACHMENT_BYTES, canonical_operation, command_matches, parse_operation,
)
from telegram_account_mcp.account_operations import AccountOperations, OperationJournal, _write_timeout
from telegram_account_mcp.cli import main
from telegram_account_mcp.contract import Status
from telegram_account_mcp.mcp_server import build_launch_server, build_server
from telegram_account_mcp.service import TelethonReader
from telegram_account_mcp.t3_source import OwnerCommand, T3CommandSource
from telegram_account_mcp.telegram_limits import GuardedTelegramClient, TelegramLimits, TelegramRateLimited

ACCOUNT = 800
CHAT = 101
DATE = datetime(2026, 1, 8, tzinfo=UTC)


def message(chat, message_id, text, **kwargs):
    return tl.Message(message_id, tl.PeerUser(chat), date=kwargs.pop("date", DATE),
                      message=text, **kwargs)


class OwnerSource:
    project_id = "fixture-project"
    thread_id = "fixture-thread"

    def __init__(self):
        self.current = None

    def approve(self, payload, item_id="command"):
        command = f"Выполни Telegram {ACCOUNT} {json.dumps(payload, ensure_ascii=False)}"
        self.current = OwnerCommand(self.project_id, self.thread_id, item_id, command)

    async def read_current_approval(self, *, allow_batch_confirmation=False, allow_operation_confirmation=False,
                                    batch_start_at=0):
        return self.current


class ClientFixture:
    def __init__(self):
        self.account_id = ACCOUNT
        self.messages = {
            (CHAT, 11): message(CHAT, 11, "I'll prepare the plan.", out=True),
            (CHAT, 12): message(CHAT, 12, "I'm waiting for the plan."),
            (202, 13): message(202, 13, "A different conversation."),
        }
        self.queue = {}
        self.lookups = []
        self.writes = []
        self.downloads = []
        self.files = {}
        self.handler = {}
        self.fail_confirmation = False
        self.fail_send = False

    async def get_me(self):
        return tl.User(self.account_id, first_name="Daniel")

    async def get_input_entity(self, chat_id):
        return tl.InputPeerUser(chat_id, 1)

    async def get_entity(self, peer):
        return tl.User(utils.get_peer_id(peer), access_hash=1, bot=True, username="calendar_helper",
                       first_name="Calendar")

    async def get_messages(self, peer, *, ids):
        self.lookups.append((utils.get_peer_id(peer), ids))
        if self.fail_confirmation:
            self.fail_confirmation = False
            raise TimeoutError
        return self.messages.get(self.lookups[-1])

    async def iter_messages(self, peer, *, limit, offset_id=0, min_id=0, reverse=False, **kwargs):
        if peer is None:
            yield message(CHAT, 22, "", action=tl.MessageActionPhoneCall(3, duration=30), out=True)
            return
        chat_id = utils.get_peer_id(peer)
        selected = sorted(
            (item for (chat, item_id), item in self.messages.items()
             if chat == chat_id and item_id > min_id and (not offset_id or item_id < offset_id)),
            key=lambda item: item.id, reverse=not reverse,
        )
        for item in selected[:limit]:
            yield item

    async def send_message(self, peer, text, *, schedule, reply_to, **kwargs):
        chat_id = utils.get_peer_id(peer)
        self.writes.append(("send", chat_id, text))
        item = message(chat_id, 30, text, date=schedule or DATE, out=True,
                       reply_to=tl.MessageReplyHeader(reply_to_msg_id=reply_to) if reply_to else None)
        target = self.messages if schedule is None else self.queue
        target[(chat_id, item.id)] = item
        if self.fail_send:
            raise TimeoutError
        return item

    async def forward_messages(self, peer, message_id, *, from_peer, schedule):
        origin = self.messages[(utils.get_peer_id(from_peer), message_id)]
        self.writes.append(("forward", utils.get_peer_id(from_peer), utils.get_peer_id(peer)))
        return await self.send_message(peer, origin.message, schedule=schedule, reply_to=None)

    async def edit_message(self, peer, message_id, text, **kwargs):
        chat_id = utils.get_peer_id(peer)
        self.writes.append(("edit", chat_id, message_id))
        self.messages[(chat_id, message_id)].message = text

    async def delete_messages(self, peer, ids, *, revoke):
        return await self([fn.messages.DeleteMessagesRequest(ids, revoke=revoke)])

    async def send_file(self, peer, media, **kwargs):
        chat_id = utils.get_peer_id(peer)
        if isinstance(media, tl.InputMediaPoll):
            self.writes.append(("poll", chat_id))
            item = message(chat_id, 40, "", out=True, media=tl.MessageMediaPoll(media.poll, tl.PollResults()))
        else:
            data = media.read()
            file = tl.Document(1, 2, b"", DATE, "text/plain", len(data), 1, kwargs["attributes"])
            item = message(chat_id, 40, kwargs["caption"], out=True, media=tl.MessageMediaDocument(document=file))
            self.files[item.id] = data
            self.writes.append(("send_file", chat_id))
        self.messages[(chat_id, item.id)] = item
        return item

    async def edit_folder(self, peer, *, folder):
        self.writes.append(("folder", utils.get_peer_id(peer), folder))

    async def download_media(self, item, *, file, thumb=None):
        self.downloads.append(item.id)
        return self.files.get(item.id, b"hello")

    async def __call__(self, request):
        if isinstance(request, list):
            raise ValueError("Batched Telegram RPCs are unavailable")
        custom = self.handler.get(type(request))
        if custom is not None:
            return custom(request)
        if isinstance(request, fn.messages.SearchRequest):
            if not isinstance(request.peer, tl.InputPeerEmpty) or not isinstance(
                request.filter, tl.InputMessagesFilterPhoneCalls,
            ):
                raise AssertionError("unexpected call history query")
            item = message(CHAT, 22, "", action=tl.MessageActionPhoneCall(3, duration=30), out=True)
            return tl.messages.Messages([item], [], [], [])
        if isinstance(request, fn.messages.DeleteMessagesRequest):
            self.writes.append(("delete", request.id, request.revoke))
            for key in tuple(self.messages):
                if key[1] in request.id:
                    del self.messages[key]
            return tl.messages.AffectedMessages(0, 0)
        if isinstance(request, fn.messages.GetScheduledMessagesRequest):
            return SimpleNamespace(messages=[
                self.queue[(utils.get_peer_id(request.peer), msg_id)] for msg_id in request.id
                if (utils.get_peer_id(request.peer), msg_id) in self.queue
            ])
        if isinstance(request, fn.messages.DeleteScheduledMessagesRequest):
            self.writes.append(("cancel", request.id))
            for msg_id in request.id:
                self.queue.pop((utils.get_peer_id(request.peer), msg_id))
            return True
        if isinstance(request, fn.messages.EditMessageRequest):
            self.writes.append(("reschedule", request.id))
            self.queue[(utils.get_peer_id(request.peer), request.id)].date = request.schedule_date
            return True
        if isinstance(request, fn.messages.GetScheduledHistoryRequest):
            return SimpleNamespace(messages=list(self.queue.values()))
        if isinstance(request, fn.messages.SendVoteRequest):
            self.writes.append(("vote", request.options))
            return True
        if isinstance(request, fn.messages.GetBotCallbackAnswerRequest):
            self.writes.append(("button", request.data))
            return SimpleNamespace(alert=False)
        raise AssertionError(type(request).__name__)


class AccountOperationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "operations.sqlite"
        self.client = ClientFixture()
        self.source = OwnerSource()

    def service(self):
        return AccountOperations(self.source, ACCOUNT, OperationJournal(self.path))

    def server(self):
        return build_server(Status(chat_id=CHAT, first_id=11, last_id=12),
                            TelethonReader(self.client), operations=self.service())

    async def invoke(self, payload, *, write=True, item_id="command"):
        self.source.approve(payload, item_id)
        service = self.service()
        operation = parse_operation(json.dumps(payload), write=write)
        func = service.write if write else service.read
        return await func(operation, self.client)

    async def observe(self, action, **fields):
        return await self.invoke({"action": action, **fields}, write=False)

    async def test_public_global_launcher_resolves_previous_text_target(self):
        configured = T3CommandSource("http://127.0.0.1:4200/mcp", "test", "configured", "project")
        thread = {"threadId": "thread", "projectId": "project", "activeRunId": "active"}
        owner = {
            "itemId": "explicit", "sourceThreadId": "thread", "runId": "active", "position": 1,
            "type": "user_message", "createdBy": "user", "creationSource": "web",
            "visibility": "local", "textTruncated": False, "status": "completed",
            "text": "Найди чат @project_alerts",
        }
        self.client.get_entity = AsyncMock(
            return_value=tl.User(CHAT, access_hash=1, bot=True, first_name="Project Alerts", username="project_alerts"),
        )
        dialog = tl.Dialog(tl.PeerUser(CHAT), 11, 11, 0, 0, 0, 0, 0, tl.PeerNotifySettings())
        self.client.handler[fn.messages.GetPeerDialogsRequest] = lambda _: SimpleNamespace(dialogs=[dialog])

        @asynccontextmanager
        async def reader():
            yield TelethonReader(self.client)

        with (
            patch.dict("os.environ", {"T3CODE_THREAD_ID": "thread"}),
            patch.object(T3CommandSource, "from_private_file", return_value=configured),
            patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read,
            patch("telegram_account_mcp.mcp_server.authorized_reader", new=reader),
        ):
            server = build_launch_server(
                Status(chat_id=CHAT, first_id=11, last_id=12), False,
                t3_config=Path("unused.json"), account_id=ACCOUNT, journal_path=self.path, global_catalog=True,
            )
            lookup = {"action": "resolve_chat", "username": "project_alerts"}
            read.return_value = {"thread": thread, "items": [owner]}
            async with create_connected_server_and_client_session(server) as session:
                explicit = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertFalse(explicit.isError, explicit.content)
                self.assertTrue(explicit.structuredContent["data"]["in_dialogs"])

                follow_up = owner | {"itemId": "follow-up", "position": 2, "text": "Найди тот чат"}
                earlier = owner | {"runId": "previous"}
                read.side_effect = lambda *, beforePosition=None, **_: {
                    "thread": thread, "items": [follow_up if beforePosition is None else earlier],
                }
                referenced = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertFalse(referenced.isError, referenced.content)
                self.assertEqual(referenced.structuredContent["data"], explicit.structuredContent["data"])

                changed = await session.call_tool("telegram_read", {"operation": lookup | {"username": "other_chat"}})
                self.assertIn("dialog_reference_unverified", changed.content[0].text)
                self.assertEqual(self.client.get_entity.await_count, 2)

    async def test_delegated_lookup_checks_attachment_identity_and_account_dialog(self):
        source = T3CommandSource("http://127.0.0.1:4200/mcp", "test", "thread", None)
        title = AsyncMock(return_value="Project Alerts")
        service = AccountOperations(
            source, ACCOUNT, OperationJournal(self.path), delegate_reads=True, image_title=title,
        )
        server = build_server(Status(chat_id=CHAT, first_id=11, last_id=12),
                              TelethonReader(self.client), operations=service)
        owner = {
            "itemId": "owner", "sourceThreadId": "thread", "runId": "active", "position": 1,
            "type": "user_message", "createdBy": "user", "creationSource": "web",
            "visibility": "local", "textTruncated": False, "status": "completed",
            "text": "Готово $telegram-account-mcp\n\nНайди чат ![image.png](t3-context://v1/image/image_header)",
        }
        thread = {"threadId": "thread", "projectId": "project", "activeRunId": "active"}
        dialogs = [tl.Dialog(tl.PeerUser(CHAT), 11, 11, 0, 0, 0, 0, 0, tl.PeerNotifySettings())]
        requests = []

        def peer_dialog(request):
            requests.append(request)
            return SimpleNamespace(dialogs=dialogs)

        main = tl.User(CHAT, access_hash=1, bot=True, first_name="Project Alerts", username="project_alerts")
        other = tl.User(202, access_hash=1, bot=True, first_name="Other Chat", username="other_chat")
        self.client.get_entity = AsyncMock(side_effect=lambda peer: (main if peer == "@project_alerts" else other))
        self.client.handler[fn.messages.GetPeerDialogsRequest] = peer_dialog
        lookup = {"action": "resolve_chat", "username": "project_alerts"}
        with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read:
            read.return_value = {"thread": thread, "items": [owner]}
            async with create_connected_server_and_client_session(server) as session:
                result = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertFalse(result.isError, result.content)
                self.assertEqual(result.structuredContent["data"]["id"], CHAT)
                self.assertTrue(result.structuredContent["data"]["in_dialogs"])
                self.assertEqual(result.structuredContent["data"]["telegram_link"], "https://t.me/project_alerts")
                self.assertEqual(title.await_args.args[1], "image_header")
                self.assertEqual(requests[0].peers, [tl.InputDialogPeer(tl.InputPeerUser(CHAT, 1))])

                other_result = await session.call_tool("telegram_read", {"operation": lookup | {"username": "other_chat"}})
                self.assertIn("dialog_reference_unverified", other_result.content[0].text)
                denied = await session.call_tool("telegram_read", {"operation": {"action": "history", "chat_id": CHAT}})
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)
                send = {"action": "send", "chat_id": CHAT, "text": "This was never approved."}
                denied = await session.call_tool("telegram_apply", {"operation": send})
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)
                self.assertEqual(self.client.writes, [])
                self.assertEqual(len(requests), 1)

                read.return_value = {"thread": thread, "items": [owner | {"creationSource": "mcp"}]}
                denied = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)
                self.assertEqual(len(requests), 1)

                read.return_value = {"thread": thread, "items": [owner]}
                dialogs.clear()
                absent = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertIn("dialog_not_found_in_account", absent.content[0].text)
                self.assertEqual(len(requests), 2)

                title.return_value = None
                denied = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertIn("dialog_reference_unverified", denied.content[0].text)
                self.assertEqual(len(requests), 2)

                title.return_value = "Project Alerts"
                dialogs.append(tl.Dialog(tl.PeerUser(CHAT), 11, 11, 0, 0, 0, 0, 0, tl.PeerNotifySettings()))
                current = owner | {"text": "Найди тот чат", "position": 44, "itemId": "follow-up"}
                previous = owner | {"runId": "previous", "position": 8, "itemId": "original-photo"}
                comment = owner | {"runId": "intermediate", "position": 22, "text": "Я пишу обычным текстом."}

                def thread_page(*, beforePosition=None, **_):
                    if beforePosition is None:
                        return {"thread": thread, "items": [current]}
                    if beforePosition == 44:
                        return {"thread": thread, "items": [comment], "hasMore": True}
                    self.assertEqual(beforePosition, 22)
                    return {"thread": thread, "items": [previous], "hasMore": False}

                read.side_effect = thread_page
                result = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertFalse(result.isError, result.content)
                self.assertTrue(result.structuredContent["data"]["in_dialogs"])
                self.assertEqual(title.await_args.args[0].item_id, "original-photo")
                self.assertEqual(title.await_args.args[0].direct_run_id, "previous")
                self.assertEqual(len(requests), 3)

                trusted_previous = previous
                for change in ({"createdBy": "agent", "creationSource": "mcp"}, {"sourceThreadId": "foreign"}):
                    previous = trusted_previous | change
                    denied = await session.call_tool("telegram_read", {"operation": lookup})
                    self.assertIn("dialog_reference_unverified", denied.content[0].text)
                self.assertEqual(len(requests), 3)

                previous = trusted_previous
                comment = comment | {"text": "Стоп. Не ищи этот чат."}
                denied = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertIn("dialog_reference_unverified", denied.content[0].text)
                self.assertEqual(len(requests), 3)

                comment = comment | {"text": "Найди чат @other_chat."}
                denied = await session.call_tool("telegram_read", {"operation": lookup})
                self.assertIn("dialog_reference_unverified", denied.content[0].text)
                self.assertEqual(len(requests), 3)

    async def test_delegated_history_checks_target_limit_and_latest_request(self):
        source = T3CommandSource("http://127.0.0.1:4200/mcp", "test", "thread", None)
        service = AccountOperations(source, ACCOUNT, OperationJournal(self.path), delegate_reads=True)
        server = build_server(Status(chat_id=CHAT, first_id=11, last_id=12),
                              TelethonReader(self.client), operations=service)
        owner = {
            "itemId": "owner", "sourceThreadId": "thread", "runId": "active", "position": 1,
            "type": "user_message", "createdBy": "user", "creationSource": "web",
            "visibility": "local", "textTruncated": False, "status": "completed",
            "text": "Пожалуйста, покажи последние 1 сообщение из чата 101.",
        }
        thread = {"threadId": "thread", "projectId": "project", "activeRunId": "active"}
        history = {"action": "history", "chat_id": CHAT, "limit": 1}
        with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read:
            read.return_value = {"thread": thread, "items": [owner]}
            async with create_connected_server_and_client_session(server) as session:
                result = await session.call_tool("telegram_read", {"operation": history})
                self.assertFalse(result.isError, result.content)
                self.assertEqual(len(result.structuredContent["data"]["messages"]), 1)

                for op in (history | {"chat_id": 202}, history | {"limit": 2}):
                    denied = await session.call_tool("telegram_read", {"operation": op})
                    self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)

                read.return_value = {"thread": thread, "items": [owner | {"visibility": "inherited"}]}
                denied = await session.call_tool("telegram_read", {"operation": history})
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)

                read.side_effect = [
                    {"thread": thread, "items": [owner]},
                    {"thread": thread, "items": [owner, owner | {"itemId": "stop", "position": 2, "text": "Стоп."}]},
                ]
                denied = await session.call_tool("telegram_read", {"operation": history})
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)
                read.side_effect = None

                read.return_value = {"thread": thread, "items": [owner]}
                self.client.account_id = 17
                denied = await session.call_tool("telegram_read", {"operation": history})
                self.assertIn("trusted_owner_approval_unavailable", denied.content[0].text)

    async def test_mcp_rejects_missing_and_changed_authority_and_checks_account(self):
        payload = {"action": "history", "chat_id": 202, "limit": 1}
        args = {"operation": payload}
        async with create_connected_server_and_client_session(self.server()) as session:
            tools = {tool.name: tool.inputSchema for tool in (await session.list_tools()).tools}
            self.assertIn("history", json.dumps(tools["telegram_read"]))
            self.assertIn("pay_stars", json.dumps(tools["telegram_apply"]))
            result = await session.call_tool("telegram_read", args)
            self.assertTrue(result.isError)
            self.source.approve(payload)
            changed = await session.call_tool("telegram_read", {"operation": payload | {"chat_id": CHAT}})
            self.assertTrue(changed.isError)
            self.client.account_id = 801
            wrong_account = await session.call_tool("telegram_read", args)
            self.assertTrue(wrong_account.isError)
            self.client.account_id = ACCOUNT
            good = await session.call_tool("telegram_read", args)
            self.assertFalse(good.isError, good.content)
            self.assertEqual(good.structuredContent["data"]["messages"][0]["chat_id"], 202)
        self.assertEqual(self.client.writes, [])

    async def test_mcp_applies_exact_command_and_reuses_verified_attempt(self):
        payload = {"action": "send", "chat_id": CHAT, "text": "The report is ready."}
        self.source.approve(payload)
        global_server = build_server(Status(chat_id=CHAT, first_id=11, last_id=12),
                                     TelethonReader(self.client), operations=self.service(),
                                     global_catalog=True, selected_fragment=False)
        for server in (self.server(), global_server):
            async with create_connected_server_and_client_session(server) as session:
                result = await session.call_tool("telegram_apply", {"operation": payload})
                self.assertFalse(result.isError, result.content)
                self.assertEqual(result.structuredContent["state"], "verified")
                self.assertEqual(result.structuredContent["data"]["message_id"], 30)
        self.assertEqual(self.client.writes, [("send", CHAT, "The report is ready.")])

    async def test_mcp_binds_plain_owner_reply_to_one_visible_operation(self):
        source = T3CommandSource("http://127.0.0.1:3773/mcp", "fixture", "thread", None)
        scope = Status(chat_id=CHAT, first_id=11, last_id=12)
        service = AccountOperations(source, ACCOUNT, OperationJournal(self.path))
        server = build_server(scope, TelethonReader(self.client), operations=service,
                              global_catalog=True, selected_fragment=False)
        document = tl.Document(1, 2, b"", DATE, "text/plain", 5, 1,
                               [tl.DocumentAttributeFilename("meeting.txt")])
        self.client.messages[(CHAT, 51)] = message(CHAT, 51, "Meeting minutes", media=tl.MessageMediaDocument(
            document=document,
        ))
        attachment = {"action": "attachment", "chat_id": CHAT, "message_id": 51}
        send = {"action": "send", "chat_id": CHAT, "text": "The report is ready."}
        visible = {"sourceThreadId": "thread", "visibility": "local", "status": "completed",
                   "textTruncated": False, "nextTextOffset": None}
        offer = visible | {"type": "assistant_message", "createdBy": "agent", "creationSource": "provider",
                           "itemId": "offer", "runId": "offer-run", "position": 1}
        owner = visible | {"type": "user_message", "createdBy": "user", "creationSource": "web",
                           "itemId": "approval", "runId": "active", "position": 2}
        thread = {"threadId": "thread", "projectId": "project", "activeRunId": "active"}

        def proposal(payload, *, english=False):
            prefix = "Run Telegram" if english else "Выполни Telegram"
            command = f"{prefix} {ACCOUNT} {json.dumps(payload, ensure_ascii=False)}"
            return offer | {"text": f"Proposed operation.\n\n```telegram\n{command}\n```"}

        async with create_connected_server_and_client_session(server) as session:
            with patch.object(T3CommandSource, "_read", new_callable=AsyncMock) as read:
                approved = owner | {"text": "выполняй"}
                prepared = proposal(attachment)
                for items in (
                    [prepared, approved | {"text": "Не выполняй."}],
                    [prepared, approved | {"createdBy": "agent", "creationSource": "mcp"}],
                    [prepared, approved | {"visibility": "inherited"}],
                    [prepared | {"visibility": "inherited"}, approved],
                    [prepared | {"text": "```text\n" + prepared["text"] + "\n```"}, approved],
                    [prepared, approved, owner | {"position": 3, "text": "Стоп."}],
                ):
                    read.return_value = {"thread": thread, "items": items}
                    refused = await session.call_tool("telegram_read", {"operation": attachment})
                    self.assertTrue(refused.isError)
                approved = owner | {"text": "Proceed."}
                prepared = proposal(attachment, english=True)
                read.return_value = {"thread": thread, "items": [prepared, owner | {"text": "Do not proceed."}]}
                refused = await session.call_tool("telegram_read", {"operation": attachment})
                self.assertTrue(refused.isError)
                read.return_value = {"thread": thread, "items": [prepared, approved]}
                changed = await session.call_tool("telegram_read", {"operation": attachment | {"message_id": 52}})
                self.assertTrue(changed.isError)
                self.assertEqual(self.client.downloads, [])
                result = await session.call_tool("telegram_read", {"operation": attachment})
                self.assertFalse(result.isError, result.content)
                self.assertEqual(result.structuredContent["data"]["sha256"], sha256(b"hello").hexdigest())

                payment = {"action": "pay_stars", "chat_id": CHAT, "message_id": 51,
                           "recipient_id": 202, "stars": 1}
                payment_offer = proposal(payment, english=True)
                read.return_value = {"thread": thread, "items": [payment_offer, approved]}
                refused = await session.call_tool("telegram_apply", {"operation": payment})
                self.assertTrue(refused.isError)
                self.assertIn("trusted_owner_approval_unavailable", refused.content[0].text)
                read.return_value = {"thread": thread, "items": [
                    payment_offer, owner | {"text": "I confirm the payment."},
                ]}
                grant = await source.read_current_approval(allow_operation_confirmation=True)
                self.assertTrue(command_matches(grant.text, ACCOUNT, parse_operation(json.dumps(payment), write=True)))

                read.return_value = {"thread": thread, "items": [proposal(send), approved]}
                refused = await session.call_tool("telegram_apply", {"operation": send})
                self.assertTrue(refused.isError)
                self.assertEqual(self.client.writes, [])
                approved = owner | {"itemId": "send-approval", "text": "Да, отправляй."}
                read.return_value = {"thread": thread, "items": [proposal(send), approved]}
                changed = await session.call_tool("telegram_apply", {"operation": send | {"text": "A different message."}})
                self.assertTrue(changed.isError)
                for english, reply in ((False, "Да, отправляй."), (True, "Send it.")):
                    read.return_value = {"thread": thread, "items": [
                        proposal(send, english=english), approved | {"text": reply},
                    ]}
                    result = await session.call_tool("telegram_apply", {"operation": send})
                    self.assertFalse(result.isError, result.content)
                    self.assertEqual(result.structuredContent["state"], "verified")
        self.assertEqual(self.client.downloads, [51])
        self.assertEqual(self.client.writes, [("send", CHAT, "The report is ready.")])

    async def test_global_catalog_hides_selected_fragment_and_checks_authority_before_connect(self):
        scope = Status(chat_id=CHAT, first_id=11, last_id=12)
        server = build_server(scope, None, operations=self.service(),
                              global_catalog=True, selected_fragment=False)
        opens = []

        @asynccontextmanager
        async def reader():
            opens.append(True)
            yield TelethonReader(self.client)

        payload = {"action": "history", "chat_id": 202, "limit": 1}
        async with create_connected_server_and_client_session(server) as session:
            with patch("telegram_account_mcp.mcp_server.authorized_reader", reader):
                self.assertEqual({tool.name for tool in (await session.list_tools()).tools},
                                 {"telegram_status", "telegram_read", "telegram_apply"})
                status = await session.call_tool("telegram_status")
                self.assertEqual(status.structuredContent, {"status": "ready"})
                for tool in ("telegram_read", "telegram_apply"):
                    result = await session.call_tool(tool, {"operation": payload if tool == "telegram_read" else {
                        "action": "send", "chat_id": 202, "text": "Unconfirmed.",
                    }})
                    self.assertTrue(result.isError)
                    self.assertIn("trusted_owner_approval_unavailable", result.content[0].text)
                self.assertEqual(opens, [])
                self.source.approve(payload)
                result = await session.call_tool("telegram_read", {"operation": payload})
                self.assertFalse(result.isError, result.content)
                self.assertEqual(len(opens), 1)
                self.assertEqual(result.structuredContent["data"]["messages"][0]["chat_id"], 202)

    async def test_read_batch_binds_all_targets_and_pauses_between_reads(self):
        first = {"action": "notifications", "chat_id": CHAT}
        second = {"action": "notifications", "chat_id": 202}
        batch = {"action": "read_batch", "operations": [first, second]}
        self.source.approve(batch)
        calls = []

        def settings(request):
            calls.append((utils.get_peer_id(request.peer.peer), asyncio.get_running_loop().time()))
            return tl.PeerNotifySettings(mute_until=DATE, silent=False, show_previews=True)

        self.client.handler[fn.account.GetNotifySettingsRequest] = settings
        async with create_connected_server_and_client_session(self.server()) as session:
            changed = {"action": "read_batch", "operations": [first, second | {"chat_id": 203}]}
            result = await session.call_tool("telegram_read", {"operation": changed})
            self.assertTrue(result.isError)
            self.assertEqual(calls, [])
            result = await session.call_tool("telegram_read", {"operation": batch})
            self.assertFalse(result.isError, result.content)
            data = result.structuredContent["data"]
            self.assertEqual([row["state"] for row in data["results"]], ["observed", "observed"])
            self.assertEqual(data["skipped"], [])
        self.assertEqual([target for target, _ in calls], [CHAT, 202])
        self.assertGreaterEqual(calls[1][1] - calls[0][1], 1)

    async def test_project_catalog_checks_typed_authority_before_connect(self):
        scope = Status(chat_id=CHAT, first_id=11, last_id=12)
        server = build_server(scope, None, operations=self.service())
        async with create_connected_server_and_client_session(server) as session:
            with patch("telegram_account_mcp.mcp_server.authorized_reader") as reader:
                result = await session.call_tool("telegram_read", {"operation": {"action": "account"}})
                self.assertTrue(result.isError)
                self.assertIn("trusted_owner_approval_unavailable", result.content[0].text)
                reader.assert_not_called()

    async def test_read_batch_keeps_results_and_stops_on_rate_limit(self):
        calls = []

        def limited(request):
            calls.append(request)
            raise TelegramRateLimited("telegram_rate_limited retry_after=10")

        self.client.handler[fn.account.GetNotifySettingsRequest] = limited
        batch = {"action": "read_batch", "operations": [
            {"action": "account"}, {"action": "notifications", "chat_id": CHAT},
            {"action": "notifications", "chat_id": 202},
        ]}
        result = await self.invoke(batch, write=False)
        self.assertEqual(result.data["results"][0]["state"], "observed")
        self.assertEqual(result.data["results"][1]["error"], "telegram_rate_limited retry_after=10")
        self.assertEqual(result.data["skipped"], ["notifications"])
        self.assertEqual(len(calls), 1)

    async def test_batch_resumes_approved_suffix_and_continues_after_a_rejected_read(self):
        requests = []

        def rejected(request):
            requests.append(request)
            raise telegram_errors.InputFilterInvalidError(request)

        self.client.handler[fn.messages.SearchRequest] = rejected
        batch = {"action": "read_batch", "operations": [
            {"action": "notifications", "chat_id": CHAT},
            {"action": "calls", "limit": 1},
            {"action": "account"},
        ]}
        self.source.approve(batch)
        async with create_connected_server_and_client_session(self.server()) as session:
            outside = await session.call_tool("telegram_read", {"operation": batch, "start_at": 3})
            self.assertTrue(outside.isError)
            self.assertFalse(requests)
            result = await session.call_tool("telegram_read", {"operation": batch, "start_at": 1})
            self.assertFalse(result.isError, result.content)
            data = result.structuredContent["data"]
            self.assertEqual(data["start_at"], 1)
            self.assertEqual([row["action"] for row in data["results"]], ["calls", "account"])
            self.assertEqual(data["results"][0]["error"], "telegram_request_rejected")
            self.assertEqual(data["results"][1]["state"], "observed")
            self.assertEqual(data["skipped"], [])
        self.assertEqual(len(requests), 1)
        self.assertIsInstance(requests[0].peer, tl.InputPeerEmpty)
        self.assertIsInstance(requests[0].filter, tl.InputMessagesFilterPhoneCalls)

    def test_read_batch_rejects_writes_nested_batches_and_file_downloads(self):
        for action in (
            {"action": "send", "chat_id": CHAT, "text": "The plan."},
            {"action": "read_batch", "operations": [{"action": "account"}]},
            {"action": "attachment", "chat_id": CHAT, "message_id": 11},
        ):
            with self.subTest(action=action["action"]), self.assertRaises(ValueError):
                parse_operation(json.dumps({"action": "read_batch", "operations": [action]}), write=False)

    async def test_journal_reconciles_known_delivery_after_read_failure(self):
        payload = {"action": "send", "chat_id": CHAT, "text": "Here is the plan."}
        self.client.fail_confirmation = True
        first = await self.invoke(payload)
        self.assertEqual(first.state, "unconfirmed")
        second = await self.invoke(payload, item_id="retry")
        self.assertEqual(second.state, "verified")
        self.assertEqual(second.data["message_id"], 30)
        third = await self.invoke(payload, item_id="retry")
        self.assertEqual(third.state, "verified")
        self.assertEqual(len(self.client.writes), 1)

    async def test_journal_does_not_retry_lost_send_acknowledgement(self):
        self.client.fail_send = True
        payload = {"action": "send", "chat_id": CHAT, "text": "The estimate has been sent."}
        self.assertEqual((await self.invoke(payload)).state, "unconfirmed")
        self.assertEqual((await self.invoke(payload, item_id="retry")).state, "unconfirmed")
        self.assertEqual(len(self.client.writes), 1)
        self.assertNotIn("estimate".encode(), self.path.read_bytes())

    async def test_journal_rejects_a_payload_changed_under_an_existing_command_id(self):
        payload = {"action": "send", "chat_id": CHAT, "text": "The order is ready."}
        self.assertEqual((await self.invoke(payload)).state, "verified")
        with self.assertRaises(PermissionError):
            await self.invoke(payload | {"text": "A message from someone else."})
        self.assertEqual(self.client.writes, [("send", CHAT, "The order is ready.")])

    async def test_protected_attachment_is_rejected_before_download(self):
        file = tl.Document(1, 2, b"", DATE, "text/plain", 5, 1,
                           [tl.DocumentAttributeFilename("meeting.txt")])
        item = message(
            CHAT, 51, "Meeting minutes", media=tl.MessageMediaDocument(document=file), noforwards=True,
        )
        self.client.messages[(CHAT, 51)] = item
        with self.assertRaises(OperationRejected):
            await self.observe("attachment", chat_id=CHAT, message_id=51)
        self.assertEqual(self.client.downloads, [])
        item.noforwards = False
        allowed = await self.observe("attachment", chat_id=CHAT, message_id=51)
        self.assertEqual(allowed.data["content_base64"], "aGVsbG8=")
        self.assertEqual(self.client.downloads, [51])

    async def test_private_file_transfer_binds_bytes_and_never_overwrites(self):
        transfer = self.path.parent / "attachments"
        transfer.mkdir(mode=0o700)
        src = transfer / "meeting.txt"
        src.write_bytes(b"hello")
        src.chmod(0o600)
        send = {"action": "send", "chat_id": CHAT, "text": "Meeting file",
                "local_attachment": {"filename": src.name, "sha256": sha256(b"hello").hexdigest()}}
        src.write_bytes(b"new")
        with self.assertRaises(OperationRejected):
            await self.invoke(send, item_id="file")
        self.assertEqual(self.client.writes, [])
        src.write_bytes(b"hello")
        self.assertEqual((await self.invoke(send, item_id="file")).state, "verified")
        observed = await self.observe("message", chat_id=CHAT, message_id=40)
        save = {"action": "save_attachment", "chat_id": CHAT, "message_id": 40,
                "filename": src.name, "expected_sha256": observed.data["sha256"]}
        with self.assertRaises(OperationRejected):
            await self.invoke(save, item_id="save")
        self.assertEqual(src.read_bytes(), b"hello")
        saved = await self.invoke(save | {"filename": "received.txt"}, item_id="save")
        self.assertEqual(saved.state, "verified")
        self.assertEqual((transfer / "received.txt").read_bytes(), b"hello")
        self.assertEqual({path.name for path in transfer.iterdir()}, {"meeting.txt", "received.txt"})

    async def test_media_rate_limit_before_submission_allows_the_same_authorized_send(self):
        payload = {"action": "send", "chat_id": CHAT, "text": "Meeting file",
                   "attachment": {"filename": "meeting.txt", "content_base64": "aGVsbG8="}}
        send = self.client.send_file
        self.client.send_file = AsyncMock(side_effect=TelegramRateLimited("telegram_rate_limited retry_after=1"))
        with patch("telegram_account_mcp.account_backend.GuardedTelegramClient", ClientFixture):
            with self.assertRaises(TelegramRateLimited):
                await self.invoke(payload, item_id="attachment")
        self.assertEqual(self.client.writes, [])
        self.client.send_file = send
        result = await self.invoke(payload, item_id="attachment")
        self.assertEqual(result.state, "verified")
        self.assertEqual(self.client.writes, [("send_file", CHAT)])

    async def test_interrupted_upload_without_submission_does_not_reserve_the_attempt(self):
        send = self.client.send_file
        for failure in (TimeoutError, asyncio.CancelledError):
            with self.subTest(failure=failure):
                payload = {"action": "send", "chat_id": CHAT, "text": failure.__name__,
                           "attachment": {"filename": "meeting.txt", "content_base64": "aGVsbG8="}}
                self.client.send_file = AsyncMock(side_effect=failure())
                with patch("telegram_account_mcp.account_backend.GuardedTelegramClient", ClientFixture):
                    with self.assertRaises(failure):
                        await self.invoke(payload, item_id=failure.__name__)
                self.client.send_file = send
                result = await self.invoke(payload, item_id=failure.__name__)
                self.assertEqual(result.state, "verified")
        self.assertEqual(self.client.writes, [("send_file", CHAT), ("send_file", CHAT)])

    def test_file_deadline_covers_paced_upload_and_verification(self):
        part_bytes = utils.get_appropriated_part_size(MAX_LOCAL_ATTACHMENT_BYTES) * 1024
        transfers = 2 * ((MAX_LOCAL_ATTACHMENT_BYTES + part_bytes - 1) // part_bytes)
        payload = {"action": "send", "chat_id": CHAT, "text": "Meeting file",
                   "local_attachment": {"filename": "meeting.txt", "sha256": "b" * 64}}
        self.assertGreater(_write_timeout(parse_operation(json.dumps(payload), write=True)), transfers)
        self.assertLess(_write_timeout(parse_operation('{"action":"send","chat_id":101,"text":"Plan"}', write=True)),
                        transfers)

    async def test_rejects_changed_edit_delete_and_foreign_peer(self):
        info = await self.observe("message", chat_id=CHAT, message_id=11)
        with self.assertRaises(OperationRejected):
            await self.invoke({"action": "edit", "chat_id": CHAT, "message_id": 11,
                               "expected_text": "A message from someone else", "text": "A new plan"})
        self.client.messages[(CHAT, 11)] = self.client.messages[(202, 13)]
        with self.assertRaises(OperationRejected):
            await self.invoke({"action": "delete", "chat_id": CHAT, "message_id": 11,
                               "expected_sha256": info.data["sha256"], "for_everyone": True})
        self.assertEqual(self.client.writes, [])

    async def test_edits_forwards_and_deletes_bound_message(self):
        revision = {"action": "edit", "chat_id": CHAT, "message_id": 11,
                    "expected_text": "I'll prepare the plan.", "text": "The plan is ready."}
        self.assertEqual((await self.invoke(revision, item_id="edit")).state, "verified")
        info = await self.observe("message", chat_id=CHAT, message_id=11)
        forward = {"action": "forward", "chat_id": CHAT, "message_id": 11, "to_chat_id": 202,
                   "expected_sha256": info.data["sha256"]}
        self.assertEqual((await self.invoke(forward, item_id="forward")).state, "verified")
        self.assertEqual(self.client.messages[(202, 30)].message, "The plan is ready.")
        delete = {"action": "delete", "chat_id": CHAT, "message_id": 11,
                  "expected_sha256": info.data["sha256"], "for_everyone": False}
        self.assertEqual((await self.invoke(delete, item_id="delete")).state, "verified")
        self.assertNotIn((CHAT, 11), self.client.messages)
        self.assertEqual(self.client.writes[-1], ("delete", [11], False))

    async def test_delete_retry_requires_present_unchanged_message(self):
        info = await self.observe("message", chat_id=CHAT, message_id=11)
        payload = {"action": "delete", "chat_id": CHAT, "message_id": 11,
                   "expected_sha256": info.data["sha256"], "for_everyone": False}
        calls = []

        def lose_connection_before_deleting(request):
            calls.append(request.id)
            raise TimeoutError

        self.client.handler[fn.messages.DeleteMessagesRequest] = lose_connection_before_deleting
        self.assertEqual((await self.invoke(payload, item_id="delete")).state, "unconfirmed")
        self.assertEqual(calls, [[11]])
        self.client.messages[(CHAT, 11)].message = "The text changed."
        self.assertEqual((await self.invoke(payload, item_id="retry")).state, "unconfirmed")
        self.assertEqual(calls, [[11]])
        self.client.messages[(CHAT, 11)].message = "I'll prepare the plan."
        del self.client.handler[fn.messages.DeleteMessagesRequest]
        self.assertEqual((await self.invoke(payload, item_id="retry")).state, "verified")
        result = await self.invoke(payload, item_id="retry")
        self.assertEqual((result.state, result.data["message_id"]), ("verified", 11))
        self.assertEqual(self.client.writes, [("delete", [11], False)])

    async def test_delete_with_lost_acknowledgement_checks_absence_without_resending(self):
        info = await self.observe("message", chat_id=CHAT, message_id=11)
        payload = {"action": "delete", "chat_id": CHAT, "message_id": 11,
                   "expected_sha256": info.data["sha256"], "for_everyone": False}
        calls = []

        def delete_but_lose_acknowledgement(request):
            calls.append(request.id)
            del self.client.messages[(CHAT, 11)]
            raise TimeoutError

        self.client.handler[fn.messages.DeleteMessagesRequest] = delete_but_lose_acknowledgement
        self.assertEqual((await self.invoke(payload, item_id="delete")).state, "unconfirmed")
        self.assertEqual((await self.invoke(payload, item_id="retry")).state, "verified")
        self.assertEqual(calls, [[11]])

    async def test_channel_delete_requires_shared_scope_and_uses_channel_request(self):
        peer = tl.InputPeerChannel(404, 1)
        channel_id = utils.get_peer_id(peer)
        self.client.get_input_entity = AsyncMock(return_value=peer)
        self.client.messages[(channel_id, 11)] = tl.Message(
            11, tl.PeerChannel(404), date=DATE, message="Channel post", out=True,
        )
        exported = await self.observe("message", chat_id=channel_id, message_id=11)
        payload = {"action": "delete", "chat_id": channel_id, "message_id": 11,
                   "expected_sha256": exported.data["sha256"], "for_everyone": False}
        requests = []

        def delete_channel_message(request):
            requests.append((request.channel.channel_id, request.id))
            del self.client.messages[(channel_id, 11)]
            return tl.messages.AffectedMessages(0, 0)

        self.client.handler[fn.channels.DeleteMessagesRequest] = delete_channel_message
        with self.assertRaises(OperationRejected):
            await self.invoke(payload, item_id="scope")
        self.assertEqual(requests, [])
        confirmed = await self.invoke(payload | {"for_everyone": True}, item_id="shared")
        self.assertEqual(confirmed.state, "verified")
        self.assertEqual(requests, [(404, [11])])

    async def test_mcp_delete_recovery_through_guarded_telethon(self):
        user = tl.User(ACCOUNT, is_self=True, access_hash=1, first_name="Daniel")
        item = message(ACCOUNT, 11, "Meeting agenda.", out=True)
        original = item.message
        present = True
        requests = []

        async def send(request, ordered=False):
            nonlocal present
            while isinstance(request, (fn.InvokeWithoutUpdatesRequest, fn.InvokeWithLayerRequest)):
                request = request.query
            requests.append(type(request))
            if isinstance(request, fn.users.GetUsersRequest):
                return [user]
            if isinstance(request, fn.messages.GetMessagesRequest):
                self.assertEqual([part.id for part in request.id], [item.id])
                result = item if present else tl.MessageEmpty(item.id, peer_id=item.peer_id)
                return tl.messages.Messages([result], [], [], [user])
            if isinstance(request, fn.messages.DeleteMessagesRequest):
                self.assertEqual((request.id, request.revoke), ([item.id], False))
                self.assertTrue(present)
                self.assertEqual(item.message, original)
                present = False
                return tl.messages.AffectedMessages(1, 1)
            raise AssertionError(type(request).__name__)

        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        limits = TelegramLimits(db)
        client = GuardedTelegramClient(MemorySession(), 1, "fixture-only", limits=limits)
        connected = False
        disconnected = asyncio.get_running_loop().create_future()
        disconnected.set_exception(ConnectionResetError("fixture connection closed"))
        self.addCleanup(disconnected.exception)
        client._sender = limits.guard_sender(SimpleNamespace(
            send=send, is_connected=lambda: connected, disconnected=disconnected,
        ))

        async def reconnect():
            nonlocal connected
            connected = True

        client.connect = AsyncMock(side_effect=reconnect)

        @asynccontextmanager
        async def account_reader():
            yield TelethonReader(client)

        with (
            patch("telegram_account_mcp.mcp_server.T3CommandSource.from_private_file",
                  return_value=self.source),
            patch("telegram_account_mcp.mcp_server.authorized_reader", account_reader),
            patch.object(socket.socket, "connect", side_effect=AssertionError("Network disabled")),
            patch.object(socket.socket, "connect_ex", side_effect=AssertionError("Network disabled")),
        ):
            server = build_launch_server(
                Status(chat_id=ACCOUNT, first_id=item.id, last_id=item.id), False,
                t3_config=self.path.with_suffix(".json"), account_id=ACCOUNT, journal_path=self.path,
            )
            async with create_connected_server_and_client_session(server) as session:
                observation = {"action": "message", "chat_id": ACCOUNT, "message_id": item.id}
                denied = await session.call_tool("telegram_read", {"operation": observation})
                self.assertTrue(denied.isError)
                client.connect.assert_not_awaited()
                self.source.approve(observation, "read")
                result = await session.call_tool("telegram_read", {"operation": observation})
                self.assertFalse(result.isError, result.content)
                client.connect.assert_awaited_once()
                deletion = {"action": "delete", "chat_id": ACCOUNT, "message_id": item.id,
                            "expected_sha256": result.structuredContent["data"]["sha256"],
                            "for_everyone": False}
                operation = parse_operation(json.dumps(deletion), write=True)
                canonical = json.dumps((ACCOUNT, canonical_operation(operation)), ensure_ascii=False)
                journal = OperationJournal(self.path)
                journal.claim("prior-attempt", sha256(canonical.encode()).hexdigest())
                self.source.approve(deletion, "recovery")

                item.message = "The meeting time changed."
                blocked = await session.call_tool("telegram_apply", {"operation": deletion})
                self.assertFalse(blocked.isError, blocked.content)
                self.assertEqual(blocked.structuredContent["state"], "unconfirmed")
                self.assertNotIn(fn.messages.DeleteMessagesRequest, requests)

                item.message = original
                applied = await session.call_tool("telegram_apply", {"operation": deletion})
                self.assertFalse(applied.isError, applied.content)
                self.assertEqual(applied.structuredContent["state"], "verified")
                self.assertEqual(applied.structuredContent["data"]["message_id"], item.id)
                self.assertFalse(present)
                replay = await session.call_tool("telegram_apply", {"operation": deletion})
                self.assertEqual(applied.structuredContent, replay.structuredContent)
                self.assertEqual(requests.count(fn.messages.DeleteMessagesRequest), 1)
                client.connect.assert_awaited_once()

    async def test_schedule_observation_cancellation_and_past_time_refusal(self):
        when = datetime.now(UTC).replace(microsecond=0) + timedelta(hours=2)
        payload = {"action": "send", "chat_id": CHAT, "text": "I'll remind you about the meeting.",
                   "scheduled_at": when.isoformat()}
        result = await self.invoke(payload, item_id="scheduled")
        self.assertEqual(result.state, "verified")
        replay = await self.invoke(payload, item_id="scheduled")
        self.assertEqual(replay, result)
        self.assertEqual(len(self.client.writes), 1)
        observed = await self.observe("scheduled", chat_id=CHAT)
        queued, = observed.data["messages"]
        self.assertEqual(datetime.fromisoformat(queued["date"]), when)
        self.assertEqual(result.data["scheduled_sha256"], queued["sha256"])
        moved_to = when + timedelta(hours=1)
        reschedule = {"action": "reschedule", "chat_id": CHAT, "message_id": queued["id"],
                      "expected_sha256": result.data["scheduled_sha256"], "scheduled_at": moved_to.isoformat()}
        moved = await self.invoke(reschedule, item_id="reschedule")
        self.assertEqual(moved.state, "verified")
        current = await self.observe("scheduled", chat_id=CHAT)
        queued, = current.data["messages"]
        self.assertEqual(datetime.fromisoformat(queued["date"]), moved_to)
        self.assertEqual(moved.data["scheduled_sha256"], queued["sha256"])
        self.assertNotEqual(moved.data["scheduled_sha256"], result.data["scheduled_sha256"])
        cancel = {"action": "cancel_scheduled", "chat_id": CHAT, "message_id": queued["id"],
                  "expected_sha256": moved.data["scheduled_sha256"]}
        self.assertEqual((await self.invoke(cancel, item_id="cancel")).state, "verified")
        self.assertFalse(self.client.queue)
        with self.assertRaises(OperationRejected):
            await self.invoke(payload | {"scheduled_at": DATE.isoformat()}, item_id="stale")
        self.assertEqual(len(self.client.writes), 3)

    async def test_event_cursor_resumes_without_repeating_the_previous_page(self):
        async with create_connected_server_and_client_session(self.server()) as session:
            for after_id, next_after_id, has_more, message_ids in (
                (0, 11, True, [11]), (11, 12, False, [12]), (12, 12, False, []),
            ):
                operation = {"action": "events", "chat_id": CHAT, "after_id": after_id, "limit": 1}
                self.source.approve(operation)
                result = await session.call_tool("telegram_read", {"operation": operation})
                self.assertFalse(result.isError, result.content)
                page = result.structuredContent["data"]
                self.assertEqual((page["account_id"], page["chat_id"]), (ACCOUNT, CHAT))
                self.assertEqual([event["id"] for event in page["events"]], message_ids)
                self.assertEqual((page["next_after_id"], page["has_more"]), (next_after_id, has_more))

            self.client.account_id = ACCOUNT + 1
            result = await session.call_tool("telegram_read", {"operation": operation})
            self.assertTrue(result.isError)
            self.assertIn("trusted_owner_approval_unavailable", result.content[0].text)

    async def test_scheduled_forward_returns_the_queue_fingerprint(self):
        original = await self.observe("message", chat_id=CHAT, message_id=11)
        when = datetime.now(UTC).replace(microsecond=0) + timedelta(hours=1)
        payload = {"action": "forward", "chat_id": CHAT, "to_chat_id": 202, "message_id": 11,
                   "expected_sha256": original.data["sha256"], "scheduled_at": when.isoformat()}
        result = await self.invoke(payload, item_id="forward")
        self.assertEqual(result.state, "verified")
        observed = await self.observe("scheduled", chat_id=202)
        queued, = observed.data["messages"]
        self.assertEqual(result.data["scheduled_sha256"], queued["sha256"])
        self.assertEqual(await self.invoke(payload, item_id="forward"), result)

    async def test_service_message_keeps_history_and_event_cursor_readable(self):
        self.client.messages[(CHAT, 13)] = tl.MessageService(
            13, tl.PeerUser(CHAT), date=DATE, action=tl.MessageActionPinMessage(),
        )
        notice = message(
            CHAT, 14, "Delivery details", from_id=tl.PeerUser(305),
            entities=[tl.MessageEntityTextUrl(0, 16, "https://example.com/details")],
            reply_markup=tl.ReplyInlineMarkup([
                KeyboardInlineButtonRow([
                    KeyboardInlineButton("Open", InlineButtonTypeUrl("https://example.com/open")),
                ]),
            ]),
        )
        self.client.messages[(CHAT, 14)] = notice

        first = await self.observe("events", chat_id=CHAT, after_id=12, limit=1)
        self.assertEqual(first.data["next_after_id"], 13)
        self.assertTrue(first.data["has_more"])
        service, = first.data["events"]
        self.assertEqual((service["kind"], service["text"], service["links"]), ("service", "", []))

        second = await self.observe("events", chat_id=CHAT, after_id=13, limit=1)
        event, = second.data["events"]
        self.assertEqual((event["id"], event["sender_id"], event["kind"], event["outgoing"]), (14, 305, "message", False))
        self.assertEqual(event["text"], "Delivery details")
        self.assertEqual(event["links"], ["https://example.com/details", "https://example.com/open"])
        self.assertFalse(second.data["has_more"])

        batch = await self.observe("read_batch", operations=[
            {"action": "events", "chat_id": CHAT, "after_id": 12, "limit": 2},
        ])
        page = batch.data["results"][0]["data"]
        self.assertEqual((page["account_id"], page["chat_id"]), (ACCOUNT, CHAT))
        self.assertEqual(page["events"], [service, event])

        history = await self.observe("history", chat_id=CHAT, limit=2)
        self.assertEqual([item["id"] for item in history.data["messages"]], [14, 13])

    async def test_archive_poll_and_bot_callback(self):
        payload = {"action": "archive", "chat_id": CHAT}
        self.assertEqual((await self.invoke(payload, item_id="archive")).state, "acknowledged")
        poll = {"action": "create_poll", "chat_id": CHAT, "question": "When should we meet?",
                "options": ["Thursday", "Friday"]}
        self.assertEqual((await self.invoke(poll, item_id="poll")).state, "verified")
        data = (await self.observe("poll", chat_id=CHAT, message_id=40)).data
        vote = {"action": "vote_poll", "chat_id": CHAT, "message_id": 40,
                "poll_sha256": data["sha256"], "options": ["Friday"]}
        self.assertEqual((await self.invoke(vote, item_id="vote")).state, "acknowledged")
        self.assertEqual(self.client.writes[-1], ("vote", [b"\x01"]))
        button = tl.KeyboardInlineButton("Show the calendar", tl.InlineButtonTypeCallback(b"calendar"))
        msg = message(CHAT, 52, "Choose an action.", reply_markup=tl.ReplyInlineMarkup([
            tl.KeyboardButtonRow([button]),
        ]))
        self.client.messages[(CHAT, 52)] = msg
        digest = (await self.observe("bot_buttons", chat_id=CHAT, message_id=52)).data["buttons"][0]
        self.assertNotIn("data", digest)
        press = {"action": "press_bot_button", "chat_id": CHAT, "message_id": 52,
                 "row": 0, "column": 0, "button_sha256": digest["sha256"]}
        button.type.data = b"changed"
        with self.assertRaises(OperationRejected):
            await self.invoke(press, item_id="press")
        button.type.data = b"calendar"
        self.assertEqual((await self.invoke(press, item_id="press")).state, "acknowledged")
        self.assertEqual(self.client.writes[-1], ("button", b"calendar"))

    async def test_calls_stories_and_mini_app_return_bounded_projection(self):
        calls = await self.observe("calls")
        self.assertEqual(calls.data["calls"][0]["duration"], 30)
        story = tl.StoryItem(5, DATE, DATE + timedelta(days=1), tl.MessageMediaEmpty(), caption="From the exhibition")
        self.client.handler[fn.stories.GetStoriesByIDRequest] = lambda request: SimpleNamespace(stories=[story])
        result = await self.observe("story", chat_id=CHAT, story_id=5)
        self.assertEqual(result.data["caption"], "From the exhibition")
        self.client.handler[fn.messages.GetBotAppRequest] = lambda request: tl.messages.BotApp(
            tl.BotApp(4, 987654, "schedule", "Calendar", "Schedule", tl.PhotoEmpty(1), 0),
            inactive=True, request_write_access=True,
        )
        app = await self.observe("prepare_mini_app", bot_id=CHAT, short_name="schedule")
        self.assertEqual(app.data["telegram_link"], "https://t.me/calendar_helper/schedule")
        self.assertTrue(app.data["requires_open_confirmation"])
        self.assertTrue(app.data["requests_write_access"])
        self.assertNotIn("987654", app.model_dump_json())

    async def test_directory_topics_and_participants_keep_target_and_page_size(self):
        group = -1000000000202
        peer = tl.InputPeerChannel(202, 1)
        title = "Travel Club"
        entity = tl.Channel(202, title, tl.ChatPhotoEmpty(), DATE, access_hash=1)
        self.client.get_input_entity = AsyncMock(return_value=peer)
        self.client.get_entity = AsyncMock(return_value=entity)
        fetched = []

        async def dialogs(*, limit, folder):
            fetched.append(("dialogs", limit, folder))
            yield SimpleNamespace(id=group, name=title, unread_count=4)

        async def participants(resolved_peer, *, limit, search):
            fetched.append(("participants", utils.get_peer_id(resolved_peer), limit, search))
            yield tl.User(201, first_name="Anna")

        def topics(request):
            fetched.append(("topics", utils.get_peer_id(request.peer), request.limit, request.q))
            topic = tl.ForumTopic(
                id=4, date=DATE, peer=tl.PeerChannel(202), title="Routes", icon_color=0,
                top_message=7, read_inbox_max_id=6, read_outbox_max_id=6, unread_count=1,
                unread_mentions_count=0, unread_reactions_count=0, unread_poll_votes_count=0,
                from_id=tl.PeerUser(201), notify_settings=tl.PeerNotifySettings(),
            )
            return SimpleNamespace(topics=[topic])

        self.client.iter_dialogs = dialogs
        self.client.iter_participants = participants
        self.client.handler[fn.messages.GetForumTopicsRequest] = topics
        directory = await self.observe("dialogs", limit=2, folder=1)
        self.assertEqual(directory.data["dialogs"], [{"chat_id": group, "name": title, "unread": 4}])
        resolved = await self.observe("resolve_chat", username="travel_club")
        self.client.get_entity.assert_awaited_once_with("@travel_club")
        self.assertEqual(resolved.data["id"], group)
        self.assertEqual((await self.observe("chat", chat_id=group)).data["name"], title)
        self.assertEqual((await self.observe("topics", chat_id=group, limit=2, search="Route")).data,
                         {"topics": [{"id": 4, "title": "Routes"}]})
        members = await self.observe("participants", chat_id=group, limit=3, search="An")
        self.assertEqual([person["id"] for person in members.data["participants"]], [201])
        self.assertEqual(fetched, [("dialogs", 2, 1), ("topics", group, 2, "Route"),
                                   ("participants", group, 3, "An")])

    async def test_account_inventory_and_revocation_preserve_current_session_and_payment_scope(self):
        current = SimpleNamespace(hash=7, current=True, device_model="Work Mac", app_name="Telegram", date_active=DATE)
        other = SimpleNamespace(hash=9, current=False, device_model="Tablet", app_name="Telegram", date_active=DATE)
        sessions = {7: current, 9: other}
        revoked = []

        def revoke(request):
            revoked.append(request.hash)
            del sessions[request.hash]
            return True

        contact = tl.User(201, first_name="Anna", phone="0000000")
        stars = SimpleNamespace(balance=tl.StarsAmount(41, 500000000))
        subscription = SimpleNamespace(peer=tl.PeerUser(301), title="Club", until_date=DATE,
                                       pricing=SimpleNamespace(amount=9, period=2592000), canceled=False)
        self.client.handler.update({
            fn.contacts.GetContactsRequest: lambda request: SimpleNamespace(users=[contact]),
            fn.account.GetAuthorizationsRequest: lambda request: SimpleNamespace(authorizations=list(sessions.values())),
            fn.account.ResetAuthorizationRequest: revoke,
            fn.account.UpdateProfileRequest: lambda request: tl.User(ACCOUNT, first_name=request.first_name),
            fn.payments.GetStarsStatusRequest: lambda request: stars,
            fn.payments.GetStarsSubscriptionsRequest: lambda request: SimpleNamespace(
                subscriptions=[subscription], subscriptions_next_offset="more",
            ),
        })
        contacts = await self.observe("contacts")
        self.assertEqual(contacts.data["contacts"][0]["id"], 201)
        self.assertNotIn("phone", contacts.data["contacts"][0])
        self.assertEqual([item["session_id"] for item in (await self.observe("sessions")).data["sessions"]], [7, 9])
        with self.assertRaises(OperationRejected):
            await self.invoke({"action": "revoke_session", "session_id": 7}, item_id="current")
        self.assertEqual(revoked, [])
        self.assertEqual((await self.invoke({"action": "revoke_session", "session_id": 9}, item_id="old")).state, "verified")
        self.assertEqual(revoked, [9])
        self.assertEqual(set(sessions), {7})
        profile = await self.invoke({"action": "update_profile", "first_name": "Alex"}, item_id="profile")
        self.assertEqual((profile.state, profile.data["account_id"]), ("acknowledged", ACCOUNT))
        self.assertEqual((await self.observe("stars_balance")).data, {"stars": 41, "nanos": 500000000})
        observed = (await self.observe("stars_subscriptions")).data
        self.assertTrue(observed["truncated"])
        self.assertEqual([(item["recipient_id"], item["stars"]) for item in observed["subscriptions"]], [(301, 9)])

    async def test_story_list_and_attachment_respect_protected_media(self):
        body = b"story"
        document = tl.Document(16, 3, b"", DATE, "video/mp4", len(body), 1, [])
        protected = tl.StoryItem(4, DATE, DATE + timedelta(days=1),
                                 tl.MessageMediaDocument(document=document), noforwards=True)
        open_story = tl.StoryItem(5, DATE, DATE + timedelta(days=1), tl.MessageMediaDocument(document=document))
        self.client.handler[fn.stories.GetPeerStoriesRequest] = lambda request: SimpleNamespace(
            stories=SimpleNamespace(stories=[protected, open_story]),
        )
        self.client.handler[fn.stories.GetStoriesByIDRequest] = lambda request: SimpleNamespace(
            stories=[entry for entry in (protected, open_story) if entry.id in request.id],
        )
        self.client.download_media = AsyncMock(return_value=body)
        stories = await self.observe("stories", chat_id=CHAT)
        self.assertEqual([item["id"] for item in stories.data["stories"]], [4, 5])
        with self.assertRaises(OperationRejected):
            await self.observe("story_attachment", chat_id=CHAT, story_id=4)
        self.client.download_media.assert_not_awaited()
        attachment = await self.observe("story_attachment", chat_id=CHAT, story_id=5)
        self.assertEqual(attachment.data["content_base64"], "c3Rvcnk=")
        self.assertEqual(attachment.data["bytes"], len(body))
        self.assertEqual(attachment.data["sha256"], sha256(body).hexdigest())

    async def test_chat_settings_and_membership_issue_exact_requests(self):
        group = -1000000000202
        peer = tl.InputPeerChannel(202, 1)
        title = "Travel Club"
        entity = tl.Channel(202, "Club", tl.ChatPhotoEmpty(), DATE, access_hash=1)
        settings = tl.PeerNotifySettings(show_previews=True, silent=False)
        requests = []

        async def resolve(chat_id):
            return peer if chat_id == group else tl.InputPeerUser(chat_id, 1)

        def keep(request):
            requests.append(request)
            return True

        def rename(request):
            entity.title = request.title
            return keep(request)

        def change_notifications(request):
            settings.mute_until = request.settings.mute_until
            return keep(request)

        def read_notifications(request):
            self.assertEqual(request.peer.peer, peer)
            return settings

        self.client.get_input_entity = resolve
        self.client.get_entity = AsyncMock(return_value=entity)
        self.client.handler.update({
            fn.channels.JoinChannelRequest: keep, fn.channels.LeaveChannelRequest: keep,
            fn.channels.EditTitleRequest: rename, fn.account.UpdateNotifySettingsRequest: change_notifications,
            fn.account.GetNotifySettingsRequest: read_notifications,
            fn.contacts.BlockRequest: keep, fn.contacts.UnblockRequest: keep,
            fn.contacts.AddContactRequest: keep, fn.contacts.DeleteContactsRequest: keep,
        })
        cases = [
            ("join_channel", group, {}, fn.channels.JoinChannelRequest),
            ("rename_chat", group, {"title": title}, fn.channels.EditTitleRequest),
            ("set_notifications", group, {"mute_until": DATE.isoformat()}, fn.account.UpdateNotifySettingsRequest),
            ("leave_channel", group, {}, fn.channels.LeaveChannelRequest),
            ("block", CHAT, {}, fn.contacts.BlockRequest),
            ("unblock", CHAT, {}, fn.contacts.UnblockRequest),
            ("add_contact", CHAT, {"first_name": "Maya"}, fn.contacts.AddContactRequest),
            ("remove_contact", CHAT, {}, fn.contacts.DeleteContactsRequest),
        ]
        for action, chat, fields, request_type in cases:
            with self.subTest(action=action):
                result = await self.invoke({"action": action, "chat_id": chat} | fields, item_id=action)
                self.assertEqual(result.state, "verified" if action in {"rename_chat", "set_notifications"}
                                 else "acknowledged")
                self.assertIsInstance(requests[-1], request_type)
        self.assertEqual([x.channel.channel_id for x in requests[:2]], [202, 202])
        self.assertEqual((requests[1].title, requests[2].settings.mute_until, requests[3].channel.channel_id),
                         (title, DATE, 202))
        self.assertEqual((requests[4].id.user_id, requests[5].id.user_id), (CHAT, CHAT))
        self.assertEqual((requests[6].id.user_id, requests[6].first_name, requests[7].id[0].user_id),
                         (CHAT, "Maya", CHAT))
        self.assertFalse(requests[6].add_phone_privacy_exception)
        restored = await self.invoke({"action": "unarchive", "chat_id": group}, item_id="unarchive")
        self.assertEqual(restored.state, "acknowledged")
        self.assertEqual(self.client.writes[-1], ("folder", group, 0))

    async def test_message_controls_and_scheduled_send_keep_the_bound_message(self):
        requests = []
        dialog = tl.Dialog(tl.PeerUser(CHAT), 12, 11, 0, 1, 0, 0, 0, tl.PeerNotifySettings())

        def keep(request):
            requests.append(request)
            return True

        def pin(request):
            self.client.messages[(CHAT, request.id)].pinned = not request.unpin
            return keep(request)

        def react(request):
            self.client.messages[(CHAT, request.msg_id)].reactions = tl.MessageReactions([
                tl.ReactionCount(reaction, 1, chosen_order=0) for reaction in request.reaction
            ])
            return keep(request)

        def save_draft(request):
            dialog.draft = (tl.DraftMessage(request.message, DATE, reply_to=request.reply_to)
                            if request.message or request.reply_to else tl.DraftMessageEmpty())
            return keep(request)

        def get_dialog(request):
            self.assertEqual(request.peers, [tl.InputDialogPeer(tl.InputPeerUser(CHAT, 1))])
            return SimpleNamespace(dialogs=[dialog])

        async def mark_read(_peer, *, max_id):
            dialog.read_inbox_max_id = max_id
            return True

        def send_scheduled(request):
            keep(request)
            item = self.client.queue.pop((CHAT, 40))
            self.client.messages[(CHAT, 71)] = message(CHAT, 71, item.message, out=True)
            return tl.Updates([tl.UpdateDeleteScheduledMessages(tl.PeerUser(CHAT), request.id, [71])], [], [], DATE, 0)

        self.client.handler.update({
            fn.messages.SendReactionRequest: react, fn.messages.UpdatePinnedMessageRequest: pin,
            fn.messages.SaveDraftRequest: save_draft, fn.messages.GetPeerDialogsRequest: get_dialog,
            fn.messages.SendScheduledMessagesRequest: send_scheduled,
        })
        self.client.send_read_acknowledge = AsyncMock(side_effect=mark_read)
        for action, fields in (
            ("react", {"emoji": "👍"}), ("pin", {"both_sides": False}),
            ("unpin", {"both_sides": False}), ("mark_read", {}),
        ):
            result = await self.invoke({"action": action, "chat_id": CHAT, "message_id": 12} | fields, item_id=action)
            self.assertEqual(result.state, "verified")
        self.assertEqual((requests[0].msg_id, requests[0].reaction[0].emoticon), (12, "👍"))
        self.assertEqual([(item.id, item.unpin) for item in requests[1:3]], [(12, False), (12, True)])
        self.client.send_read_acknowledge.assert_awaited_once_with(tl.InputPeerUser(CHAT, 1), max_id=12)
        draft = await self.invoke({"action": "save_draft", "chat_id": CHAT, "text": "For the meeting", "reply_to": 12}, item_id="draft")
        self.assertEqual(draft.state, "verified")
        self.assertEqual((requests[-1].message, requests[-1].reply_to.reply_to_msg_id), ("For the meeting", 12))
        cleared = await self.invoke({"action": "save_draft", "chat_id": CHAT, "text": ""}, item_id="clear-draft")
        self.assertEqual(cleared.state, "verified")
        self.client.queue[(CHAT, 40)] = message(CHAT, 40, "Reminder", out=True)
        queued, = (await self.observe("scheduled", chat_id=CHAT)).data["messages"]
        payload = {"action": "send_scheduled", "chat_id": CHAT, "message_id": 40,
                   "expected_sha256": queued["sha256"]}
        result = await self.invoke(payload, item_id="send-scheduled")
        self.assertEqual(result.state, "verified")
        self.assertEqual(result.data, {"scheduled_message_id": 40, "message_id": 71, "queue_entry_present": False})
        self.assertEqual(requests[-1].id, [40])
        self.assertIn((CHAT, 71), self.client.messages)
        self.assertFalse(self.client.queue)

    async def test_unconfirmed_notifications_use_readback_without_repeating_write(self):
        expiry = datetime.now(UTC).replace(microsecond=0) + timedelta(hours=1)
        payload = {"action": "set_notifications", "chat_id": CHAT, "mute_until": expiry.isoformat()}
        settings = tl.PeerNotifySettings(mute_until=DATE, silent=False, show_previews=True)
        changes = []
        readbacks = []

        def change(request):
            changes.append(request)
            self.source.current = None
            return True

        def read_settings(request):
            readbacks.append(self.source.current)
            return settings

        self.client.handler.update({
            fn.account.UpdateNotifySettingsRequest: change,
            fn.account.GetNotifySettingsRequest: read_settings,
        })
        scope = Status(chat_id=CHAT, first_id=11, last_id=12)
        server = build_server(scope, TelethonReader(self.client), operations=self.service(),
                              global_catalog=True, selected_fragment=False)
        async with create_connected_server_and_client_session(server) as session:
            self.source.approve(payload, item_id="notifications")
            first = await session.call_tool("telegram_apply", {"operation": payload})
            self.assertFalse(first.isError, first.content)
            self.assertEqual(first.structuredContent["state"], "unconfirmed")
            self.assertEqual(first.structuredContent["data"]["mute_until"], DATE.isoformat())
            self.assertEqual(readbacks, [None])

            denied = await session.call_tool("telegram_apply", {"operation": payload})
            self.assertTrue(denied.isError)
            self.assertEqual(readbacks, [None])

            settings.mute_until = expiry
            self.source.approve(payload, item_id="retry")
            recovered = await session.call_tool("telegram_apply", {"operation": payload})
            self.assertFalse(recovered.isError, recovered.content)
            self.assertEqual(recovered.structuredContent["state"], "verified")
            self.assertEqual(recovered.structuredContent["data"]["mute_until"], expiry.isoformat())
        self.assertEqual(len(changes), 1)

    async def test_message_control_readback_requires_evidence_for_target(self):
        other = tl.Dialog(tl.PeerUser(202), 20, 20, 0, 0, 0, 0, 0, tl.PeerNotifySettings(),
                          draft=tl.DraftMessage("For the meeting", DATE))
        self.client.handler[fn.messages.GetPeerDialogsRequest] = lambda request: SimpleNamespace(dialogs=[other])
        self.client.handler[fn.messages.SaveDraftRequest] = lambda request: True
        self.client.send_read_acknowledge = AsyncMock(return_value=True)
        draft = await self.invoke({"action": "save_draft", "chat_id": CHAT, "text": "For the meeting"},
                                  item_id="draft")
        read = await self.invoke({"action": "mark_read", "chat_id": CHAT, "message_id": 12}, item_id="read")
        self.assertEqual((draft.state, read.state), ("unconfirmed", "unconfirmed"))

        writes = []

        def react(request):
            writes.append(request)
            return True

        self.client.handler[fn.messages.SendReactionRequest] = react
        item = self.client.messages[(CHAT, 12)]
        item.reactions = tl.MessageReactions([], min=True)
        removal = {"action": "react", "chat_id": CHAT, "message_id": 12, "emoji": None}
        self.assertEqual((await self.invoke(removal, item_id="remove")).state, "unconfirmed")
        item.reactions = tl.MessageReactions([tl.ReactionCount(tl.ReactionEmoji("👍"), 1)])
        self.assertEqual((await self.invoke(removal, item_id="remove-retry")).state, "verified")
        self.assertEqual(len(writes), 1)
        self.assertEqual(writes[0].reaction, [])

    async def test_scheduled_send_reconciles_known_delivery_after_read_failure(self):
        self.client.queue[(CHAT, 40)] = message(CHAT, 40, "Reminder", out=True)
        queued, = (await self.observe("scheduled", chat_id=CHAT)).data["messages"]
        payload = {"action": "send_scheduled", "chat_id": CHAT, "message_id": 40,
                   "expected_sha256": queued["sha256"]}

        def send_scheduled(request):
            self.client.writes.append(request.id)
            item = self.client.queue.pop((CHAT, 40))
            self.client.messages[(CHAT, 71)] = message(CHAT, 71, item.message, out=True, from_scheduled=True)
            self.client.fail_confirmation = True
            return tl.UpdateShort(tl.UpdateDeleteScheduledMessages(tl.PeerUser(CHAT), request.id, [71]), DATE)

        self.client.handler[fn.messages.SendScheduledMessagesRequest] = send_scheduled
        self.assertEqual((await self.invoke(payload, item_id="send-scheduled")).state, "unconfirmed")
        self.client.messages[(CHAT, 71)].out = False
        self.assertEqual((await self.invoke(payload, item_id="incoming-retry")).state, "unconfirmed")
        self.client.messages[(CHAT, 71)].out = True
        recovered = await self.invoke(payload, item_id="retry")
        self.assertEqual(recovered.state, "verified")
        self.assertEqual(recovered.data["message_id"], 71)
        self.assertEqual(self.client.writes, [[40]])

    async def test_scheduled_send_keeps_acknowledgement_without_matching_delivery_id(self):
        self.client.queue[(CHAT, 40)] = message(CHAT, 40, "Reminder", out=True)
        queued, = (await self.observe("scheduled", chat_id=CHAT)).data["messages"]
        payload = {"action": "send_scheduled", "chat_id": CHAT, "message_id": 40,
                   "expected_sha256": queued["sha256"]}

        def send_scheduled(request):
            self.client.writes.append(request.id)
            self.client.queue.pop((CHAT, 40))
            return tl.Updates([
                tl.UpdateDeleteScheduledMessages(tl.PeerUser(202), [40], [71]),
                tl.UpdateDeleteScheduledMessages(tl.PeerUser(CHAT), [40], None),
            ], [], [], DATE, 0)

        self.client.handler[fn.messages.SendScheduledMessagesRequest] = send_scheduled
        first = await self.invoke(payload, item_id="send-scheduled")
        self.assertEqual(first.state, "acknowledged")
        self.assertEqual(first.data, {"scheduled_message_id": 40})
        self.assertEqual((await self.invoke(payload, item_id="send-scheduled")).state, "acknowledged")
        self.assertEqual(self.client.lookups, [])
        self.assertEqual(self.client.writes, [[40]])

    async def test_stars_needs_same_amount_and_recipient_and_verifies_receipt(self):
        media = tl.MessageMediaInvoice("Schedule", "One month of access", "XTR", 25, "")
        self.client.messages[(CHAT, 67)] = message(CHAT, 67, "Invoice", media=media)
        invoice = tl.Invoice("XTR", [tl.LabeledPrice("Access", 25)])
        form = tl.payments.PaymentFormStars(9, 765, "Schedule", "One-time access", invoice, [])
        self.client.handler[fn.payments.GetPaymentFormRequest] = lambda request: form
        quote = await self.observe("payment_quote", chat_id=CHAT, message_id=67)
        self.assertEqual((quote.data["stars"], quote.data["recipient_id"]), (25, 765))
        payment = {"action": "pay_stars", "chat_id": CHAT, "message_id": 67, "recipient_id": 765, "stars": 25}

        def charge(request):
            self.client.writes.append(("charge", request.form_id))
            media.receipt_msg_id = 68
            return tl.payments.PaymentResult(tl.Updates([], [], [], DATE, 0))

        self.client.handler[fn.payments.SendStarsFormRequest] = charge
        self.client.handler[fn.payments.GetPaymentReceiptRequest] = lambda request: (
            tl.payments.PaymentReceiptStars(DATE, 765, "Schedule", "", invoice, "XTR", 25, "fixture", [])
        )
        for change in ({"stars": 24}, {"recipient_id": 766}):
            with self.subTest(change=change), self.assertRaises(OperationRejected):
                await self.invoke(payment | change, item_id="pay")
        self.assertEqual(self.client.writes, [])
        for _ in range(2):
            self.assertEqual((await self.invoke(payment, item_id="pay")).state, "verified")
        self.assertEqual(self.client.writes, [("charge", 9)])

    async def test_privacy_change_preserves_custom_rules_and_verifies_simple_update(self):
        rules = [tl.PrivacyValueAllowUsers([898]), tl.PrivacyValueDisallowAll()]
        self.client.handler[fn.account.GetPrivacyRequest] = lambda req: SimpleNamespace(rules=rules)

        def set_privacy(request):
            self.client.writes.append(("privacy", type(request.key)))
            rules[:] = [tl.PrivacyValueAllowAll()]
            return SimpleNamespace(rules=rules)

        self.client.handler[fn.account.SetPrivacyRequest] = set_privacy
        result = await self.observe("last_seen_privacy")
        self.assertTrue(result.data["custom_rules"])
        change = {"action": "set_last_seen_privacy", "audience": "everyone",
                  "expected_sha256": result.data["sha256"]}
        with self.assertRaises(OperationRejected):
            await self.invoke(change, item_id="privacy")
        self.assertEqual(self.client.writes, [])
        rules[:] = [tl.PrivacyValueDisallowAll()]
        result = await self.observe("last_seen_privacy")
        changed = await self.invoke(change | {"expected_sha256": result.data["sha256"]}, item_id="privacy")
        self.assertEqual(changed.state, "verified")
        self.assertEqual(changed.data["audience"], "everyone")

    def test_exact_command_parser_does_not_accept_extra_or_duplicate_fields(self):
        op = parse_operation('{"action":"history","chat_id":101}', write=False)
        phrase = f"Выполни Telegram {ACCOUNT} "
        self.assertTrue(command_matches(phrase + '{"action":"history","chat_id":101}', ACCOUNT, op))
        english = f"Run Telegram {ACCOUNT} "
        self.assertTrue(command_matches(english + '{"action":"history","chat_id":101}', ACCOUNT, op))
        self.assertFalse(command_matches(english + '{"action":"history","chat_id":202}', ACCOUNT, op))
        self.assertFalse(command_matches(
            phrase + '{"action":"history","chat_id":202,"chat_id":101}', ACCOUNT, op,
        ))
        self.assertFalse(command_matches(
            phrase + '{"action":"history","chat_id":101,"raw_method":"unexpected"}', ACCOUNT, op,
        ))

    def test_cli_uses_same_write_schema_before_opening_session(self):
        with patch("sys.argv", ["telegram-account", "account-operation", "apply",
                               "--t3-config", "/unopened.json", "--reply-journal", "/unopened.sqlite",
                               "--telegram-account-id", "800"]), patch("sys.stdin", StringIO(
            '{"action":"pay_stars","chat_id":101,"message_id":67,"recipient_id":765,"stars":"25"}',
        )), patch("sys.stderr", StringIO()) as err:
            self.assertEqual(main(), 1)
            self.assertEqual(err.getvalue(), "operation_invalid\n")

    def test_cli_passes_global_catalog_to_server(self):
        with (
            patch("sys.argv", ["telegram-account", "--telethon", "--t3-global", "--chat-id", str(CHAT),
                               "--first-id", "11", "--last-id", "12", "--t3-config", "/fixture.json",
                               "--reply-journal", str(self.path), "--telegram-account-id", str(ACCOUNT)]),
            patch("telegram_account_mcp.cli.run") as run,
        ):
            self.assertEqual(main(), 0)
            self.assertTrue(run.call_args.kwargs["global_catalog"])

    def test_legacy_attempt_migrates_without_losing_known_delivery(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE account_attempts (
                operation_id TEXT PRIMARY KEY, payload_hash TEXT NOT NULL, state TEXT NOT NULL, message_id INTEGER
            )""")
            db.execute("INSERT INTO account_attempts VALUES (?, ?, 'verified', 41)", ("owner-request", "digest"))
        journal = OperationJournal(self.path)
        self.assertEqual(journal.claim("owner-request", "digest"), ("owner-request", "verified", 41))
        self.assertIsNone(journal.receipt("owner-request"))
        journal.complete("owner-request", "verified", {"message_id": 41, "text": "Private message"})
        self.assertEqual(journal.receipt("owner-request"), {"message_id": 41})

    def test_unrepresentable_notification_time_fails_validation(self):
        for value in ("2027-01-01T12:00:00.1+03:00", "2038-01-20T12:00:00+00:00"):
            with self.subTest(mute_until=value), self.assertRaises(ValueError):
                parse_operation(json.dumps({"action": "set_notifications", "chat_id": CHAT,
                                            "mute_until": value}), write=True)
        parse_operation(json.dumps({"action": "set_notifications", "chat_id": CHAT,
                                    "mute_until": "1970-01-01T00:00:00+00:00"}), write=True)

    def test_cli_observes_same_account_operation_through_the_owner_guard(self):
        payload = {"action": "message", "chat_id": CHAT, "message_id": 12}
        self.source.approve(payload)

        @asynccontextmanager
        async def reader():
            yield TelethonReader(self.client)

        with (
            patch("sys.argv", ["telegram-account", "account-operation", "read",
                               "--t3-config", "/fixture.json", "--reply-journal", str(self.path),
                               "--telegram-account-id", str(ACCOUNT)]),
            patch("sys.stdin", StringIO(json.dumps(payload))),
            patch("sys.stdout", StringIO()) as output,
            patch("telegram_account_mcp.cli.authorized_reader", reader),
            patch("telegram_account_mcp.cli.private_journal", return_value=self.path),
            patch("telegram_account_mcp.cli.T3CommandSource.from_private_file", return_value=self.source),
        ):
            self.assertEqual(main(), 0)
            self.assertEqual(json.loads(output.getvalue())["data"]["text"], "I'm waiting for the plan.")

    def test_cli_checks_typed_authority_before_connect(self):
        with (
            patch("sys.argv", ["telegram-account", "account-operation", "read",
                               "--t3-config", "/fixture.json", "--reply-journal", str(self.path),
                               "--telegram-account-id", str(ACCOUNT)]),
            patch("sys.stdin", StringIO('{"action":"account"}')),
            patch("sys.stderr", StringIO()) as err,
            patch("telegram_account_mcp.cli.authorized_reader") as reader,
            patch("telegram_account_mcp.cli.private_journal", return_value=self.path),
            patch("telegram_account_mcp.cli.T3CommandSource.from_private_file", return_value=self.source),
        ):
            self.assertEqual(main(), 1)
            self.assertEqual(err.getvalue(), "trusted_owner_approval_unavailable\n")
            reader.assert_not_called()
