import json
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.shared.memory import create_connected_server_and_client_session
from telethon.tl.types import (
    InlineButtonTypeUrl, KeyboardInlineButton, KeyboardInlineButtonRow,
    MessageEntityTextUrl, ReplyInlineMarkup,
)

from telegram_account_mcp.contract import Status
from telegram_account_mcp.fl_pilot import PilotJournal, notification_order, order_id_from_url
from telegram_account_mcp.mcp_server import build_server
from telegram_account_mcp.service import SyntheticTelegram, TelethonReader

ORDER_ID = 4826137
CARD_URL = f"https://www.fl.ru/projects/{ORDER_ID}/"
CARDS = {
    CARD_URL: "Импортировать CSV со счетами. Проверять уникальность номеров. "
    "Выгружать строки с ошибками отдельным CSV."
}
DRAFT = (
    "Здравствуйте! Настрою импорт счетов из CSV с проверкой уникальности номеров "
    "и отдельной выгрузкой отклонённых строк. Пришлите пример входного файла "
    "и уточните, проверяется ли уникальность номера в пределах контрагента."
)


class PilotTest(unittest.IsolatedAsyncioTestCase):
    def test_command_line_distinguishes_empty_new_and_duplicate_before_analysis(self):
        with tempfile.TemporaryDirectory() as directory:
            journal = Path(directory).resolve() / "pilot.sqlite"
            command = [
                str(Path(sys.executable).with_name("telegram-account")),
                "--fixture", "--chat-id", "303", "--fl-journal", str(journal), "--fl-poll",
            ]
            results = []
            for message_id in (12, 10, 11):
                completed = subprocess.run(
                    [*command, "--first-id", str(message_id), "--last-id", str(message_id)],
                    capture_output=True, check=True, text=True,
                )
                results.append(json.loads(completed.stdout))

        self.assertEqual([item["state"] for item in results], ["empty", "started", "started"])
        self.assertEqual([item["new_run"] for item in results], [False, True, False])
        self.assertEqual([item["order_id"] for item in results], [None, ORDER_ID, ORDER_ID])
        self.assertEqual([item["card_url"] for item in results], [None, CARD_URL, None])

    async def test_finish_rejects_a_run_outside_the_configured_message_scope(self):
        with tempfile.TemporaryDirectory() as directory:
            pilot = PilotJournal(Path(directory) / "pilot.sqlite")
            reader = SyntheticTelegram(fl_fixture=True)
            source = Status(chat_id=303, first_id=10, last_id=10)
            self.assertTrue(pilot.claim_message(source, await reader.read(source)).new_run)
            other = Status(chat_id=303, first_id=11, last_id=11)
            server = build_server(other, reader, pilot=pilot)
            async with create_connected_server_and_client_session(server) as session:
                result = await session.call_tool(
                    "fl_pilot_finish", {"chat_id": 303, "order_id": ORDER_ID, "draft": DRAFT},
                )
                self.assertTrue(result.isError)
                self.assertIn("fl_run_unavailable", result.content[0].text)
            self.assertEqual(pilot.claim_message(source, await reader.read(source)).state, "started")

    async def test_stdio_claim_finish_repeat_restart_and_empty(self):
        calls = []

        async def stage(journal, message_id, *, finish=False):
            params = StdioServerParameters(
                command=str(Path(sys.executable).with_name("telegram-account")),
                args=["--fixture", "--chat-id", "303", "--first-id", "10",
                      "--last-id", "12", "--fl-journal", str(journal)],
            )
            async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
                await session.initialize()
                selection = {"chat_id": 303, "message_id": message_id}
                denied = await session.call_tool("fl_pilot_claim", selection | {"chat_id": 202})
                self.assertTrue(denied.isError)
                result = await session.call_tool("fl_pilot_claim", selection)
                self.assertFalse(result.isError, result.content)
                run = result.structuredContent
                if run["new_run"]:
                    card = CARDS[run["card_url"]]
                    calls.append(card)
                    print("CARD", run["order_id"], run["card_url"], card)
                    if finish:
                        finish_args = {"chat_id": 303, "order_id": run["order_id"]}
                        blocked = await session.call_tool(
                            "fl_pilot_finish", finish_args | {"draft": None},
                        )
                        self.assertEqual(blocked.structuredContent["state"], "blocked")
                        repeated = await session.call_tool("fl_pilot_claim", selection)
                        self.assertFalse(repeated.structuredContent["new_run"])
                        result = await session.call_tool(
                            "fl_pilot_finish", finish_args | {"draft": DRAFT},
                        )
                        self.assertEqual(result.structuredContent["state"], "drafted")
                        print("DRAFT", result.structuredContent["draft"])
                return run

        with tempfile.TemporaryDirectory() as directory:
            journal = Path(directory).resolve() / "pilot.sqlite"
            first = await stage(journal, 10, finish=True)
            self.assertTrue(first["new_run"])
            repeat = await stage(journal, 11)
            self.assertEqual(repeat["order_id"], first["order_id"])
            self.assertEqual(repeat["message_id"], 10)
            self.assertEqual(repeat["state"], "drafted")
            self.assertEqual(repeat["draft"], DRAFT)
            self.assertIsNone(repeat["card_url"])
            self.assertFalse(repeat["new_run"])
            self.assertEqual(len(calls), 1)
            print("RESTART + DUPLICATE", repeat["order_id"], repeat["state"], "new runs", 0)
            empty = await stage(journal, 12)
            self.assertEqual(empty["state"], "empty")
            self.assertFalse(empty["new_run"])
            self.assertEqual(len(calls), 1)
            print("EMPTY", empty["state"], "new runs", 0, "total fixture analyses", len(calls))

    async def test_live_adapter_reads_entity_and_url_button_without_exposing_links(self):
        class Client:
            async def iter_messages(self, *_args, **_kwargs):
                for message_id, entity, markup in (
                    (10, [MessageEntityTextUrl(0, 5, CARD_URL)], None),
                    (11, [], ReplyInlineMarkup([
                        KeyboardInlineButtonRow([
                            KeyboardInlineButton("Открыть", InlineButtonTypeUrl(CARD_URL)),
                        ]),
                    ])),
                ):
                    yield SimpleNamespace(
                        chat_id=303, id=message_id, date=datetime(2026, 1, 8, tzinfo=UTC),
                        out=False, message="Заказ", entities=entity, reply_markup=markup,
                    )

        messages = await TelethonReader(Client()).read(Status(chat_id=303, first_id=10, last_id=11))
        self.assertEqual([notification_order(message) for message in messages], [ORDER_ID, ORDER_ID])
        self.assertNotIn("links", messages[0].model_dump())

    def test_rejects_arbitrary_and_ambiguous_destinations(self):
        for url in (
            "https://www.fl.ru.example/projects/12/",
            "https://www.fl.ru@elsewhere.example/projects/12/",
            "https://www.fl.ru/redirect/?project_id=12",
            "https://www.fl.ru/projects/?project_id=12&project_id=13",
            "https://www.fl.ru/projects/12/?project_id=13",
            "https://www.fl.ru/projects/%31%32/",
            "http://www.fl.ru/projects/12/",
            "https://fl.gorbovmike.ru.example/?project_id=12",
            "https://fl.gorbovmike.ru@elsewhere.example/?project_id=12",
            "https://fl.gorbovmike.ru/?project_id=12&project_id=13",
        ):
            with self.subTest(url=url):
                self.assertIsNone(order_id_from_url(url))
        self.assertEqual(order_id_from_url("https://fl.ru/projects/?project_id=00012"), 12)
        self.assertEqual(order_id_from_url("https://fl.gorbovmike.ru/?project_id=12"), 12)
