import re
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Literal
from urllib.parse import parse_qs, urlsplit

from pydantic import BaseModel

from .contract import Message, Status

CARD_PATH = re.compile(r"/projects/([0-9]{1,18})(?:/(?:[a-zA-Z0-9_.%-]+\.html)?)?")
VISIBLE_URL = re.compile(r'https://[^\s<>"\']+')
BOT_LINK_HOST = "fl.gorbovmike.ru"


class PilotResult(BaseModel):
    state: Literal["empty", "started", "blocked", "drafted"]
    new_run: bool = False
    order_id: int | None = None
    message_id: int | None = None
    card_url: str | None = None
    draft: str | None = None


def order_id_from_url(url: str) -> int | None:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return None
    host = parsed.netloc.lower()
    if parsed.scheme != "https" or host not in ("fl.ru", "www.fl.ru", BOT_LINK_HOST):
        return None
    query_ids = parse_qs(parsed.query, keep_blank_values=True).get("project_id", [])
    path_match = CARD_PATH.fullmatch(parsed.path)
    if host == BOT_LINK_HOST:
        # The bot wraps its link. Only the numeric key reaches the canonical FL.ru URL.
        if len(query_ids) != 1:
            return None
        number = query_ids[0]
    elif path_match:
        number = path_match[1]
        if query_ids and query_ids != [number]:
            return None
    elif parsed.path in ("/projects/", "/projects/index.php") and len(query_ids) == 1:
        number = query_ids[0]
    else:
        return None
    if re.fullmatch(r"[0-9]{1,18}", number) and int(number):
        return int(number)
    return None


def notification_order(message: Message) -> int | None:
    if message.outgoing:
        return None
    ids = {
        order_id for url in (*message.links, *VISIBLE_URL.findall(message.text))
        if (order_id := order_id_from_url(url.rstrip(".,);]"))) is not None
    }
    return ids.pop() if len(ids) == 1 else None


class PilotJournal:
    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS fl_runs (
                    order_id INTEGER PRIMARY KEY,
                    chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    draft TEXT
                )
            """)

    def claim_message(self, selection: Status, messages: list[Message]) -> PilotResult:
        message = next((item for item in messages if item.id == selection.first_id), None)
        order_id = notification_order(message) if message is not None else None
        if order_id is None:
            return PilotResult(state="empty")
        with closing(sqlite3.connect(self.path)) as db, db:
            inserted = db.execute(
                "INSERT OR IGNORE INTO fl_runs VALUES (?, ?, ?, 'started', NULL)",
                (order_id, selection.chat_id, selection.first_id),
            ).rowcount == 1
            return self._result(db, selection.chat_id, order_id, inserted)

    def finish(self, scope: Status, order_id: int, draft: str | None) -> PilotResult:
        state = "blocked" if draft is None else "drafted"
        with closing(sqlite3.connect(self.path)) as db, db:
            saved = self._result(db, scope.chat_id, order_id)
            if saved.message_id is None or not scope.first_id <= saved.message_id <= scope.last_id:
                raise LookupError("fl_run_unavailable")
            db.execute(
                "UPDATE fl_runs SET state = ?, draft = ? "
                "WHERE order_id = ? AND chat_id = ? AND state IN ('started', 'blocked')",
                (state, draft, order_id, scope.chat_id),
            )
            return self._result(db, scope.chat_id, order_id)

    @staticmethod
    def _result(db: sqlite3.Connection, chat_id: int, order_id: int, new_run: bool = False) -> PilotResult:
        row = db.execute(
            "SELECT chat_id, message_id, state, draft FROM fl_runs WHERE order_id = ?",
            (order_id,),
        ).fetchone()
        if row is None or row[0] != chat_id:
            raise LookupError("fl_run_unavailable")
        _, message_id, state, draft = row
        return PilotResult(
            order_id=order_id, message_id=message_id, state=state, draft=draft,
            new_run=new_run,
            card_url=f"https://www.fl.ru/projects/{order_id}/" if new_run else None,
        )
