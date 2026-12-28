import asyncio
import ipaddress
import json
import os
import re
import stat
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.types import TextContent

from .account_contract import OWNER_COMMAND_PREFIXES, ReadBatch, parse_operation

MAX_COMMAND_CHARS = 20000
_AUTONOMOUS_BATCH_CONFIRMATIONS = {"подтверждаю дальше делай сам", "i confirm continue independently"}
_BATCH_CONFIRMATIONS = {
    "да", "подтверждаю", "подтверждаю эту команду", "да подтверждаю",
    "выполняй", "да выполняй", "подтверждаю выполняй",
    "proceed", "i confirm", *_AUTONOMOUS_BATCH_CONFIRMATIONS,
}
_OUTBOUND_ACTIONS = {"send", "forward", "send_scheduled", "reschedule", "create_poll"}
_OUTBOUND_CONFIRMATIONS = {"отправляй", "да отправляй", "подтверждаю отправляй", "send it"}
_PAYMENT_CONFIRMATIONS = {"оплачивай", "да оплачивай", "подтверждаю оплату", "i confirm the payment"}
_MARKDOWN_FENCE = re.compile(r"(?m)^[ \t]*(?:`{3,}|~{3,})")
_CONFIRMING_SENTENCE = re.compile(
    r"(?:^|[.!]\s+)я\s+(?:тебе\s+)?(?:ее|эту команду)\s+подтверждаю(?:[,.!]|$)"
)
_BATCH_REMINDER = re.compile(r"^Пришли (?:сюда )?подготовленную команду `read_batch`(?:[ .!]|$)")
_BATCH_CONTINUATION = re.compile(
    r"(?:Продолжи подтверждённое чтение Telegram с позиции|Continue the approved Telegram read at index) "
    r"([0-9]) (?:по поручению|for instruction) ([A-Za-z0-9:%._/-]{1,200})\."
)
_OWNER_RELAY = re.compile(r"(?:Исполни поручение Telegram|Carry out Telegram instruction) ([A-Za-z0-9:%._/-]{1,200})\.")
_RESUME_COUNTS = ("одну", "две", "три", "четыре", "пять", "шесть", "семь", "восемь", "девять")
_OWNER_RESUME = re.compile(
    r"(?:перезапустил[а]?\. )?продолжай с (журнала звонков|[a-z_]+), "
    rf"первые ([1-9]|{'|'.join(_RESUME_COUNTS)}) не повторяй\.?"
)
_OWNER_RESUME_EN = re.compile(r"(?:restarted\. )?continue with ([a-z_]+), skip the first ([1-9]) reads?\.?")
_CONFLICT = re.compile(
    r"[?«»\"`]|\b(?:нет|стоп|отмени\w*|запрещ\w*|подожди\w*|вместо|кроме|но|если"
    r"|не\s+(?:надо|подтвержда\w*|выполня\w*|запуска\w*|соглас\w*))\b"
)


class SourceUnavailable(RuntimeError):
    pass


@dataclass(frozen=True)
class OwnerCommand:
    project_id: str
    thread_id: str
    item_id: str
    text: str = field(repr=False)
    direct_run_id: str | None = None
    position: int | None = None


@dataclass(frozen=True)
class T3CommandSource:
    url: str
    token: str = field(repr=False)
    thread_id: str
    project_id: str | None

    def __post_init__(self) -> None:
        url = httpx.URL(self.url)
        if (
            url.scheme != "http" or url.userinfo or url.query or url.fragment
            or url.raw_path != b"/mcp"
            or not ipaddress.ip_address(url.host).is_loopback
        ):
            raise ValueError("Expected a loopback MCP endpoint")
        fields = (self.token, self.thread_id) if self.project_id is None else (
            self.token, self.thread_id, self.project_id,
        )
        if not all(isinstance(value, str) and value.strip() for value in fields):
            raise ValueError("Incomplete source configuration")

    @classmethod
    def from_private_file(cls, path: Path) -> "T3CommandSource":
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, encoding="utf-8") as config:
                info = os.fstat(config.fileno())
                if (
                    not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077
                ):
                    raise ValueError
                source = cls(**json.load(config))
                if source.project_id is None:
                    raise ValueError
                return source
        except Exception:
            raise SourceUnavailable("t3_source_unavailable") from None

    def for_managed_thread(self, thread_id: str) -> "T3CommandSource":
        return T3CommandSource(self.url, self.token, thread_id, None)

    async def read_command(self, item_id: str) -> str | None:
        if not item_id.strip():
            return None
        payload = await self._read(itemId=item_id, limit=1)
        items = payload.get("items")
        if (
            not self._matches_thread(payload) or not isinstance(items, list)
            or len(items) != 1 or not isinstance(items[0], dict)
        ):
            return None
        item = items[0]
        return self._command_text(item) if item.get("itemId") == item_id else None

    async def read_current_command(
        self, *, allow_batch_confirmation: bool = False, batch_start_at: int = 0,
    ) -> tuple[str, str] | None:
        owner = await self.read_current_approval(
            allow_batch_confirmation=allow_batch_confirmation, batch_start_at=batch_start_at,
        )
        return (owner.item_id, owner.text) if owner is not None else None

    async def read_current_approval(
        self, *, allow_batch_confirmation: bool = False, allow_operation_confirmation: bool = False,
        batch_start_at: int = 0, include_direct_run: bool = False,
    ) -> OwnerCommand | None:
        return await self._read_owner_approval(
            allow_batch_confirmation=allow_batch_confirmation, batch_start_at=batch_start_at,
            allow_operation_confirmation=allow_operation_confirmation,
            follow_relay=self.project_id is None,
            include_direct_run=include_direct_run,
        )

    async def _read_owner_approval(
        self, *, allow_batch_confirmation: bool, allow_operation_confirmation: bool,
        batch_start_at: int, follow_relay: bool, include_direct_run: bool = False,
    ) -> OwnerCommand | None:
        # Without a cursor, t3_thread_read returns the newest page. Older pages
        # cannot contain a later input than one already found on this page.
        payload = await self._read(limit=20, view="messages")
        if not self._matches_thread(payload):
            return None
        active_run = payload["thread"].get("activeRunId")
        items = self._message_items(payload)
        if not isinstance(active_run, str) or not active_run or items is None:
            return None
        inputs = [item for item in items if item["type"] == "user_message"]
        if not inputs:
            return None
        item = max(inputs, key=lambda item: item["position"])
        item_id = item.get("itemId")
        if (
            item.get("runId") != active_run or item.get("status") != "completed"
            or not isinstance(item_id, str) or not item_id
        ):
            return None
        text = self._command_text(item)
        direct_text = text if (
            include_direct_run and self.project_id is None
            and item.get("visibility") == "local" and item.get("senderThreadId") is None
        ) else None
        if text is None and allow_batch_confirmation:
            owner = self._continuation_owner(item, inputs, batch_start_at)
            if owner is not None:
                item = owner
                item_id = owner["itemId"]
                text = self._command_text(owner)
        if text is None:
            if follow_relay:
                return await self._relayed_approval(
                    item, allow_batch_confirmation=allow_batch_confirmation,
                    allow_operation_confirmation=allow_operation_confirmation, batch_start_at=batch_start_at,
                )
            return None
        if self.project_id is None and item.get("visibility") != "local":
            return None
        if allow_batch_confirmation and self._confirms_proposal(text):
            proposal = self._preceding_proposal(items, item["position"], batch=True)
            if proposal is not None:
                text = proposal
        elif allow_batch_confirmation and batch_start_at:
            proposal = await self._resumed_batch(item, text, active_run, batch_start_at)
            if proposal is not None:
                text = proposal
        elif allow_operation_confirmation and item.get("visibility") == "local":
            proposal = self._preceding_proposal(items, item["position"], batch=False, approval=text)
            if proposal is not None:
                text = proposal
        direct_run = active_run if direct_text == text else None
        return OwnerCommand(
            payload["thread"]["projectId"], self.thread_id, item_id, text, direct_run,
            item["position"] if direct_run else None,
        )

    async def previous_owner_requests(self, current: OwnerCommand) -> AsyncIterator[OwnerCommand]:
        if self.project_id is not None or current.direct_run_id is None or current.position is None:
            return
        before = current.position
        for _ in range(4):
            payload = await self._read(limit=20, view="messages", beforePosition=before)
            if (
                not self._matches_thread(payload)
                or payload["thread"]["projectId"] != current.project_id
                or payload["thread"].get("activeRunId") != current.direct_run_id
            ):
                raise SourceUnavailable
            items = self._message_items(payload)
            if items is None or any(item["position"] >= before for item in items):
                raise SourceUnavailable
            if not items:
                return
            for item in sorted(items, key=lambda entry: entry["position"], reverse=True):
                if (
                    item["type"] != "user_message" or item.get("createdBy") != "user"
                    or item.get("creationSource") not in ("web", "mobile")
                    or item.get("sourceThreadId") != self.thread_id or item.get("visibility") != "local"
                ):
                    continue
                text = self._command_text(item)
                item_id = item.get("itemId")
                run_id = item.get("runId")
                if (
                    text is None or not isinstance(item_id, str) or not item_id
                    or not isinstance(run_id, str) or not run_id
                    or item.get("status") != "completed" or item.get("senderThreadId") is not None
                ):
                    raise SourceUnavailable
                yield OwnerCommand(current.project_id, self.thread_id, item_id, text, run_id, item["position"])
            before = min(item["position"] for item in items)
            if payload.get("hasMore") is False or ("hasMore" not in payload and len(items) < 20):
                return

    async def _relayed_approval(
        self, item: dict, *, allow_batch_confirmation: bool, allow_operation_confirmation: bool,
        batch_start_at: int,
    ) -> OwnerCommand | None:
        sender = item.get("senderThreadId")
        text = item.get("text")
        if (
            item.get("sourceThreadId") != self.thread_id
            or not isinstance(sender, str) or not sender or sender == self.thread_id
            or item.get("createdBy") != "agent" or item.get("creationSource") != "mcp"
            or item.get("visibility") != "local" or item.get("textTruncated") is not False
            or item.get("nextTextOffset") is not None or not isinstance(text, str)
        ):
            return None
        marker = _OWNER_RELAY.fullmatch(text.split("\n", 1)[0])
        if marker is None:
            return None
        origin = self.for_managed_thread(sender)
        owner = await origin._read_owner_approval(
            allow_batch_confirmation=allow_batch_confirmation,
            allow_operation_confirmation=allow_operation_confirmation,
            batch_start_at=batch_start_at, follow_relay=False,
        )
        return owner if owner is not None and owner.item_id == marker[1] else None

    @staticmethod
    def _message_items(payload: dict) -> list[dict] | None:
        items = payload.get("items")
        if not isinstance(items, list) or any(
            not isinstance(item, dict) or not isinstance(item.get("type"), str)
            or type(item.get("position")) is not int
            for item in items
        ):
            return None
        return items if len({item["position"] for item in items}) == len(items) else None

    async def _resumed_batch(self, item: dict, text: str, active_run: str, start_at: int) -> str | None:
        normalized = " ".join(text.casefold().split())
        resume = _OWNER_RESUME.fullmatch(normalized) or _OWNER_RESUME_EN.fullmatch(normalized)
        if resume is None or item.get("visibility") != "local":
            return None
        target, count = resume.groups()
        count_to_skip = int(count) if count.isascii() else _RESUME_COUNTS.index(count) + 1
        if count_to_skip != start_at:
            return None

        history = await self._read(beforePosition=item["position"], limit=20, view="messages")
        if not self._matches_thread(history) or history["thread"].get("activeRunId") != active_run:
            return None
        items = self._message_items(history)
        if items is None or any(entry["position"] >= item["position"] for entry in items):
            return None
        inputs = [entry for entry in items if entry["type"] == "user_message"]
        handoff = max(inputs, key=lambda entry: entry["position"], default=None)
        if handoff is None:
            return None
        approval = self._continuation_owner(handoff, inputs, start_at)
        if approval is None:
            return None
        approval_text = self._command_text(approval)
        if approval_text is None or not self._confirms_proposal(approval_text):
            return None
        command = self._preceding_proposal(items, approval["position"], batch=True)
        if command is None:
            return None
        try:
            batch = parse_operation(command.split(" ", 3)[3], write=False)
        except (ValueError, IndexError, RecursionError):
            return None
        action = "calls" if target == "журнала звонков" else target
        if isinstance(batch, ReadBatch) and start_at < len(batch.operations) and batch.operations[start_at].action == action:
            return command
        return None

    def _continuation_owner(self, item: dict, inputs: list[dict], batch_start_at: int) -> dict | None:
        text = item.get("text")
        if (
            item.get("sourceThreadId") != self.thread_id
            or item.get("senderThreadId") != self.thread_id
            or item.get("createdBy") != "agent"
            or item.get("creationSource") != "mcp"
            or item.get("visibility") != "local"
            or item.get("status") != "completed"
            or item.get("textTruncated") is not False
            or item.get("nextTextOffset") is not None
            or not isinstance(text, str)
        ):
            return None
        marker = _BATCH_CONTINUATION.fullmatch(text.split("\n", 1)[0])
        if marker is None or int(marker[1]) != batch_start_at:
            return None
        owner = max((entry for entry in inputs if entry.get("createdBy") == "user"),
                    key=lambda entry: entry["position"], default=None)
        if (
            owner is None or owner.get("status") != "completed" or owner.get("visibility") != "local"
            or owner.get("itemId") != marker[2] or owner["position"] >= item["position"]
        ):
            return None
        if batch_start_at == 0:
            owner_text = self._command_text(owner)
            if owner_text is None or self._confirmation_key(owner_text) not in _AUTONOMOUS_BATCH_CONFIRMATIONS:
                return None
        return owner

    @staticmethod
    def _confirmation_key(text: str) -> str:
        normalized = " ".join(text.casefold().replace("ё", "е").split())
        return " ".join(re.sub(r"[,.!]+", " ", normalized).split())

    @classmethod
    def _confirms_proposal(cls, text: str) -> bool:
        normalized = " ".join(text.casefold().replace("ё", "е").split())
        if _CONFLICT.search(normalized):
            return False
        return cls._confirmation_key(normalized) in _BATCH_CONFIRMATIONS or _CONFIRMING_SENTENCE.search(normalized) is not None

    def _preceding_proposal(
        self, items: list[dict], position: int, *, batch: bool, approval: str = "",
    ) -> str | None:
        for item in sorted(items, key=lambda entry: entry["position"], reverse=True):
            if item["position"] >= position:
                continue
            if item["type"] == "user_message":
                text = self._command_text(item)
                if not batch or text is None or text.strip().casefold().rstrip(".!") != "выполняю":
                    return None
                continue
            if item["type"] != "assistant_message":
                continue
            text = item.get("text")
            if (
                item.get("sourceThreadId") != self.thread_id
                or item.get("visibility") != "local"
                or item.get("createdBy") != "agent"
                or item.get("creationSource") != "provider"
                or item.get("senderThreadId") is not None
                or item.get("status") != "completed"
                or item.get("textTruncated") is not False
                or item.get("nextTextOffset") is not None
                or not isinstance(text, str)
            ):
                return None
            lines = [line for line in text.splitlines() if line.startswith(OWNER_COMMAND_PREFIXES)]
            if lines:
                if len(lines) != 1:
                    return None
                return self._proposal_command(text, lines[0], batch=batch, approval=approval)
            if not batch or not _BATCH_REMINDER.match(text):
                return None
        return None

    @classmethod
    def _proposal_command(cls, text: str, command: str, *, batch: bool, approval: str) -> str | None:
        lines = text.rstrip().splitlines()
        if len(lines) < 3 or lines[-2:] != [command, "```"]:
            return None
        preview = "\n".join(lines[:-3])
        fence = lines[-3]
        if _MARKDOWN_FENCE.search(preview):
            return None
        if not (fence == "```telegram" and preview.strip() or fence == "```text" and batch):
            return None
        try:
            proposal = json.loads(command.split(" ", 3)[3])
        except (ValueError, IndexError, RecursionError):
            return None
        action = proposal.get("action") if isinstance(proposal, dict) else None
        if not isinstance(action, str) or (action == "read_batch") != batch:
            return None
        if not batch:
            allowed = _BATCH_CONFIRMATIONS
            if action in _OUTBOUND_ACTIONS:
                allowed = _OUTBOUND_CONFIRMATIONS
            elif action == "pay_stars":
                allowed = _PAYMENT_CONFIRMATIONS
            if cls._confirmation_key(approval) not in allowed:
                return None
        return command

    async def _read(self, **selection: str | int) -> dict:
        try:
            async with asyncio.timeout(10), httpx.AsyncClient(
                headers={"Authorization": f"Bearer {self.token}"},
                follow_redirects=False, trust_env=False, timeout=5,
            ) as client:
                async with streamable_http_client(self.url, http_client=client) as streams:
                    async with ClientSession(*streams[:2]) as session:
                        await session.initialize()
                        result = await session.call_tool("t3_thread_read", {
                            "threadId": self.thread_id, "maxCharsPerItem": MAX_COMMAND_CHARS,
                            **selection,
                        })
            if result.isError:
                raise ValueError
            payload = result.structuredContent
            if payload is None:
                if len(result.content) != 1 or not isinstance(result.content[0], TextContent):
                    raise ValueError
                payload = json.loads(result.content[0].text)
            if not isinstance(payload, dict):
                raise ValueError
            return payload
        except Exception:
            raise SourceUnavailable("t3_source_unavailable") from None

    def _matches_thread(self, payload: dict) -> bool:
        thread = payload.get("thread")
        return (
            isinstance(thread, dict) and thread.get("threadId") == self.thread_id
            and isinstance(thread.get("projectId"), str) and bool(thread["projectId"])
            and (self.project_id is None or thread["projectId"] == self.project_id)
        )

    def _command_text(self, item: dict) -> str | None:
        text = item.get("text")
        direct_sources = ("web", "mobile") if self.project_id is None else ("web",)
        if (
            item.get("sourceThreadId") == self.thread_id
            and item.get("type") == "user_message" and item.get("createdBy") == "user"
            and item.get("creationSource") in direct_sources and item.get("textTruncated") is False
            and item.get("nextTextOffset") is None and isinstance(text, str)
            and 0 < len(text) <= MAX_COMMAND_CHARS and text.strip()
        ):
            return text
        return None
