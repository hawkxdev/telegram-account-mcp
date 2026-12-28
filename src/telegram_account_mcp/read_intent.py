import re
from dataclasses import dataclass, field

from .account_contract import ReadBatch, ReadOperation, SingleReadOperation, canonical_operation


_READ_REQUEST = re.compile(
    r"^(?:(?:пожалуйста|можешь|можно|давай|мне нужно|я хочу|please|can you|could you)\s*[, ]\s*)*"
    r"(?:найти|найди|поищи|посмотри|покажи|прочитай|прочти|прочитать|прочесть|читай|"
    r"проверить|проверь|перескажи|дай|выведи|скачай|загрузи|read|find|look up|"
    r"show|list|summarize|check|get|download)\b",
)
_STOP = re.compile(
    r"\b(?:стоп|отмен[аи]\w*|запрещ\w*|не\s+(?:надо|нужно|ищи|читай|прочитай|показывай|смотри|"
    r"скачивай|выводи)|do not|don['’]t|cancel|stop)\b",
)
_EXCLUSION = re.compile(
    r"(?:[,;.]\s*|\s+)\b(?:без|without|не\s+(?=ищи|читай|прочитай|показывай|скачивай)|"
    r"do not|don['’]t)\b",
)
_IMAGE = re.compile(r"""!\[[^\]\n]*\]\(t3-context://v1/image/([a-zA-Z0-9_-]+)\)""")
_USERNAME = re.compile(r"(?:@|https://t\.me/)([a-z0-9_]{1,64})(?![a-z0-9_])")
_CHAT_ID = re.compile(r"\b(?:chat|чат[аеу]?)\s+(?:id\s+)?(?:№\s*)?(-?[0-9]+)\b")
_MESSAGE_ID = re.compile(r"\b(?:message|сообщени[ея])\s+(?:id\s+)?(?:№\s*)?([0-9]+)\b")
_COUNT = re.compile(r"\b(?:last|first|последни[ех]|первы[ех])\s+([0-9]+)\b")
_SELF_CHAT = re.compile(r"\b(?:избранно\w*|saved messages)\b")
_CHAT = r"\b(?:чат\w*|диалог\w*|групп\w*|канал\w*|бот\w*|chat\w*|dialog\w*|group\w*|channel\w*|bot)\b"
_MESSAGES = r"\b(?:переписк\w*|истори\w*|сообщени\w*|history|messages?|conversation)\b"
_REFERENCE = re.compile(
    r"\b(?:(?:этот|том|того|тот|этого|этом|тому|этому|тому же|тот же|указанн\w+)\s+"
    r"(?:чат\w*|диалог\w*|канал\w*|групп\w*)|"
    r"(?:прошл\w+|предыдущ\w+|тому)\s+(?:снимк\w*|скриншот\w*)|"
    r"(?:that|this|the same|the previous)\s+(?:chat|dialog|channel|group|screenshot))\b"
)
_QUOTED_CHAT = re.compile(r"""(?:chat|dialog|чат\w*|диалог\w*|групп\w*|канал\w*)\s+[«"']([^»"']{1,255})[»"']""")
_ACTIONS = {
    "account": r"аккаунт\w*|профил\w*|account|profile",
    "sessions": r"сеанс\w*|сесси\w*|устройств\w*|sessions?|devices?",
    "contacts": r"контакт\w*|contacts?",
    "last_seen_privacy": r"приватност\w*|последн\w+ активност\w*|privacy|last seen",
    "stars_balance": r"баланс\w*|balance",
    "stars_subscriptions": r"подписк\w*|subscriptions?",
    "dialogs": r"(?:список|list of|my|мои) (?:чат\w*|диалог\w*|chats|dialogs)",
    "resolve_chat": _CHAT,
    "chat": _CHAT,
    "notifications": r"уведомлени\w*|notifications?",
    "stories": r"сторис|stories",
    "story": r"сторис|story",
    "story_attachment": r"сторис|stor(?:y|ies)",
    "history": _MESSAGES,
    "scheduled": r"отложен\w*|запланирован\w*|scheduled",
    "events": r"событи\w*|events?",
    "participants": r"участник\w*|participants?|members?",
    "topics": r"тем[ыуеа]?|topics?",
    "calls": r"звонк\w*|вызов\w*|calls?",
    "message": r"сообщени[ея]|message",
    "attachment": r"вложени\w*|файл\w*|attachments?|files?",
    "poll": r"опрос\w*|polls?",
    "bot_buttons": r"кнопк\w*|buttons?",
    "payment_quote": r"сч[её]т\w*|стоимост\w*|invoice|payment quote",
    "prepare_mini_app": r"мини[- ]приложени\w*|mini[- ]app",
}


class ReadTargetUnverified(PermissionError):
    """The service could not bind the requested peer to the owner's reference."""


@dataclass(frozen=True)
class ReadIntent:
    """Scope of a read delegated by a direct owner message."""

    text: str = field(repr=False)
    image_id: str | None = None
    image_title: str | None = field(default=None, repr=False)
    target_text: str | None = field(default=None, repr=False)

    def allows(self, operation: SingleReadOperation) -> bool:
        action = operation.action
        if action == "resolve_chat":
            mentions_target = (
                self.image_id or self.has_explicit_target or self.references_previous or _QUOTED_CHAT.search(self.text)
                or re.search(r"""(?:chat|dialog|чат\w*|диалог\w*|бот\w*)[\s:]+[\w«"'@\-]""", self.text)
            )
            return bool(mentions_target) and bool(
                re.search(_CHAT, self.text) or _USERNAME.search(self.text) or re.search(_MESSAGES, self.text)
            ) and (not self.usernames or operation.username.casefold() in self.usernames)
        cue = _ACTIONS.get(action)
        if cue is None or not re.search(rf"\b(?:{cue})\b", self.text):
            return False
        chat_id = getattr(operation, "chat_id", None)
        message_id = getattr(operation, "message_id", None)
        limit = getattr(operation, "limit", None)
        chat_ids = {int(value) for value in _CHAT_ID.findall(self.target_text or self.text)}
        message_ids = {int(value) for value in _MESSAGE_ID.findall(self.text)}
        counts = {int(value) for value in _COUNT.findall(self.text)}
        return (
            (chat_id is None or not chat_ids or chat_id in chat_ids)
            and (message_id is None or not message_ids or message_id in message_ids)
            and (limit is None or not counts or limit <= max(counts))
        )

    @property
    def usernames(self) -> set[str]:
        return set(_USERNAME.findall(self.target_text or self.text))

    @property
    def has_explicit_target(self) -> bool:
        text = self.target_text or self.text
        return bool(self.usernames or _CHAT_ID.search(text) or _SELF_CHAT.search(text) or _QUOTED_CHAT.search(text))

    @property
    def references_previous(self) -> bool:
        return self.image_id is None and not self.has_explicit_target and _REFERENCE.search(self.text) is not None

    def identifies(self, *, entity_id: int, account_id: int, username: str | None, name: str) -> bool:
        text = self.target_text or self.text
        chat_ids = {int(value) for value in _CHAT_ID.findall(text)}
        if chat_ids and entity_id not in chat_ids:
            return False
        if self.usernames:
            return username is not None and username.casefold() in self.usernames
        if chat_ids:
            return True
        if _SELF_CHAT.search(text):
            return entity_id == account_id
        if not name:
            return False
        normalized_name = " ".join(name.casefold().split())
        if self.image_title is not None:
            return normalized_name == " ".join(self.image_title.casefold().split())
        names = {" ".join(value.split()) for value in _QUOTED_CHAT.findall(text)}
        if names:
            return normalized_name in names
        return re.search(rf"(?<!\w){re.escape(normalized_name)}(?!\w)", text) is not None


def _read_request(text: str) -> ReadIntent | None:
    if "```" in text or "~~~" in text:
        return None
    images = _IMAGE.findall(text)
    if len(images) > 1:
        return None
    lines = [line.strip() for line in _IMAGE.sub("", text).splitlines() if line.strip()]
    if len(lines) > 1 and "$telegram-account-mcp" in lines[0] and not _READ_REQUEST.match(lines[0].casefold()):
        lines.pop(0)
    normalized = " ".join(" ".join(lines).casefold().split())
    requested = _EXCLUSION.split(normalized, maxsplit=1)[0].rstrip(" ,;.")
    if not _READ_REQUEST.match(requested) or _STOP.search(requested):
        return None
    return ReadIntent(requested, images[0] if images else None)


def previous_dialog_reference(text: str) -> ReadIntent | None:
    """Recover a target, never the permission to read it."""
    lower = text.casefold()
    if _STOP.search(lower):
        raise ReadTargetUnverified
    candidate = _read_request(text)
    if candidate is None:
        if _IMAGE.search(text) or _USERNAME.search(lower) or _CHAT_ID.search(lower):
            raise ReadTargetUnverified
        return None
    if candidate.references_previous:
        return None
    targets = [set(_CHAT_ID.findall(candidate.text)), candidate.usernames, set(_QUOTED_CHAT.findall(candidate.text))]
    if any(len(values) > 1 for values in targets):
        raise ReadTargetUnverified
    if candidate.image_id is not None or candidate.has_explicit_target:
        return candidate
    if re.search(_CHAT, candidate.text):
        raise ReadTargetUnverified
    return None


def delegated_read_intent(text: str, operation: ReadOperation) -> ReadIntent | None:
    intent = _read_request(text)
    if intent is None:
        return None
    reads = operation.operations if isinstance(operation, ReadBatch) else (operation,)
    if len({canonical_operation(item) for item in reads}) != len(reads):
        return None
    if any(not intent.allows(item) for item in reads):
        return None
    return intent
