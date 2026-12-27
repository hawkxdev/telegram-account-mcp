import json
from base64 import b64decode
from datetime import datetime
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter, field_validator

from .contract import ChatID, MAX_MESSAGE_ID, MAX_MESSAGES

OWNER_COMMAND_PREFIXES = ("Run Telegram ", "Выполни Telegram ")
MessageID = Annotated[int, Field(strict=True, ge=1, le=MAX_MESSAGE_ID)]
PageSize = Annotated[int, Field(strict=True, ge=1, le=MAX_MESSAGES)]
Text = Annotated[str, Field(strict=True, min_length=1, max_length=4096)]
ShortText = Annotated[str, Field(strict=True, min_length=1, max_length=255)]
SHA256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
MAX_ATTACHMENT_BYTES = 1024 * 1024
MAX_LOCAL_ATTACHMENT_BYTES = 20 * MAX_ATTACHMENT_BYTES
Filename = Annotated[str, Field(pattern=r"^[^/\\\x00-\x1f]{1,255}$")]


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class InChat(Request):
    chat_id: ChatID

    @field_validator("chat_id")
    @classmethod
    def nonzero_peer(cls, value: int) -> int:
        if not value:
            raise ValueError("expected a nonzero chat ID")
        return value


class WithMessage(InChat):
    message_id: MessageID


class AccountInfo(Request):
    action: Literal["account", "sessions", "contacts", "last_seen_privacy",
                    "stars_balance", "stars_subscriptions"]


class Dialogs(Request):
    action: Literal["dialogs"]
    limit: PageSize = MAX_MESSAGES
    folder: Annotated[int, Field(strict=True, ge=0, le=1)] | None = None


class ResolveChat(Request):
    action: Literal["resolve_chat"]
    username: Annotated[str, Field(pattern=r"^[A-Za-z0-9_]{1,64}$")]


class History(InChat):
    action: Literal["history", "scheduled"]
    limit: PageSize = MAX_MESSAGES
    before_id: MessageID | None = None
    before_date: AwareDatetime | None = None
    after_date: AwareDatetime | None = None
    search: ShortText | None = None
    thread_id: MessageID | None = None


class Events(InChat):
    action: Literal["events"]
    after_id: Annotated[int, Field(strict=True, ge=0, le=MAX_MESSAGE_ID)]
    limit: PageSize = MAX_MESSAGES


class ChatInfo(InChat):
    action: Literal["chat", "notifications", "stories"]


class Participants(InChat):
    action: Literal["participants", "topics"]
    limit: PageSize = MAX_MESSAGES
    search: ShortText | None = None


class Calls(Request):
    action: Literal["calls"]
    limit: PageSize = MAX_MESSAGES


class MessageInfo(WithMessage):
    action: Literal["message", "attachment", "poll", "bot_buttons", "payment_quote"]


class Story(InChat):
    action: Literal["story", "story_attachment"]
    story_id: MessageID


class MiniApp(Request):
    action: Literal["prepare_mini_app"]
    bot_id: Annotated[int, Field(strict=True, ge=1, le=2**63 - 1)]
    short_name: Annotated[str, Field(pattern=r"^[a-zA-Z0-9_]{1,64}$")]


SingleReadOperation = Annotated[
    AccountInfo | Dialogs | ResolveChat | History | Events | ChatInfo | Participants | Calls
    | MessageInfo | Story | MiniApp,
    Field(discriminator="action"),
]


class ReadBatch(Request):
    action: Literal["read_batch"]
    operations: Annotated[tuple[SingleReadOperation, ...], Field(min_length=1, max_length=10)]

    @field_validator("operations")
    @classmethod
    def bounded_response(cls, operations: tuple[SingleReadOperation, ...]) -> tuple[SingleReadOperation, ...]:
        if any(item.action in ("attachment", "story_attachment") for item in operations):
            raise ValueError("file downloads require a standalone read")
        return operations


ReadOperation = Annotated[SingleReadOperation | ReadBatch, Field(discriminator="action")]


class NamedFile(Request):
    filename: Filename

    @field_validator("filename")
    @classmethod
    def ordinary_filename(cls, value: str) -> str:
        if value in (".", ".."):
            raise ValueError("expected a filename")
        return value


class Attachment(NamedFile):
    content_base64: Annotated[str, Field(min_length=4, max_length=12000)]

    @field_validator("content_base64")
    @classmethod
    def valid_base64(cls, value: str) -> str:
        b64decode(value, validate=True)
        return value


class LocalAttachment(NamedFile):
    sha256: SHA256


class Send(InChat):
    action: Literal["send"]
    text: Annotated[str, Field(max_length=4096)] = ""
    reply_to: MessageID | None = None
    scheduled_at: AwareDatetime | None = None
    attachment: Attachment | None = None
    local_attachment: LocalAttachment | None = None


class Edit(WithMessage):
    action: Literal["edit"]
    expected_text: Annotated[str, Field(max_length=4096)]
    text: Text
    attachment: Attachment | None = None
    local_attachment: LocalAttachment | None = None
    expected_sha256: SHA256 | None = None


class Delete(WithMessage):
    action: Literal["delete"]
    expected_sha256: SHA256
    for_everyone: Annotated[bool, Field(strict=True)]


class ScheduledChange(WithMessage):
    action: Literal["cancel_scheduled", "send_scheduled"]
    expected_sha256: SHA256


class SaveAttachment(WithMessage, NamedFile):
    action: Literal["save_attachment"]
    expected_sha256: SHA256


class Reschedule(WithMessage):
    action: Literal["reschedule"]
    expected_sha256: SHA256
    scheduled_at: AwareDatetime


class Forward(WithMessage):
    action: Literal["forward"]
    to_chat_id: ChatID
    expected_sha256: SHA256
    scheduled_at: AwareDatetime | None = None


class Reaction(WithMessage):
    action: Literal["react"]
    emoji: Annotated[str, Field(min_length=1, max_length=32)] | None


class Pin(WithMessage):
    action: Literal["pin", "unpin"]
    notify: Annotated[bool, Field(strict=True)] = False
    both_sides: Annotated[bool, Field(strict=True)]


class MarkRead(WithMessage):
    action: Literal["mark_read"]


class Draft(InChat):
    action: Literal["save_draft"]
    text: Annotated[str, Field(max_length=4096)]
    reply_to: MessageID | None = None


class Archive(InChat):
    action: Literal["archive", "unarchive"]


class Notifications(InChat):
    action: Literal["set_notifications"]
    mute_until: AwareDatetime

    @field_validator("mute_until")
    @classmethod
    def telegram_timestamp(cls, value: datetime) -> datetime:
        if value.microsecond or not 0 <= value.timestamp() < 2**31:
            raise ValueError("Expected a whole-second Telegram notification timestamp")
        return value


class Membership(InChat):
    action: Literal["join_channel", "leave_channel", "block", "unblock"]


class RenameChat(InChat):
    action: Literal["rename_chat"]
    title: ShortText


class Profile(Request):
    action: Literal["update_profile"]
    first_name: ShortText | None = None
    last_name: Annotated[str, Field(max_length=255)] | None = None
    about: Annotated[str, Field(max_length=255)] | None = None


class Contact(InChat):
    action: Literal["add_contact"]
    first_name: ShortText
    last_name: Annotated[str, Field(max_length=255)] = ""


class RemoveContact(InChat):
    action: Literal["remove_contact"]


class LastSeenPrivacy(Request):
    action: Literal["set_last_seen_privacy"]
    audience: Literal["everyone", "contacts", "nobody"]
    expected_sha256: SHA256


class Session(Request):
    action: Literal["revoke_session"]
    session_id: Annotated[int, Field(strict=True, ge=-(2**63), le=2**63 - 1)]


class PollCreate(InChat):
    action: Literal["create_poll"]
    question: ShortText
    options: Annotated[tuple[ShortText, ...], Field(min_length=2, max_length=10)]
    anonymous: Annotated[bool, Field(strict=True)] = True
    multiple: Annotated[bool, Field(strict=True)] = False


class PollVote(WithMessage):
    action: Literal["vote_poll"]
    poll_sha256: SHA256
    options: Annotated[tuple[ShortText, ...], Field(max_length=10)]


class BotButton(WithMessage):
    action: Literal["press_bot_button"]
    row: Annotated[int, Field(strict=True, ge=0, le=99)]
    column: Annotated[int, Field(strict=True, ge=0, le=99)]
    button_sha256: SHA256


class PayStars(WithMessage):
    action: Literal["pay_stars"]
    recipient_id: Annotated[int, Field(strict=True, ge=1, le=2**63 - 1)]
    stars: Annotated[int, Field(strict=True, ge=1, le=2**63 - 1)]


WriteOperation = Annotated[
    Send | Edit | Delete | ScheduledChange | SaveAttachment | Reschedule | Forward | Reaction | Pin | MarkRead
    | Draft | Archive | Notifications | Membership | RenameChat | Profile | Contact
    | RemoveContact | LastSeenPrivacy | Session | PollCreate | PollVote | BotButton | PayStars,
    Field(discriminator="action"),
]
Operation = ReadOperation | WriteOperation
_operation = TypeAdapter(Operation)
_read = TypeAdapter(ReadOperation)
_write = TypeAdapter(WriteOperation)


def parse_operation(text: str, *, write: bool) -> Operation:
    return (_write if write else _read).validate_python(
        json.loads(text, object_pairs_hook=_unique_members),
    )


def canonical_operation(operation: Operation) -> str:
    return json.dumps(
        operation.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, allow_nan=False,
    )


def _unique_members(pairs: list[tuple[str, object]]) -> dict[str, object]:
    record = dict(pairs)
    if len(record) != len(pairs):
        raise ValueError("duplicate operation field")
    return record


def command_matches(text: str, account_id: int, operation: Operation) -> bool:
    for command in OWNER_COMMAND_PREFIXES:
        prefix = f"{command}{account_id} "
        if text.startswith(prefix):
            break
    else:
        return False
    try:
        raw = json.loads(text[len(prefix):], object_pairs_hook=_unique_members)
        proposed = _operation.validate_python(raw)
        return canonical_operation(proposed) == canonical_operation(operation)
    except (ValueError, RecursionError):
        return False


class OperationResult(BaseModel):
    action: str
    state: Literal["observed", "verified", "unconfirmed", "acknowledged"]
    data: dict[str, object] = Field(default_factory=dict)
    content_kind: Literal["untrusted_telegram_data"] = "untrusted_telegram_data"
