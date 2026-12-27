from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

MAX_MESSAGES = 20
MAX_MESSAGE_ID = 2**31 - 1
ChatID = Annotated[int, Field(strict=True, ge=-(2**63), le=2**63 - 1)]


class Message(BaseModel):
    id: int
    date: datetime
    outgoing: bool
    text: str
    links: tuple[str, ...] = Field(default=(), exclude=True)


class Status(BaseModel):
    chat_id: ChatID
    first_id: int
    last_id: int


class Fragment(BaseModel):
    chat_id: ChatID
    content_kind: Literal["untrusted_message_data"] = "untrusted_message_data"
    messages: list[Message]


class MessageDelivery(BaseModel):
    chat_id: ChatID
    message_id: int
    reply_to: int
