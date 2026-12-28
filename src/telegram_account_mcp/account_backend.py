import json
import os
import re
import stat
from base64 import b64decode, b64encode
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import BytesIO
from secrets import token_hex

from telethon import functions as fn, types as tl, utils

from .account_contract import (
    MAX_ATTACHMENT_BYTES, MAX_LOCAL_ATTACHMENT_BYTES, AccountInfo, Archive, BotButton, Calls, ChatInfo, Contact, Delete,
    Dialogs, Draft, Edit, Events, Forward, History, LastSeenPrivacy, MarkRead, Membership,
    MessageInfo, MiniApp, Notifications, OperationResult, Participants, PayStars, Pin, PollCreate,
    PollVote, Profile, Reaction, RemoveContact, RenameChat, Reschedule, ResolveChat,
    SaveAttachment, ScheduledChange, Send, Session, SingleReadOperation, Story, WriteOperation,
)
from .contract import MAX_MESSAGES
from .read_intent import ReadIntent, ReadTargetUnverified
from .service import message_links
from .telegram_limits import GuardedTelegramClient, media_submitted

_PRIVACY_NAMES = {
    tl.PrivacyValueAllowAll: "everyone",
    tl.PrivacyValueAllowContacts: "contacts",
    tl.PrivacyValueDisallowAll: "nobody",
}
_PRIVACY_RULES = {
    "everyone": (tl.InputPrivacyValueAllowAll,),
    "contacts": (tl.InputPrivacyValueAllowContacts, tl.InputPrivacyValueDisallowAll),
    "nobody": (tl.InputPrivacyValueDisallowAll,),
}


class OperationRejected(Exception):
    """The preconditions failed before the effect was submitted."""


class DialogNotFound(OperationRejected):
    """The resolved peer has no observed dialog in the authenticated account."""


def _fingerprint(*fields: object) -> str:
    value = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
    return sha256(value.encode("utf-8")).hexdigest()


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _attachment_info(message) -> dict | None:
    file = message.file
    if file is None:
        return None
    return {"filename": file.name, "mime_type": file.mime_type, "size": file.size}


def _message_info(message) -> dict:
    reply = message.reply_to_msg_id
    date = _iso(message.date)
    file = _attachment_info(message)
    identity = getattr(message.media, "document", None) or getattr(message.media, "photo", None)
    fingerprint = _fingerprint(
        message.chat_id, message.id, message.message, date, _iso(message.edit_date), reply,
        getattr(identity, "id", None), file,
    )
    return {
        "id": message.id, "chat_id": message.chat_id, "text": message.message or "",
        "date": date, "reply_to": reply, "outgoing": bool(message.out), "attachment": file,
        "sha256": fingerprint,
    }


def _event_info(message) -> dict:
    return {
        **_message_info(message),
        "sender_id": message.sender_id,
        "kind": "service" if isinstance(message, tl.MessageService) else "message",
        "links": list(message_links(message)),
    }


def _entity_info(entity) -> dict:
    return {
        "id": utils.get_peer_id(entity), "name": utils.get_display_name(entity),
        "username": getattr(entity, "username", None), "bot": bool(getattr(entity, "bot", False)),
    }


def _poll_info(poll) -> dict:
    options = [answer.text.text for answer in poll.answers]
    fingerprint = _fingerprint(
        poll.id, poll.question.text, bool(poll.closed),
        [(answer.text.text, answer.option.hex()) for answer in poll.answers],
    )
    return {"question": poll.question.text, "options": options, "sha256": fingerprint}


def _buttons(message) -> list[dict]:
    if not isinstance(message.reply_markup, tl.ReplyInlineMarkup):
        return []
    result = []
    for row_index, row in enumerate(message.reply_markup.rows):
        for column, button in enumerate(row.buttons):
            if not isinstance(button.type, tl.InlineButtonTypeCallback):
                continue
            if button.type.requires_password:
                continue
            result.append({
                "row": row_index, "column": column, "text": button.text,
                "data": button.type.data,
                "sha256": _fingerprint(message.chat_id, message.id, row_index, column,
                                       button.text, button.type.data.hex()),
            })
    return result


def _match_message(message, chat_id: int, message_id: int | None = None) -> bool:
    return (
        message is not None and message.chat_id == chat_id
        and (message_id is None or message.id == message_id)
    )


def _acknowledged(action: str, **data) -> OperationResult:
    return OperationResult(action=action, state="acknowledged", data=data)


def _checked(action: str, verified: bool, **data) -> OperationResult:
    return OperationResult(
        action=action, state="verified" if verified else "unconfirmed", data=data,
    )


class AccountBackend:
    def __init__(self, client, retain_message=None, transfer_directory=None):
        self.client = client
        self.retain_message = retain_message
        self.transfer_directory = transfer_directory
        self.effect_submitted = False

    async def _effect(self, call):
        self.effect_submitted = True
        return await call

    async def _media_effect(self, call):
        if not isinstance(self.client, GuardedTelegramClient):
            return await self._effect(call)
        marker = media_submitted.set(False)
        try:
            return await self._effect(call)
        finally:
            self.effect_submitted = media_submitted.get()
            media_submitted.reset(marker)

    def _retain(self, message_id: int) -> None:
        if self.retain_message is not None:
            self.retain_message(message_id)

    async def peer(self, chat_id: int):
        if not chat_id:
            raise OperationRejected
        peer = await self.client.get_input_entity(chat_id)
        if utils.get_peer_id(peer) != chat_id:
            raise OperationRejected
        return peer

    async def message(self, peer, chat_id: int, message_id: int, *, required: bool = True):
        message = await self.client.get_messages(peer, ids=message_id)
        if message is None and not required:
            return None
        if not _match_message(message, chat_id, message_id):
            raise OperationRejected
        return message

    async def scheduled(self, peer, chat_id: int, message_id: int):
        response = await self.client(fn.messages.GetScheduledMessagesRequest(peer, [message_id]))
        return next((item for item in response.messages
                     if not isinstance(item, tl.MessageEmpty)
                     and _match_message(item, chat_id, message_id)), None)

    async def _notify_settings(self, peer) -> tl.PeerNotifySettings:
        return await self.client(fn.account.GetNotifySettingsRequest(tl.InputNotifyPeer(peer)))

    async def _attachment(self, item, size: int | None, *, thumb=None) -> dict:
        payload = await self._download(item, size, MAX_ATTACHMENT_BYTES, thumb=thumb)
        return {"content_base64": b64encode(payload).decode("ascii"), "bytes": len(payload),
                "sha256": sha256(payload).hexdigest()}

    async def _download(self, item, size: int | None, limit: int, *, thumb=None) -> bytes:
        if size is None or not 0 < size <= limit:
            raise OperationRejected
        payload = await self.client.download_media(item, file=bytes, thumb=thumb)
        if not isinstance(payload, bytes) or len(payload) != size:
            raise OperationRejected
        return payload

    @contextmanager
    def _transfer_handle(self):
        if self.transfer_directory is None:
            raise OperationRejected
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
        directory = os.open(self.transfer_directory, flags)
        try:
            info = os.fstat(directory)
            if info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise OperationRejected
            yield directory
        finally:
            os.close(directory)

    def _upload(self, inline, local) -> tuple[str, bytes] | None:
        if inline is not None and local is not None:
            raise OperationRejected
        if inline is not None:
            return inline.filename, b64decode(inline.content_base64)
        if local is None:
            return None
        with self._transfer_handle() as directory:
            handle = os.open(local.filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                             dir_fd=directory)
            with os.fdopen(handle, "rb") as file:
                info = os.fstat(file.fileno())
                if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                        or info.st_mode & 0o077 or info.st_nlink != 1
                        or not 0 < info.st_size <= MAX_LOCAL_ATTACHMENT_BYTES):
                    raise OperationRejected
                data = file.read(MAX_LOCAL_ATTACHMENT_BYTES + 1)
        if len(data) != info.st_size or sha256(data).hexdigest() != local.sha256:
            raise OperationRejected
        return local.filename, data

    def _save_file(self, filename: str, data: bytes) -> str:
        with self._transfer_handle() as directory:
            staged = f".transfer-{token_hex(12)}"
            handle = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
            try:
                with os.fdopen(handle, "wb") as file:
                    file.write(data)
                    file.flush()
                    os.fsync(file.fileno())
                try:
                    os.link(staged, filename, src_dir_fd=directory, dst_dir_fd=directory)
                except FileExistsError:
                    raise OperationRejected from None
                self.effect_submitted = True
            finally:
                os.unlink(staged, dir_fd=directory)
        return sha256(data).hexdigest()

    async def read(
        self, op: SingleReadOperation, *, intent: ReadIntent | None = None, account_id: int = 0,
    ) -> OperationResult:
        if isinstance(op, AccountInfo):
            data = await self._account(op)
        elif isinstance(op, Dialogs):
            data = {"dialogs": [
                {"chat_id": dialog.id, "name": dialog.name, "unread": dialog.unread_count}
                async for dialog in self.client.iter_dialogs(limit=op.limit, folder=op.folder)
            ]}
        elif isinstance(op, ResolveChat):
            entity = await self.client.get_entity(f"@{op.username}")
            data = _entity_info(entity)
            if intent is not None:
                self._check_read_target(intent, data, account_id)
                dialog = await self._matching_dialog(utils.get_input_peer(entity), data["id"])
                if dialog is None or dialog.top_message <= 0:
                    raise DialogNotFound
                data["in_dialogs"] = True
                data["telegram_link"] = f"https://t.me/{op.username}"
        elif isinstance(op, MiniApp):
            bot = await self.client.get_entity(await self.peer(op.bot_id))
            if intent is not None:
                self._check_read_target(intent, _entity_info(bot), account_id)
            return await self._mini_app(op, bot)
        elif isinstance(op, Calls):
            response = await self.client(fn.messages.SearchRequest(
                peer=tl.InputPeerEmpty(), q="", filter=tl.InputMessagesFilterPhoneCalls(),
                min_date=None, max_date=None, offset_id=0, add_offset=0, limit=op.limit,
                max_id=0, min_id=0, hash=0,
            ))
            data = {"calls": [
                {"chat_id": item.chat_id, "date": _iso(item.date), "outgoing": bool(item.out),
                 "duration": item.action.duration, "video": bool(item.action.video)}
                for item in response.messages[:op.limit]
                if isinstance(getattr(item, "action", None), tl.MessageActionPhoneCall)
            ]}
        else:
            peer = await self.peer(op.chat_id)
            if intent is not None:
                data = _entity_info(await self.client.get_entity(peer))
                if data["id"] != op.chat_id:
                    raise PermissionError
                self._check_read_target(intent, data, account_id)
                if op.action == "chat":
                    return OperationResult(action=op.action, state="observed", data=data)
            data = await self._read_chat(op, peer, account_id=account_id)
        return OperationResult(action=op.action, state="observed", data=data)

    @staticmethod
    def _check_read_target(intent: ReadIntent, data: dict, account_id: int) -> None:
        if not intent.identifies(
            entity_id=data["id"], account_id=account_id, username=data["username"], name=data["name"],
        ):
            raise ReadTargetUnverified

    async def _account(self, op: AccountInfo) -> dict:
        match op.action:
            case "account":
                return _entity_info(await self.client.get_me())
            case "sessions":
                response = await self.client(fn.account.GetAuthorizationsRequest())
                return {"sessions": [
                    {"session_id": item.hash, "current": bool(item.current),
                     "device": item.device_model, "app": item.app_name,
                     "last_seen": _iso(item.date_active)} for item in response.authorizations
                ]}
            case "contacts":
                response = await self.client(fn.contacts.GetContactsRequest(0))
                return {"contacts": [_entity_info(item) for item in response.users[:MAX_MESSAGES]],
                        "truncated": len(response.users) > MAX_MESSAGES}
            case "last_seen_privacy":
                return await self._privacy()
            case "stars_balance":
                response = await self.client(fn.payments.GetStarsStatusRequest(tl.InputPeerSelf()))
                if not isinstance(response.balance, tl.StarsAmount):
                    raise OperationRejected
                return {"stars": response.balance.amount, "nanos": response.balance.nanos}
            case "stars_subscriptions":
                response = await self.client(fn.payments.GetStarsSubscriptionsRequest(tl.InputPeerSelf(), ""))
                items = response.subscriptions or []
                return {"subscriptions": [
                    {"recipient_id": utils.get_peer_id(item.peer), "title": item.title,
                     "stars": item.pricing.amount, "period_seconds": item.pricing.period,
                     "until": _iso(item.until_date), "canceled": bool(item.canceled)}
                    for item in items[:MAX_MESSAGES]
                ], "truncated": len(items) > MAX_MESSAGES or bool(response.subscriptions_next_offset)}
        raise OperationRejected

    async def _privacy(self) -> dict:
        response = await self.client(fn.account.GetPrivacyRequest(tl.InputPrivacyKeyStatusTimestamp()))
        rules = [_PRIVACY_NAMES.get(type(rule), "custom") for rule in response.rules]
        base = {
            ("everyone",): "everyone",
            ("contacts",): "contacts",
            ("contacts", "nobody"): "contacts",
            ("nobody",): "nobody",
        }.get(tuple(rules))
        return {"audience": base, "custom_rules": base is None, "sha256": _fingerprint(rules)}

    async def _read_chat(self, op, peer, *, account_id: int) -> dict:
        if isinstance(op, History):
            return await self._history(op, peer)
        if isinstance(op, Events):
            if not account_id:
                account = await self.client.get_me()
                if account is None:
                    raise PermissionError
                account_id = account.id
            matching = [
                _event_info(item) async for item in self.client.iter_messages(
                    peer, min_id=op.after_id, reverse=True, limit=op.limit + 1,
                )
                if _match_message(item, op.chat_id) and item.id > op.after_id
            ]
            page = matching[:op.limit]
            return {
                "account_id": account_id, "chat_id": op.chat_id,
                "events": page, "next_after_id": page[-1]["id"] if page else op.after_id,
                "has_more": len(matching) > op.limit,
            }
        if isinstance(op, Participants):
            if op.action == "topics":
                response = await self.client(fn.messages.GetForumTopicsRequest(
                    peer, None, 0, 0, op.limit, q=op.search,
                ))
                return {"topics": [{"id": item.id, "title": item.title}
                                   for item in response.topics if isinstance(item, tl.ForumTopic)]}
            return {"participants": [
                _entity_info(user) async for user in self.client.iter_participants(
                    peer, limit=op.limit, search=op.search or "",
                )
            ]}
        if isinstance(op, Story):
            response = await self.client(fn.stories.GetStoriesByIDRequest(peer, [op.story_id]))
            story = next((item for item in response.stories
                          if isinstance(item, tl.StoryItem) and item.id == op.story_id), None)
            if story is None:
                raise OperationRejected
            if op.action == "story_attachment":
                if story.noforwards:
                    raise OperationRejected
                document = getattr(story.media, "document", None)
                if isinstance(document, tl.Document):
                    return await self._attachment(story.media, document.size)
                photo = getattr(story.media, "photo", None)
                if isinstance(photo, tl.Photo):
                    sizes = [item for item in photo.sizes if isinstance(item, tl.PhotoSize)]
                    if sizes:
                        selected = max(sizes, key=lambda item: item.w * item.h)
                        return await self._attachment(story.media, selected.size, thumb=selected)
                raise OperationRejected
            return self._story_info(story)
        if isinstance(op, ChatInfo):
            match op.action:
                case "chat":
                    return _entity_info(await self.client.get_entity(peer))
                case "notifications":
                    settings = await self._notify_settings(peer)
                    return {"mute_until": _iso(settings.mute_until), "silent": settings.silent,
                            "show_previews": settings.show_previews}
                case "stories":
                    response = await self.client(fn.stories.GetPeerStoriesRequest(peer))
                    stories = response.stories.stories
                    return {"stories": [self._story_info(item)
                                        for item in stories[:MAX_MESSAGES]
                                        if isinstance(item, tl.StoryItem)],
                            "truncated": len(stories) > MAX_MESSAGES}
        if isinstance(op, MessageInfo):
            return await self._read_message(op, peer)
        raise OperationRejected

    @staticmethod
    def _story_info(story) -> dict:
        return {"id": story.id, "date": _iso(story.date), "expires_at": _iso(story.expire_date),
                "caption": story.caption}

    async def _history(self, op: History, peer) -> dict:
        scheduled = op.action == "scheduled"
        if (scheduled and (op.search is not None or op.thread_id is not None)
                or op.search is not None and op.thread_id is not None
                or op.before_date is not None and op.after_date is not None
                and op.before_date <= op.after_date):
            raise OperationRejected
        if op.thread_id is not None:
            await self.message(peer, op.chat_id, op.thread_id)
        if scheduled:
            response = await self.client(fn.messages.GetScheduledHistoryRequest(peer, hash=0))
            selected = sorted(
                (item for item in response.messages if isinstance(item, tl.Message)
                 and _match_message(item, op.chat_id)
                 and (op.before_id is None or item.id < op.before_id)
                 and (op.before_date is None or item.date < op.before_date)
                 and (op.after_date is None or item.date >= op.after_date)),
                key=lambda item: item.id, reverse=True,
            )
            page = selected[:op.limit]
            return {"messages": [_message_info(item) for item in page],
                    "next_before_id": page[-1].id if len(selected) > op.limit else None}
        messages = []
        next_before_id = None
        scanned = 0
        async for message in self.client.iter_messages(
            peer, limit=op.limit + 1, offset_id=op.before_id or 0,
            offset_date=op.before_date, search=op.search, reply_to=op.thread_id,
        ):
            if not _match_message(message, op.chat_id):
                continue
            scanned += 1
            if scanned > op.limit:
                break
            next_before_id = message.id
            if (op.before_id is not None and message.id >= op.before_id
                    or op.before_date is not None and message.date >= op.before_date
                    or op.after_date is not None and message.date < op.after_date):
                continue
            messages.append(_message_info(message))
        return {"messages": messages,
                "next_before_id": next_before_id if scanned > op.limit else None}

    async def _read_message(self, op: MessageInfo, peer) -> dict:
        item = await self.message(peer, op.chat_id, op.message_id)
        match op.action:
            case "message":
                return _message_info(item)
            case "attachment":
                if (item.file is None or item.noforwards or item.ttl_period
                        or getattr(item.media, "ttl_seconds", None)):
                    raise OperationRejected
                return _attachment_info(item) | await self._attachment(item, item.file.size)
            case "poll":
                if not isinstance(item.media, tl.MessageMediaPoll):
                    raise OperationRejected
                return _poll_info(item.media.poll)
            case "bot_buttons":
                return {"buttons": [
                    {key: value for key, value in button.items() if key != "data"}
                    for button in _buttons(item)
                ]}
            case "payment_quote":
                _, _, quote = await self._payment_form(peer, item)
                return quote
        raise OperationRejected

    async def _payment_form(self, peer, item):
        if not isinstance(item.media, tl.MessageMediaInvoice):
            raise OperationRejected
        invoice = tl.InputInvoiceMessage(peer, item.id)
        form = await self.client(fn.payments.GetPaymentFormRequest(invoice))
        if not isinstance(form, tl.payments.PaymentFormStars):
            raise OperationRejected
        total = sum(price.amount for price in form.invoice.prices)
        if (form.invoice.currency != "XTR" or item.media.currency != "XTR"
                or total <= 0 or item.media.total_amount != total
                or form.invoice.test or item.media.test
                or getattr(form.invoice, "subscription_period", None)
                or getattr(form.invoice, "recurring", False)):
            raise OperationRejected
        return invoice, form, {"currency": "XTR", "stars": total, "recipient_id": form.bot_id,
                               "invoice_message_id": item.id, "title": form.title}

    async def write(self, op: WriteOperation) -> OperationResult:
        if isinstance(op, (Profile, LastSeenPrivacy, Session)):
            return await self._write_account(op)
        peer = await self.peer(op.chat_id)
        if isinstance(op, Send):
            return await self._send(op, peer)
        if isinstance(op, (ScheduledChange, Reschedule)):
            return await self._change_scheduled(op, peer)
        if isinstance(op, SaveAttachment):
            item = await self.message(peer, op.chat_id, op.message_id)
            if (item.file is None or item.noforwards or item.ttl_period
                    or getattr(item.media, "ttl_seconds", None)
                    or _message_info(item)["sha256"] != op.expected_sha256):
                raise OperationRejected
            data = await self._download(item, item.file.size, MAX_LOCAL_ATTACHMENT_BYTES)
            digest = self._save_file(op.filename, data)
            return _checked(op.action, True, filename=op.filename, sha256=digest, bytes=len(data))
        if isinstance(op, (Edit, Delete, Forward, Pin, MarkRead, Reaction, PollVote, BotButton, PayStars)):
            item = await self.message(peer, op.chat_id, op.message_id)
            return await self._write_message(op, peer, item)
        return await self._write_chat(op, peer)

    async def _write_account(self, op: Profile | LastSeenPrivacy | Session) -> OperationResult:
        if isinstance(op, Profile):
            if all(value is None for value in (op.first_name, op.last_name, op.about)):
                raise OperationRejected
            updated = await self._effect(self.client(fn.account.UpdateProfileRequest(
                first_name=op.first_name, last_name=op.last_name, about=op.about,
            )))
            return _acknowledged(op.action, account_id=updated.id)
        if isinstance(op, LastSeenPrivacy):
            current = await self._privacy()
            if current["custom_rules"] or current["sha256"] != op.expected_sha256:
                raise OperationRejected
            await self._effect(self.client(fn.account.SetPrivacyRequest(
                tl.InputPrivacyKeyStatusTimestamp(), [rule() for rule in _PRIVACY_RULES[op.audience]],
            )))
            observed = await self._privacy()
            return _checked(op.action, observed["audience"] == op.audience, audience=op.audience)
        response = await self.client(fn.account.GetAuthorizationsRequest())
        match = next((item for item in response.authorizations if item.hash == op.session_id), None)
        if match is None or match.current:
            raise OperationRejected
        await self._effect(self.client(fn.account.ResetAuthorizationRequest(op.session_id)))
        response = await self.client(fn.account.GetAuthorizationsRequest())
        return _checked(op.action, all(item.hash != op.session_id for item in response.authorizations),
                        session_id=op.session_id)

    @staticmethod
    def _future(when: datetime | None) -> None:
        if when is not None and (when.microsecond or when.timestamp() >= 2**31 - 2
                                 or when <= datetime.now(UTC) + timedelta(seconds=30)):
            raise OperationRejected

    async def _send(self, op: Send, peer) -> OperationResult:
        attachment = self._upload(op.attachment, op.local_attachment)
        if not op.text.strip() and attachment is None:
            raise OperationRejected
        if op.reply_to is not None:
            await self.message(peer, op.chat_id, op.reply_to)
        self._future(op.scheduled_at)
        if attachment is None:
            sent = await self._effect(self.client.send_message(
                peer, op.text, parse_mode=None, link_preview=False, reply_to=op.reply_to,
                schedule=op.scheduled_at,
            ))
        else:
            filename, data = attachment
            sent = await self._media_effect(self.client.send_file(
                peer, BytesIO(data), caption=op.text,
                parse_mode=None, force_document=True, reply_to=op.reply_to, schedule=op.scheduled_at,
                attributes=[tl.DocumentAttributeFilename(filename)],
            ))
        if not _match_message(sent, op.chat_id):
            return _checked(op.action, False)
        self._retain(sent.id)
        return await self._verify_sent(op, peer, sent.id)

    async def _verify_sent(self, op: Send, peer, message_id: int) -> OperationResult:
        if op.scheduled_at is None:
            item = await self.message(peer, op.chat_id, message_id, required=False)
        else:
            item = await self.scheduled(peer, op.chat_id, message_id)
        verified = (
            item is not None and bool(item.out) and (item.message or "") == op.text
            and item.reply_to_msg_id == op.reply_to
            and (op.scheduled_at is None or item.date == op.scheduled_at)
        )
        attachment = op.attachment or op.local_attachment
        if verified and attachment is not None:
            verified = await self._attachment_matches(item, attachment)
        if verified and attachment is None:
            verified = item.file is None
        if verified and op.scheduled_at is not None:
            return _checked(op.action, True, message_id=message_id, scheduled_sha256=_message_info(item)["sha256"])
        return _checked(op.action, verified, message_id=message_id)

    async def _attachment_matches(self, item, attachment) -> bool:
        if item.file is None or item.file.name != attachment.filename:
            return False
        if hasattr(attachment, "content_base64"):
            expected = b64decode(attachment.content_base64)
            return item.file.size == len(expected) and await self._download(
                item, item.file.size, len(expected),
            ) == expected
        data = await self._download(item, item.file.size, MAX_LOCAL_ATTACHMENT_BYTES)
        return sha256(data).hexdigest() == attachment.sha256

    async def _verify_forward(self, op: Forward, peer, message_id: int) -> OperationResult:
        if op.scheduled_at is not None:
            queued = await self.scheduled(peer, op.to_chat_id, message_id)
            if queued is not None and queued.date == op.scheduled_at:
                return _checked(op.action, True, message_id=message_id,
                                scheduled_sha256=_message_info(queued)["sha256"])
            return _checked(op.action, False, message_id=message_id)
        found = await self.message(peer, op.to_chat_id, message_id, required=False)
        return _checked(op.action, found is not None and bool(found.out), message_id=message_id)

    async def reconcile(self, op: WriteOperation, message_id: int | None) -> OperationResult:
        if isinstance(op, Send) and message_id is not None:
            return await self._verify_sent(op, await self.peer(op.chat_id), message_id)
        if isinstance(op, Forward) and message_id is not None:
            return await self._verify_forward(op, await self.peer(op.to_chat_id), message_id)
        if isinstance(op, PollCreate) and message_id is not None:
            return await self._verify_poll(op, await self.peer(op.chat_id), message_id)
        if isinstance(op, PayStars):
            return await self._verify_payment(op, await self.peer(op.chat_id))
        if isinstance(op, Delete):
            peer = await self.peer(op.chat_id)
            fresh = await self.message(peer, op.chat_id, op.message_id, required=False)
            if fresh is None:
                self._retain(op.message_id)
                return _checked(op.action, True, message_id=op.message_id)
            return await self._delete(op, peer, fresh)
        if isinstance(op, (Edit, Pin)):
            peer = await self.peer(op.chat_id)
            fresh = await self.message(peer, op.chat_id, op.message_id, required=False)
            if isinstance(op, Pin):
                verified = fresh is not None and bool(fresh.pinned) == (op.action == "pin")
            else:
                verified = fresh is not None and bool(fresh.out) and fresh.message == op.text
                attachment = op.attachment or op.local_attachment
                if verified and attachment is not None:
                    verified = await self._attachment_matches(fresh, attachment)
            return _checked(op.action, verified, message_id=op.message_id)
        if isinstance(op, Reschedule):
            return await self._verify_rescheduled(op, await self.peer(op.chat_id))
        if isinstance(op, ScheduledChange) and op.action == "cancel_scheduled":
            peer = await self.peer(op.chat_id)
            return _checked(op.action, await self.scheduled(peer, op.chat_id, op.message_id) is None,
                            scheduled_message_id=op.message_id)
        if isinstance(op, ScheduledChange) and op.action == "send_scheduled" and message_id is not None:
            return await self._verify_scheduled_delivery(op, await self.peer(op.chat_id), message_id)
        if isinstance(op, (Draft, MarkRead)):
            return await self._verify_dialog_change(op, await self.peer(op.chat_id))
        if isinstance(op, Notifications):
            return await self._verify_notifications(op, await self.peer(op.chat_id))
        if isinstance(op, Reaction):
            return await self._verify_reaction(op, await self.peer(op.chat_id))
        return _checked(op.action, False)

    async def _delete(self, op: Delete, peer, item) -> OperationResult:
        if _message_info(item)["sha256"] != op.expected_sha256:
            raise OperationRejected
        if isinstance(peer, (tl.InputPeerChannel, tl.InputPeerChannelFromMessage)):
            if not op.for_everyone:
                raise OperationRejected
            request = fn.channels.DeleteMessagesRequest(utils.get_input_channel(peer), [item.id])
        elif isinstance(peer, (tl.InputPeerUser, tl.InputPeerUserFromMessage, tl.InputPeerChat)):
            request = fn.messages.DeleteMessagesRequest([item.id], revoke=op.for_everyone)
        else:
            raise OperationRejected
        await self._effect(self.client(request))
        remaining = await self.message(peer, op.chat_id, item.id, required=False)
        if remaining is None:
            self._retain(item.id)
        return _checked(op.action, remaining is None, message_id=item.id)

    async def _change_scheduled(self, op: ScheduledChange | Reschedule, peer) -> OperationResult:
        item = await self.scheduled(peer, op.chat_id, op.message_id)
        if item is None or _message_info(item)["sha256"] != op.expected_sha256:
            raise OperationRejected
        if isinstance(op, Reschedule):
            self._future(op.scheduled_at)
            await self._effect(self.client(fn.messages.EditMessageRequest(
                peer, item.id, schedule_date=op.scheduled_at,
            )))
            return await self._verify_rescheduled(op, peer)
        if op.action == "send_scheduled":
            result = await self._effect(self.client(fn.messages.SendScheduledMessagesRequest(peer, [item.id])))
            updates = (result.update,) if isinstance(result, tl.UpdateShort) else getattr(result, "updates", ())
            delivered_ids = set()
            for update in updates:
                if (
                    not isinstance(update, tl.UpdateDeleteScheduledMessages)
                    or utils.get_peer_id(update.peer) != op.chat_id
                ):
                    continue
                sent = update.sent_messages
                if sent is not None and len(update.messages) == len(sent):
                    delivered_ids.update(
                        delivered for scheduled, delivered in zip(update.messages, sent, strict=True)
                        if scheduled == item.id and delivered > 0
                    )
            if len(delivered_ids) != 1:
                return _acknowledged(op.action, scheduled_message_id=item.id)
            delivered_id = delivered_ids.pop()
            self._retain(delivered_id)
            return await self._verify_scheduled_delivery(op, peer, delivered_id)
        await self._effect(self.client(fn.messages.DeleteScheduledMessagesRequest(peer, [item.id])))
        return _checked(op.action, await self.scheduled(peer, op.chat_id, item.id) is None,
                        scheduled_message_id=item.id)

    async def _verify_rescheduled(self, op: Reschedule, peer) -> OperationResult:
        queued = await self.scheduled(peer, op.chat_id, op.message_id)
        if queued is None or queued.date != op.scheduled_at:
            return _checked(op.action, False, scheduled_message_id=op.message_id)
        return _checked(op.action, True, scheduled_message_id=op.message_id,
                        scheduled_sha256=_message_info(queued)["sha256"])

    async def _verify_scheduled_delivery(self, op: ScheduledChange, peer, message_id: int) -> OperationResult:
        delivered = await self.message(peer, op.chat_id, message_id, required=False)
        queued = await self.scheduled(peer, op.chat_id, op.message_id)
        # The delivery ID is taken from Telegram's scheduled-to-history mapping.
        return _checked(op.action, isinstance(delivered, tl.Message) and bool(delivered.out),
                        scheduled_message_id=op.message_id, message_id=message_id,
                        queue_entry_present=queued is not None)

    async def _write_message(self, op, peer, item) -> OperationResult:
        if isinstance(op, Edit):
            if not item.out or (item.message or "") != op.expected_text:
                raise OperationRejected
            attachment = self._upload(op.attachment, op.local_attachment)
            if attachment is not None and op.expected_sha256 != _message_info(item)["sha256"]:
                raise OperationRejected
            options = {}
            if attachment is not None:
                filename, data = attachment
                options = {"file": BytesIO(data), "force_document": True,
                           "attributes": [tl.DocumentAttributeFilename(filename)]}
            edit = self._media_effect if attachment is not None else self._effect
            await edit(self.client.edit_message(
                peer, item.id, op.text, parse_mode=None, link_preview=False, **options,
            ))
            edited = await self.message(peer, op.chat_id, item.id, required=False)
            verified = edited is not None and bool(edited.out) and edited.message == op.text
            if verified and attachment is not None:
                verified = await self._attachment_matches(edited, op.attachment or op.local_attachment)
            return _checked(op.action, verified, message_id=item.id)
        if isinstance(op, Delete):
            return await self._delete(op, peer, item)
        if isinstance(op, Forward):
            if _message_info(item)["sha256"] != op.expected_sha256:
                raise OperationRejected
            destination = await self.peer(op.to_chat_id)
            self._future(op.scheduled_at)
            result = await self._effect(self.client.forward_messages(
                destination, item.id, from_peer=peer, schedule=op.scheduled_at,
            ))
            if not _match_message(result, op.to_chat_id):
                return _checked(op.action, False)
            self._retain(result.id)
            return await self._verify_forward(op, destination, result.id)
        if isinstance(op, Reaction):
            reaction = [] if op.emoji is None else [tl.ReactionEmoji(op.emoji)]
            await self._effect(self.client(fn.messages.SendReactionRequest(peer, item.id, reaction=reaction)))
            return await self._verify_reaction(op, peer)
        elif isinstance(op, Pin):
            if not isinstance(peer, tl.InputPeerUser) and not op.both_sides:
                raise OperationRejected
            await self._effect(self.client(fn.messages.UpdatePinnedMessageRequest(
                peer, item.id, silent=not op.notify, unpin=op.action == "unpin",
                pm_oneside=not op.both_sides,
            )))
            fresh = await self.message(peer, op.chat_id, item.id, required=False)
            return _checked(op.action, fresh is not None and bool(fresh.pinned) == (op.action == "pin"),
                            message_id=item.id)
        elif isinstance(op, MarkRead):
            if not await self._effect(self.client.send_read_acknowledge(peer, max_id=item.id)):
                return _checked(op.action, False, message_id=item.id)
            return await self._verify_dialog_change(op, peer)
        elif isinstance(op, PollVote):
            await self._vote(op, peer, item)
        elif isinstance(op, BotButton):
            return await self._press(op, peer, item)
        elif isinstance(op, PayStars):
            return await self._pay(op, peer, item)
        else:
            raise OperationRejected
        return _acknowledged(op.action, message_id=item.id)

    async def _verify_reaction(self, op: Reaction, peer) -> OperationResult:
        item = await self.message(peer, op.chat_id, op.message_id, required=False)
        if not isinstance(item, tl.Message) or (item.reactions is not None and item.reactions.min):
            return _checked(op.action, False, message_id=op.message_id)
        chosen = [] if item.reactions is None else [
            reaction.reaction for reaction in item.reactions.results if reaction.chosen_order is not None
        ]
        expected = [] if op.emoji is None else [tl.ReactionEmoji(op.emoji)]
        return _checked(op.action, chosen == expected, message_id=op.message_id)

    async def _vote(self, op: PollVote, peer, item) -> None:
        if not isinstance(item.media, tl.MessageMediaPoll):
            raise OperationRejected
        poll = item.media.poll
        if poll.closed or _poll_info(poll)["sha256"] != op.poll_sha256:
            raise OperationRejected
        if len(set(op.options)) != len(op.options) or len(op.options) > 1 and not poll.multiple_choice:
            raise OperationRejected
        choices = []
        for selected in op.options:
            matches = [answer.option for answer in poll.answers if answer.text.text == selected]
            if len(matches) != 1:
                raise OperationRejected
            choices.append(matches[0])
        await self._effect(self.client(fn.messages.SendVoteRequest(peer, item.id, choices)))

    async def _press(self, op: BotButton, peer, item) -> OperationResult:
        button = next((choice for choice in _buttons(item) if
                       choice["row"] == op.row and choice["column"] == op.column
                       and choice["sha256"] == op.button_sha256), None)
        if button is None:
            raise OperationRejected
        answer = await self._effect(self.client(fn.messages.GetBotCallbackAnswerRequest(
            peer, item.id, data=button["data"],
        )))
        return _acknowledged(op.action, message_id=item.id, alert=bool(answer.alert))

    async def _pay(self, op: PayStars, peer, item) -> OperationResult:
        if item.media is not None and getattr(item.media, "receipt_msg_id", None) is not None:
            raise OperationRejected
        invoice, form, quote = await self._payment_form(peer, item)
        if quote["stars"] != op.stars or quote["recipient_id"] != op.recipient_id:
            raise OperationRejected
        result = await self._effect(self.client(fn.payments.SendStarsFormRequest(form.form_id, invoice)))
        if not isinstance(result, tl.payments.PaymentResult):
            return _checked(op.action, False)
        return await self._verify_payment(op, peer)

    async def _verify_payment(self, op: PayStars, peer) -> OperationResult:
        fresh = await self.message(peer, op.chat_id, op.message_id, required=False)
        receipt_id = getattr(getattr(fresh, "media", None), "receipt_msg_id", None)
        if receipt_id is None:
            return _checked(op.action, False)
        receipt = await self.client(fn.payments.GetPaymentReceiptRequest(peer, receipt_id))
        return _checked(
            op.action, isinstance(receipt, tl.payments.PaymentReceiptStars)
            and receipt.bot_id == op.recipient_id and receipt.currency == "XTR"
            and receipt.total_amount == op.stars,
            receipt_message_id=receipt_id,
        )

    async def _write_chat(self, op, peer) -> OperationResult:
        if isinstance(op, Archive):
            await self._effect(self.client.edit_folder(peer, folder=1 if op.action == "archive" else 0))
        elif isinstance(op, Notifications):
            changed = await self._effect(self.client(fn.account.UpdateNotifySettingsRequest(
                tl.InputNotifyPeer(peer), tl.InputPeerNotifySettings(mute_until=op.mute_until),
            )))
            if changed is False:
                return _checked(op.action, False)
            return await self._verify_notifications(op, peer)
        elif isinstance(op, Membership):
            if await self._membership(op, peer) is False:
                return _checked(op.action, False)
        elif isinstance(op, (Contact, RemoveContact)):
            user = utils.get_input_user(peer)
            if isinstance(op, Contact):
                await self._effect(self.client(fn.contacts.AddContactRequest(
                    user, op.first_name, op.last_name, "", add_phone_privacy_exception=False,
                )))
            else:
                await self._effect(self.client(fn.contacts.DeleteContactsRequest([user])))
        elif isinstance(op, RenameChat):
            if isinstance(peer, tl.InputPeerChat):
                await self._effect(self.client(fn.messages.EditChatTitleRequest(peer.chat_id, op.title)))
            else:
                channel = utils.get_input_channel(peer)
                await self._effect(self.client(fn.channels.EditTitleRequest(channel, op.title)))
            fresh = await self.client.get_entity(peer)
            return _checked(op.action, getattr(fresh, "title", None) == op.title, chat_id=op.chat_id)
        elif isinstance(op, Draft):
            if op.reply_to is not None:
                await self.message(peer, op.chat_id, op.reply_to)
            reply_to = None if op.reply_to is None else tl.InputReplyToMessage(op.reply_to)
            if not await self._effect(self.client(fn.messages.SaveDraftRequest(
                peer, op.text, reply_to=reply_to, no_webpage=True,
            ))):
                return _checked(op.action, False)
            return await self._verify_dialog_change(op, peer)
        elif isinstance(op, PollCreate):
            return await self._create_poll(op, peer)
        else:
            raise OperationRejected
        return _acknowledged(op.action, chat_id=op.chat_id)

    async def _verify_notifications(self, op: Notifications, peer) -> OperationResult:
        settings = await self._notify_settings(peer)
        return _checked(op.action, settings.mute_until == op.mute_until, chat_id=op.chat_id,
                        mute_until=_iso(settings.mute_until))

    async def _matching_dialog(self, peer, chat_id: int):
        result = await self.client(fn.messages.GetPeerDialogsRequest([tl.InputDialogPeer(peer)]))
        return next((item for item in result.dialogs
                     if isinstance(item, tl.Dialog) and utils.get_peer_id(item.peer) == chat_id), None)

    async def _verify_dialog_change(self, op: Draft | MarkRead, peer) -> OperationResult:
        dialog = await self._matching_dialog(peer, op.chat_id)
        if isinstance(op, MarkRead):
            seen = dialog.read_inbox_max_id if dialog is not None else None
            return _checked(op.action, seen is not None and seen >= op.message_id,
                            message_id=op.message_id, read_inbox_max_id=seen)
        if dialog is None:
            return _checked(op.action, False, chat_id=op.chat_id)
        draft = dialog.draft
        if isinstance(draft, tl.DraftMessage):
            reply = draft.reply_to
            matches_reply = reply is None if op.reply_to is None else (
                isinstance(reply, tl.InputReplyToMessage) and reply.reply_to_msg_id == op.reply_to
                and (reply.reply_to_peer_id is None or utils.get_peer_id(reply.reply_to_peer_id) == op.chat_id)
            )
            verified = draft.message == op.text and draft.media is None and matches_reply
        else:
            verified = (draft is None or isinstance(draft, tl.DraftMessageEmpty)) and not op.text and op.reply_to is None
        return _checked(op.action, verified, chat_id=op.chat_id)

    async def _membership(self, op: Membership, peer):
        match op.action:
            case "join_channel":
                request = fn.channels.JoinChannelRequest(utils.get_input_channel(peer))
            case "leave_channel":
                request = fn.channels.LeaveChannelRequest(utils.get_input_channel(peer))
            case "block":
                request = fn.contacts.BlockRequest(peer)
            case "unblock":
                request = fn.contacts.UnblockRequest(peer)
            case _:
                raise OperationRejected
        return await self._effect(self.client(request))

    async def _create_poll(self, op: PollCreate, peer) -> OperationResult:
        if any(not option.strip() for option in op.options) or len(set(op.options)) != len(op.options):
            raise OperationRejected
        poll = tl.Poll(
            id=0, question=tl.TextWithEntities(op.question, []), hash=0,
            answers=[tl.PollAnswer(tl.TextWithEntities(text, []), bytes([index]))
                     for index, text in enumerate(op.options)],
            public_voters=not op.anonymous, multiple_choice=op.multiple,
        )
        sent = await self._media_effect(self.client.send_file(peer, tl.InputMediaPoll(poll)))
        if not _match_message(sent, op.chat_id):
            return _checked(op.action, False)
        self._retain(sent.id)
        return await self._verify_poll(op, peer, sent.id)

    async def _verify_poll(self, op: PollCreate, peer, message_id: int) -> OperationResult:
        fresh = await self.message(peer, op.chat_id, message_id, required=False)
        media = getattr(fresh, "media", None)
        verified = (
            isinstance(media, tl.MessageMediaPoll) and media.poll.question.text == op.question
            and tuple(option.text.text for option in media.poll.answers) == op.options
            and bool(media.poll.public_voters) == (not op.anonymous)
            and bool(media.poll.multiple_choice) == op.multiple
        )
        return _checked(op.action, verified, message_id=message_id)

    async def _mini_app(self, op: MiniApp, bot) -> OperationResult:
        if not bot.bot or not re.fullmatch(r"[A-Za-z0-9_]{1,64}", bot.username or ""):
            raise OperationRejected
        response = await self.client(fn.messages.GetBotAppRequest(
            tl.InputBotAppShortName(utils.get_input_user(bot), op.short_name), hash=0,
        ))
        if not isinstance(response.app, tl.BotApp):
            raise OperationRejected
        if response.app.short_name != op.short_name:
            raise OperationRejected
        return OperationResult(action=op.action, state="observed", data={
            "bot_id": op.bot_id, "title": response.app.title,
            "telegram_link": f"https://t.me/{bot.username}/{op.short_name}",
            "requires_open_confirmation": bool(response.inactive),
            "requests_write_access": bool(response.request_write_access),
        })
