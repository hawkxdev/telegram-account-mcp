import asyncio
import fcntl
import math
import os
import sqlite3
import stat
import time
from contextlib import closing, contextmanager
from contextvars import ContextVar

from telethon import TelegramClient, errors, functions, utils
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER

media_submitted: ContextVar[bool] = ContextVar("media_submitted", default=False)


class TelegramRateLimited(RuntimeError):
    pass


class TelegramConnectionUnavailable(RuntimeError):
    pass


class TelegramLimits:
    def __init__(self, db):
        self.db = db
        self.lock = asyncio.Lock()
        self.failed = False
        self.next_send = 0.0
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS limits (next_at REAL, blocked_until REAL)")
            db.execute(
                "INSERT INTO limits SELECT 0, 0 WHERE NOT EXISTS (SELECT 1 FROM limits)"
            )

    @classmethod
    @contextmanager
    def beside_session(cls, session_path):
        directory = session_path.parent.stat()
        if directory.st_uid != os.getuid() or directory.st_mode & 0o077:
            raise ValueError("Expected a private Telegram session directory")
        path = session_path.with_suffix(".limits.sqlite3")
        with cls._private_file(path.with_suffix(".lock")) as fd:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise TelegramConnectionUnavailable("telegram_session_busy") from None
            with cls._private_file(path):
                pass
            with closing(sqlite3.connect(path)) as db:
                yield cls(db)

    @staticmethod
    @contextmanager
    def _private_file(path):
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or info.st_nlink != 1
            ):
                raise ValueError("Expected private Telegram limit state")
            yield fd
        finally:
            os.close(fd)

    def check(self):
        if self.failed:
            raise TelegramRateLimited("telegram_rate_state_unavailable")
        next_at, blocked_until = self.db.execute(
            "SELECT next_at, blocked_until FROM limits"
        ).fetchone()
        if blocked_until < 0:
            raise TelegramRateLimited("telegram_rate_blocked")
        remaining = math.ceil(blocked_until - time.time())
        if remaining > 0:
            raise TelegramRateLimited(f"telegram_rate_limited retry_after={remaining}")
        return next_at

    def guard_sender(self, sender):
        send = sender.send

        async def guarded_send(request, ordered=False):
            if utils.is_list_like(request):
                raise ValueError("Batched Telegram RPCs are unavailable")
            self.check()
            async with self.lock:
                while (delay := max(
                    self.check() - time.time(), self.next_send - time.monotonic(),
                )) > 0:
                    await asyncio.sleep(delay)
                with self.db:
                    self.db.execute("UPDATE limits SET next_at = ?", (time.time() + 1,))
                action = request
                while isinstance(action, (
                    functions.InvokeWithoutUpdatesRequest, functions.InvokeWithLayerRequest,
                )):
                    action = action.query
                media_write = isinstance(action, functions.messages.SendMediaRequest) or (
                    isinstance(action, functions.messages.EditMessageRequest) and action.media is not None
                )
                submission = media_submitted.set(True) if media_write else None
                self.next_send = time.monotonic() + 1
                try:
                    return await send(request, ordered=ordered)
                except (errors.FloodError, errors.PeerFloodError) as exc:
                    if submission is not None:
                        media_submitted.reset(submission)
                    seconds = getattr(exc, "seconds", None)
                    deadline = time.time() + max(1, seconds) if type(seconds) is int else -1
                    try:
                        with self.db:
                            self.db.execute("UPDATE limits SET blocked_until = ?", (deadline,))
                    except sqlite3.Error:
                        self.failed = True
                        raise TelegramRateLimited("telegram_rate_state_unavailable") from None
                    try:
                        self.check()
                    except TelegramRateLimited as limited:
                        raise limited from None
                    raise TelegramRateLimited("telegram_rate_limited retry_after=0") from None

        def dispatch(request, ordered=False):
            # The native sender starts its keepalive synchronously and ignores its future.
            if isinstance(request, functions.PingRequest):
                return send(request, ordered=ordered)
            return guarded_send(request, ordered=ordered)

        sender.send = dispatch
        return sender


_cdn_limits: ContextVar[TelegramLimits | None] = ContextVar("cdn_limits", default=None)


class GuardedTelegramClient(TelegramClient):
    def __init__(self, *args, limits: TelegramLimits | None = None, **kwargs):
        self._limits = limits if limits is not None else _cdn_limits.get()
        if self._limits is None:
            raise ValueError("Expected a Telegram rate guard")
        self._recovery_lock = asyncio.Lock()
        self._recovery_attempted = False
        super().__init__(
            *args, **kwargs, receive_updates=False, flood_sleep_threshold=0,
            request_retries=0, connection_retries=0, auto_reconnect=False,
        )
        self._limits.guard_sender(self._sender)

    async def ensure_connected(self) -> None:
        if self.is_connected():
            return
        async with self._recovery_lock:
            if self.is_connected():
                return
            self._limits.check()
            if self._recovery_attempted:
                raise TelegramConnectionUnavailable("telegram_connection_unavailable")
            try:
                await self.disconnected
            except (OSError, EOFError):
                pass
            except Exception:
                raise TelegramConnectionUnavailable("telegram_session_requires_attention") from None
            self._recovery_attempted = True
            try:
                await self.connect()
            except TelegramRateLimited:
                raise
            except (OSError, EOFError):
                raise TelegramConnectionUnavailable("telegram_connection_unavailable") from None
            except Exception:
                raise TelegramConnectionUnavailable("telegram_session_requires_attention") from None
            if not self.is_connected():
                raise TelegramConnectionUnavailable("telegram_connection_unavailable")
            self._recovery_attempted = False

    async def _create_exported_sender(self, dc_id):
        # Telethon 1.46 initializes borrowed download senders via a direct send.
        dc = await self._get_dc(dc_id)
        sender = self._limits.guard_sender(MTProtoSender(
            None, loggers=self._log, retries=0, auto_reconnect=False,
        ))
        await sender.connect(self._connection(
            dc.ip_address, dc.port, dc.id, loggers=self._log, proxy=self._proxy,
            local_addr=self._local_addr,
        ))
        try:
            auth = await self(functions.auth.ExportAuthorizationRequest(dc_id))
            self._init_request.query = functions.auth.ImportAuthorizationRequest(auth.id, auth.bytes)
            await sender.send(functions.InvokeWithLayerRequest(LAYER, self._init_request))
        except BaseException:
            await sender.disconnect()
            raise
        return sender

    async def _get_cdn_client(self, cdn_redirect):
        # Telethon 1.46 constructs the CDN client with self.__class__.
        marker = _cdn_limits.set(self._limits)
        try:
            return await super()._get_cdn_client(cdn_redirect)
        finally:
            _cdn_limits.reset(marker)
