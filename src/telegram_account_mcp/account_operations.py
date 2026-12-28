import asyncio
import json
import sqlite3
from collections.abc import Awaitable, Callable
from contextlib import closing
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path

from telethon import errors as telegram_errors

from .account_backend import AccountBackend, OperationRejected
from .account_contract import (
    Edit, Operation, OperationResult, ReadBatch, ReadOperation, SaveAttachment, Send, WriteOperation,
    canonical_operation, command_matches,
)
from .read_intent import ReadIntent, ReadTargetUnverified, delegated_read_intent, previous_dialog_reference
from .t3_source import OwnerCommand, SourceUnavailable, T3CommandSource
from .telegram_limits import GuardedTelegramClient, TelegramConnectionUnavailable, TelegramRateLimited

_RECEIPT_FIELDS = {
    "account_id", "alert", "audience", "bytes", "chat_id", "filename", "message_id", "mute_until",
    "queue_entry_present", "read_inbox_max_id", "receipt_message_id", "scheduled_message_id",
    "scheduled_sha256", "session_id", "sha256",
}
_OPERATION_TIMEOUT = 18
_FILE_TRANSFER_TIMEOUT = 600


def _write_timeout(operation: WriteOperation) -> int:
    if isinstance(operation, SaveAttachment) or (
        isinstance(operation, (Send, Edit)) and (operation.attachment or operation.local_attachment)
    ):
        # The request pacer also applies to upload and verification download chunks.
        return _FILE_TRANSFER_TIMEOUT
    return _OPERATION_TIMEOUT


class OperationJournal:
    """Keep effect attempts across connections without retaining the action payload."""

    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""
                CREATE TABLE IF NOT EXISTS account_attempts (
                    operation_id TEXT PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    state TEXT NOT NULL,
                    message_id INTEGER,
                    receipt_json TEXT
                )
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(account_attempts)")}
            if "receipt_json" not in columns:
                db.execute("ALTER TABLE account_attempts ADD COLUMN receipt_json TEXT")
            db.execute("""
                CREATE TABLE IF NOT EXISTS account_retries (
                    operation_id TEXT PRIMARY KEY,
                    attempt_id TEXT NOT NULL
                )
            """)

    def claim(self, operation_id: str, digest: str) -> tuple[str, str, int | None]:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("""
                SELECT operation_id, payload_hash, state, message_id FROM account_attempts
                WHERE operation_id = ? OR operation_id =
                    (SELECT attempt_id FROM account_retries WHERE operation_id = ?)
            """, (operation_id, operation_id)).fetchone()
            if existing is not None:
                attempt, saved_digest, state, message_id = existing
                if saved_digest != digest:
                    raise PermissionError
                return attempt, state, message_id
            pending = db.execute("""
                SELECT operation_id, message_id FROM account_attempts
                WHERE payload_hash = ? AND state = 'unconfirmed'
            """, (digest,)).fetchone()
            if pending is not None:
                attempt, message_id = pending
                db.execute("INSERT INTO account_retries VALUES (?, ?)", (operation_id, attempt))
                return attempt, "unconfirmed", message_id
            db.execute("""
                INSERT INTO account_attempts (operation_id, payload_hash, state) VALUES (?, ?, 'unconfirmed')
            """, (operation_id, digest))
            return operation_id, "new", None

    def retain_message(self, attempt: str, message_id: int) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE account_attempts SET message_id = ? WHERE operation_id = ?",
                       (message_id, attempt))

    def complete(self, attempt: str, state: str, data: dict[str, object]) -> None:
        receipt = {key: value for key, value in data.items()
                   if key in _RECEIPT_FIELDS and (value is None or isinstance(value, (str, int)))}
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE account_attempts SET state = ?, receipt_json = ? WHERE operation_id = ?",
                       (state, json.dumps(receipt, ensure_ascii=False), attempt))

    def receipt(self, attempt: str) -> dict[str, object] | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT receipt_json FROM account_attempts WHERE operation_id = ?", (attempt,)).fetchone()
        return json.loads(row[0]) if row is not None and row[0] is not None else None

    def release(self, attempt: str) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM account_retries WHERE attempt_id = ?", (attempt,))
            db.execute("DELETE FROM account_attempts WHERE operation_id = ?", (attempt,))


@dataclass(frozen=True)
class ReadAuthorization:
    identity: str
    intent: ReadIntent | None = None
    run_id: str | None = None
    context_item_id: str | None = None


class AccountOperations:
    def __init__(
        self, source: T3CommandSource, account_id: int, journal: OperationJournal, *,
        delegate_reads: bool = False,
        image_title: Callable[[OwnerCommand, str], Awaitable[str | None]] | None = None,
    ):
        self.source = source
        self.account_id = account_id
        self.journal = journal
        self.delegate_reads = delegate_reads
        self.image_title = image_title
        self._write_lock = asyncio.Lock()

    async def check_owner_command(self, operation: Operation, *, start_at: int = 0) -> str:
        batch = isinstance(operation, ReadBatch)
        if start_at and (not batch or not 0 < start_at < len(operation.operations)):
            raise OperationRejected
        try:
            command = await self.source.read_current_approval(
                allow_batch_confirmation=batch, allow_operation_confirmation=not batch, batch_start_at=start_at,
            )
        except SourceUnavailable:
            raise PermissionError from None
        if command is None or not command_matches(command.text, self.account_id, operation):
            raise PermissionError
        return self._command_identity(command)

    def _command_identity(self, command: OwnerCommand) -> str:
        identity = json.dumps((command.project_id, command.thread_id, command.item_id, self.account_id))
        return sha256(identity.encode("utf-8")).hexdigest()

    async def check_owner_read(self, operation: ReadOperation, *, start_at: int = 0) -> ReadAuthorization:
        if not self.delegate_reads or start_at:
            return ReadAuthorization(await self.check_owner_command(operation, start_at=start_at))
        batch = isinstance(operation, ReadBatch)
        try:
            command = await self.source.read_current_approval(
                allow_batch_confirmation=batch, allow_operation_confirmation=not batch,
                include_direct_run=True,
            )
        except SourceUnavailable:
            raise PermissionError from None
        if command is None:
            raise PermissionError
        identity = self._command_identity(command)
        if command_matches(command.text, self.account_id, operation):
            return ReadAuthorization(identity)
        if command.direct_run_id is None:
            raise PermissionError
        intent = delegated_read_intent(command.text, operation)
        if intent is None:
            raise PermissionError
        context = command
        if intent.references_previous:
            context, earlier = await self._resolve_dialog_reference(command)
            intent = replace(intent, target_text=earlier.text, image_id=earlier.image_id)
            reads = operation.operations if isinstance(operation, ReadBatch) else (operation,)
            if not all(intent.allows(read) for read in reads):
                raise ReadTargetUnverified
        if intent.image_id is not None and not intent.has_explicit_target:
            title = await self.image_title(context, intent.image_id) if self.image_title is not None else None
            if not title:
                raise ReadTargetUnverified
            intent = replace(intent, image_title=title)
        return ReadAuthorization(identity, intent, command.direct_run_id, context.item_id)

    async def _resolve_dialog_reference(self, command: OwnerCommand) -> tuple[OwnerCommand, ReadIntent]:
        try:
            async for previous in self.source.previous_owner_requests(command):
                reference = previous_dialog_reference(previous.text)
                if reference is not None:
                    return previous, reference
        except SourceUnavailable:
            raise ReadTargetUnverified from None
        raise ReadTargetUnverified

    async def _check_account(self, client) -> int:
        if isinstance(client, GuardedTelegramClient):
            await client.ensure_connected()
        account = await client.get_me()
        if account is None or account.id != self.account_id:
            raise PermissionError
        return account.id

    async def _authorize(self, operation: Operation, client) -> str:
        identity = await self.check_owner_command(operation)
        await self._check_account(client)
        return identity

    async def read(
        self, operation: ReadOperation, client, *, start_at: int = 0,
        prechecked: ReadAuthorization | None = None,
    ) -> OperationResult:
        backend = AccountBackend(client)
        async with asyncio.timeout(18):
            authorization = await self.check_owner_read(operation, start_at=start_at)
            if prechecked is not None and prechecked != authorization:
                raise PermissionError
            account_id = await self._check_account(client)
            if not isinstance(operation, ReadBatch):
                return await backend.read(operation, intent=authorization.intent, account_id=account_id)
        return await self._read_batch(operation, backend, start_at, authorization.intent, account_id=account_id)

    async def _read_batch(
        self, batch: ReadBatch, backend: AccountBackend, start_at: int, intent: ReadIntent | None,
        *, account_id: int,
    ) -> OperationResult:
        results = []
        for index, operation in enumerate(batch.operations[start_at:]):
            if index:
                await asyncio.sleep(1)
            try:
                async with asyncio.timeout(18):
                    result = await backend.read(operation, intent=intent, account_id=account_id)
            except PermissionError:
                raise
            except OperationRejected:
                results.append({"action": operation.action, "error": "operation_precondition_failed"})
                continue
            except telegram_errors.BadRequestError as exc:
                results.append({"action": operation.action, "error": "telegram_request_rejected",
                                "rejection": type(exc).__name__})
                continue
            except (TelegramRateLimited, TelegramConnectionUnavailable) as exc:
                results.append({"action": operation.action, "error": str(exc)})
                break
            except Exception:
                results.append({"action": operation.action, "error": "telegram_read_unavailable"})
                break
            results.append(result.model_dump(mode="json"))
        return OperationResult(
            action=batch.action,
            state="observed" if any("state" in item for item in results) else "unconfirmed",
            data={"results": results, "start_at": start_at,
                  "skipped": [op.action for op in batch.operations[start_at + len(results):]]},
        )

    async def write(self, operation: WriteOperation, client) -> OperationResult:
        async with self._write_lock:
            return await self._write_exact(operation, client)

    async def _write_exact(self, operation: WriteOperation, client) -> OperationResult:
        async with asyncio.timeout(18):
            operation_id = await self._authorize(operation, client)
        payload = json.dumps((self.account_id, canonical_operation(operation)), ensure_ascii=False)
        attempt, state, message_id = self.journal.claim(operation_id, sha256(payload.encode()).hexdigest())
        previous = {"message_id": message_id} if message_id is not None else {}
        if state in ("acknowledged", "verified"):
            receipt = self.journal.receipt(attempt)
            return OperationResult(action=operation.action, state=state, data=previous if receipt is None else receipt)
        backend = AccountBackend(
            client, retain_message=lambda value: self.journal.retain_message(attempt, value),
            transfer_directory=self.journal.path.parent / "attachments",
        )
        try:
            async with asyncio.timeout(_write_timeout(operation)):
                if state == "new":
                    result = await backend.write(operation)
                else:
                    result = await backend.reconcile(operation, message_id)
        except OperationRejected:
            if state == "new" and not backend.effect_submitted:
                self.journal.release(attempt)
                raise
            return OperationResult(action=operation.action, state="unconfirmed", data=previous)
        except TelegramRateLimited:
            if state == "new" and not backend.effect_submitted:
                self.journal.release(attempt)
            raise
        except asyncio.CancelledError:
            if state == "new" and not backend.effect_submitted:
                self.journal.release(attempt)
            raise
        except Exception:
            if state == "new" and not backend.effect_submitted:
                self.journal.release(attempt)
                raise
            return OperationResult(action=operation.action, state="unconfirmed", data=previous)
        if result.state in ("acknowledged", "verified"):
            self.journal.complete(attempt, result.state, result.data)
        return result
