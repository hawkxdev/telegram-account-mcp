import argparse
import asyncio
import json
import sys
from pathlib import Path

from .account_backend import OperationRejected
from .account_contract import parse_operation
from .account_operations import AccountOperations, OperationJournal
from .contract import MAX_MESSAGE_ID, MAX_MESSAGES, Status
from .fl_pilot import PilotJournal, PilotResult
from .mcp_server import private_journal, run
from .service import SyntheticTelegram, authorized_reader
from .t3_source import MAX_COMMAND_CHARS, SourceUnavailable, T3CommandSource
from .telegram_limits import TelegramConnectionUnavailable, TelegramRateLimited


def _check_t3_source() -> int:
    parser = argparse.ArgumentParser(prog="telegram-account check-t3-source")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--item-id", required=True)
    args = parser.parse_args(sys.argv[2:])
    try:
        source = T3CommandSource.from_private_file(args.config)
        command = asyncio.run(source.read_command(args.item_id))
    except SourceUnavailable:
        print("t3_source_unavailable")
        return 2
    if command is None:
        print("t3_owner_message_rejected")
        return 1
    print("t3_owner_message_verified")
    return 0


async def _poll_fl(scope: Status, fixture: bool, path: Path) -> PilotResult:
    pilot = PilotJournal(private_journal(path))
    if fixture:
        messages = await SyntheticTelegram(fl_fixture=True).read(scope)
    else:
        async with authorized_reader() as reader:
            messages = await reader.read(scope)
    return pilot.claim_message(scope, messages)


def _account_operation() -> int:
    parser = argparse.ArgumentParser(prog="telegram-account account-operation")
    parser.add_argument("mode", choices=("read", "apply"))
    parser.add_argument("--t3-config", type=Path, required=True)
    parser.add_argument("--telegram-account-id", type=int, required=True)
    parser.add_argument("--reply-journal", type=Path, required=True)
    args = parser.parse_args(sys.argv[2:])
    if not 0 < args.telegram_account_id < 2**63:
        parser.error("Choose the configured Telegram account ID.")
    text = sys.stdin.read(MAX_COMMAND_CHARS + 1)
    if len(text) > MAX_COMMAND_CHARS:
        print("operation_invalid", file=sys.stderr)
        return 1
    write = args.mode == "apply"
    try:
        operation = parse_operation(text, write=write)
    except (ValueError, RecursionError):
        print("operation_invalid", file=sys.stderr)
        return 1

    async def execute():
        source = T3CommandSource.from_private_file(args.t3_config)
        journal = OperationJournal(private_journal(args.reply_journal))
        service = AccountOperations(source, args.telegram_account_id, journal)
        await service.check_owner_command(operation)
        async with authorized_reader() as reader:
            if write:
                return await service.write(operation, reader.client)
            return await service.read(operation, reader.client)

    try:
        result = asyncio.run(execute())
    except (PermissionError, SourceUnavailable):
        print("trusted_owner_approval_unavailable", file=sys.stderr)
    except OperationRejected:
        print("operation_precondition_failed", file=sys.stderr)
    except TelegramRateLimited as exc:
        print(str(exc), file=sys.stderr)
    except TelegramConnectionUnavailable as exc:
        print(str(exc), file=sys.stderr)
    except Exception:
        print("telegram_operation_unavailable", file=sys.stderr)
    else:
        print(result.model_dump_json())
        return 0 if result.state != "unconfirmed" else 2
    return 1


def main() -> int:
    if sys.argv[1:2] == ["check-t3-source"]:
        return _check_t3_source()
    if sys.argv[1:2] == ["account-operation"]:
        return _account_operation()
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--fixture", action="store_true")
    mode.add_argument("--telethon", action="store_true")
    parser.add_argument("--chat-id", type=int, required=True)
    parser.add_argument("--first-id", type=int, required=True)
    parser.add_argument("--last-id", type=int, required=True)
    parser.add_argument("--t3-config", type=Path)
    parser.add_argument("--t3-global", action="store_true")
    parser.add_argument("--telegram-account-id", type=int)
    parser.add_argument("--reply-journal", type=Path)
    parser.add_argument("--fl-journal", type=Path)
    parser.add_argument("--fl-poll", action="store_true", help="Check one message and print the FL.ru result.")
    args = parser.parse_args()
    if not -(2**63) <= args.chat_id < 2**63 or args.chat_id == 0:
        parser.error("Choose a nonzero numeric Telegram chat ID.")
    if not 1 <= args.first_id <= args.last_id < MAX_MESSAGE_ID:
        parser.error("Choose valid inclusive message ID bounds.")
    if args.last_id - args.first_id + 1 > MAX_MESSAGES:
        parser.error(f"Choose a range of at most {MAX_MESSAGES} message IDs.")
    if args.fl_poll and (args.fl_journal is None or args.first_id != args.last_id):
        parser.error("An FL.ru poll needs --fl-journal and one selected message ID.")
    if args.t3_global and (
        not args.telethon or args.fl_poll or args.t3_config is None or args.reply_journal is None
        or not 0 < (args.telegram_account_id or 0) < 2**63
    ):
        parser.error("The global T3 catalog needs the live MCP server and its three trusted launch options.")
    scope = Status(chat_id=args.chat_id, first_id=args.first_id, last_id=args.last_id)
    try:
        if args.fl_poll:
            result = asyncio.run(_poll_fl(scope, args.fixture, args.fl_journal))
            print(json.dumps(result.model_dump(), ensure_ascii=False))
            return 0
        run(
            scope, args.fixture, t3_config=args.t3_config,
            account_id=args.telegram_account_id, journal_path=args.reply_journal,
            fl_journal_path=args.fl_journal, global_catalog=args.t3_global,
        )
    except TelegramRateLimited as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except Exception:
        print("startup_unavailable", file=sys.stderr)
        return 1
    return 0
