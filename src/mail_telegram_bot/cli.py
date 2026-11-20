import argparse
import asyncio
import json
import logging
import os
import sys
from pathlib import Path

from cryptography.fernet import Fernet
from dotenv import load_dotenv
from google_auth_oauthlib.flow import InstalledAppFlow
from pydantic import ValidationError

from .config import Config, StartupError
from .db import Account, Database, Setting, now
from .gmail import SCOPE, Gmail
from .mime import parse_eml
from .rules import RuleEngine
from .runtime import Runtime
from .service import Service
from .telegram import Telegram


async def identify():
    from aiogram import Bot

    load_dotenv()
    token = os.environ.get("BOT_TOKEN", "")
    if not token:
        raise ValueError("нужен bot_token")
    bot = Bot(token)
    try:
        updates = await bot.get_updates(
            timeout=0, request_timeout=15, allowed_updates=["message", "callback_query"]
        )
        seen = set()
        for update in updates:
            message = update.message
            if not message or message.chat.type != "private" or not message.from_user:
                continue
            identity = (message.from_user.id, message.chat.id)
            if identity not in seen:
                print(
                    json.dumps(
                        {
                            "user_id": identity[0],
                            "chat_id": identity[1],
                            "username": message.from_user.username,
                            "name": message.from_user.full_name,
                        },
                        ensure_ascii=False,
                    )
                )
                seen.add(identity)
        if not seen:
            print("нет ожидающих сообщений личного чата. отправьте своему боту /start и повторите.")
    finally:
        await bot.session.close()


async def oauth(config):
    db = Database(config.database_url.get_secret_value(), config.token_encryption_key.get_secret_value())
    await db.bootstrap(config)
    try:
        flow = InstalledAppFlow.from_client_secrets_file(
            str(config.google_client_file), scopes=[SCOPE], autogenerate_code_verifier=True
        )
        credentials = await asyncio.to_thread(
            flow.run_local_server,
            host="127.0.0.1",
            port=0,
            open_browser=True,
            access_type="offline",
            prompt="consent",
            authorization_prompt_message="откройте локальную oauth-ссылку: {url}",
            success_message="доступ сохранён. эту вкладку можно закрыть.",
        )
        if not credentials.refresh_token:
            raise ValueError("google не выдал refresh token; повторите consent")
        boundary = int(now().timestamp() * 1000)
        provider = Gmail(db)
        provider.credentials = credentials
        try:
            profile = await provider.profile()
        finally:
            await provider.close()
        async with db.sessions.begin() as s:
            account = await s.get(Account, 1, with_for_update=True)
            if account.email and account.email != profile["emailAddress"]:
                raise StartupError("подключён другой gmail: для смены аккаунта нужна отдельная база")
            account.email = profile["emailAddress"]
            account.token_cipher = db.encrypt(json.loads(credentials.to_json()))
            if account.start_ms is None:
                account.start_ms = boundary
            settings = await s.get(Setting, 1, with_for_update=True)
            settings.value = {**settings.value, "mode": "review", "access": "connected"}
        print("oauth сохранён в зашифрованном виде; включён режим review. перезапустите сервис.")
    finally:
        await db.engine.dispose()


async def serve(config):
    db = Database(config.database_url.get_secret_value(), config.token_encryption_key.get_secret_value())
    await db.bootstrap(config)
    provider = Gmail(db)
    telegram = Telegram(config.bot_token.get_secret_value(), config.owner_chat_id)
    try:
        await Runtime(Service(db, provider, telegram, RuleEngine(config.rules_path), config)).run()
    finally:
        await provider.close()
        await telegram.close()
        await db.engine.dispose()


async def verify(config, args):
    from .verification import stage_review, test_actions, verify_owner

    db = Database(config.database_url.get_secret_value(), config.token_encryption_key.get_secret_value())
    await db.bootstrap(config)
    provider = Gmail(db)
    telegram = Telegram(config.bot_token.get_secret_value(), config.owner_chat_id)
    service = Service(db, provider, telegram, RuleEngine(config.rules_path), config)
    try:
        if args.command == "verify-owner":
            result = await verify_owner(service, stored=args.stored)
        elif args.command == "review-one":
            result = await stage_review(service, args.message_id)
        else:
            result = await test_actions(service, args.message_id, args.marker)
        print(json.dumps(result, ensure_ascii=False))
    finally:
        await provider.close()
        await telegram.close()
        await db.engine.dispose()


def main():
    parser = argparse.ArgumentParser(description="личный детерминированный почтовый помощник")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    commands.add_parser("oauth")
    commands.add_parser("identify")
    owner_check = commands.add_parser("verify-owner")
    owner_check.add_argument(
        "--stored", action="store_true", help="проверить сохранённый /start без второго polling"
    )
    single = commands.add_parser("review-one")
    single.add_argument("message_id")
    action_test = commands.add_parser("test-actions")
    action_test.add_argument("message_id")
    action_test.add_argument("--marker", required=True, help="uuid в теме служебного письма самому себе")
    commands.add_parser("keygen")
    archive = commands.add_parser("inbox-archive")
    archive.add_argument("action", choices=["prepare", "apply", "status", "undo"])
    archive.add_argument("--account", required=True)
    archive.add_argument("--operation")
    finance = commands.add_parser("subscriptions")
    finance.add_argument("action", choices=["scan", "status", "preview"])
    finance.add_argument("--account", required=True)
    finance.add_argument("--month")
    validate = commands.add_parser("validate-rules")
    validate.add_argument("--rules", type=Path, default=Path("config/rules.yaml"))
    dry = commands.add_parser("dry-run")
    dry.add_argument("files", nargs="+", type=Path)
    dry.add_argument("--rules", type=Path, default=Path("config/rules.yaml"))
    dry.add_argument("--rule", help="идентификатор, например Р1")
    args = parser.parse_args()
    # Libraries must not print OAuth tokens, request bodies, mail content or OTP to logs.
    logging.disable(logging.CRITICAL)
    if args.command == "keygen":
        print(Fernet.generate_key().decode())
        return
    if args.command in {"dry-run", "validate-rules"}:
        engine = RuleEngine(args.rules)
        if engine.problem:
            print("ошибка: каталог правил не прошёл проверку", file=sys.stderr)
            sys.exit(2)
        if args.command == "validate-rules":
            print("каталог правил корректен")
            return
        if args.rule:
            if args.rule not in {r.id for r in engine.catalog.rules}:
                parser.error("неизвестный id правила")
            for rule in engine.catalog.rules:
                rule.enabled = rule.id == args.rule
        for path in args.files:
            mail = parse_eml(path.read_bytes(), provider_id=path.name)
            print(json.dumps({"fixture": path.name, **engine.decide(mail).to_dict()}, ensure_ascii=False))
        return
    try:
        if args.command == "identify":
            asyncio.run(identify())
            return
        config = Config()
        if args.command == "subscriptions":
            from .finance import command

            asyncio.run(command(config, args))
        elif args.command == "inbox-archive":
            from .inbox_archive import command

            asyncio.run(command(config, args))
        elif args.command in {"verify-owner", "review-one", "test-actions"}:
            asyncio.run(verify(config, args))
        else:
            asyncio.run(oauth(config) if args.command == "oauth" else serve(config))
    except StartupError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(2)
    except (ValidationError, ValueError, OSError) as exc:
        if isinstance(exc, ValidationError):
            fields = "; ".join(
                (".".join(map(str, e["loc"])) or "настройки") + ": " + e["msg"]
                for e in exc.errors(include_input=False)
            )
            print("ошибка конфигурации; проверьте: " + fields, file=sys.stderr)
        else:
            print(
                "ошибка настройки или запуска: " + type(exc).__name__ + "; см. readme и настройки окружения",
                file=sys.stderr,
            )
        sys.exit(2)
    except KeyboardInterrupt:
        return
    except Exception as exc:
        # Exception messages/locals can contain tokens and mail. Log only code locations.
        def locations(error):
            if isinstance(error, BaseExceptionGroup):
                return [item for child in error.exceptions for item in locations(child)]
            frames = []
            tb = error.__traceback__
            while tb:
                frames.append(
                    f"{Path(tb.tb_frame.f_code.co_filename).name}:{tb.tb_frame.f_code.co_name}:{tb.tb_lineno}"
                )
                tb = tb.tb_next
            return [{"type": type(error).__name__, "locations": frames[-8:]}]

        print(json.dumps({"service_error": locations(exc)}), file=sys.stderr)
        print(
            "сервис остановлен: ошибка интеграции или базы. проверьте healthcheck, миграции и доступы.",
            file=sys.stderr,
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
