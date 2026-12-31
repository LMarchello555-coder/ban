import asyncio
import datetime
import json
import os
from pathlib import Path

from telethon import TelegramClient
from telethon.errors import (
    ChatAdminRequiredError,
    FloodWaitError,
    UserAdminInvalidError,
    UserNotParticipantError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.channels import GetFullChannelRequest, GetParticipantsRequest
from telethon.tl.types import (
    ChannelParticipantAdmin,
    ChannelParticipantCreator,
    ChannelParticipantsAdmins,
    ChannelParticipantsRecent,
    ChannelParticipantsSearch,
    InputPeerUser,
)

# === НАСТРОЙКИ ===
# Главный секрет STRING_SESSION задаётся во вкладке «Переменные» на Bothost!
API_ID = int(os.environ.get("API_ID", "28227757"))
API_HASH = os.environ.get("API_HASH", "d1cd1966944a415d6f22c38f39038516")
STRING_SESSION = os.environ.get("STRING_SESSION", "").strip()
CHANNEL = os.environ.get("CHANNEL", "@lol_man_life").strip()
LIMIT = int(os.environ.get("LIMIT", "8500"))       # Сколько последних подписчиков забанить
DELAY = float(os.environ.get("DELAY", "0.5"))      # Пауза между банами в секундах (не ниже 0.3)

# Новое имя файла состояния (v2), чтобы не подтягивать старый кэш без access_hash
STATE_DIR = Path("data")
STATE_DIR.mkdir(exist_ok=True)
STATE_FILE = STATE_DIR / "ban_state_v2.json"

SEARCH_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzабвгдеёжзийклмнопрстуфхцчшщыэюя"


def log(msg: str) -> None:
    now = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{now}] {msg}", flush=True)


def load_state() -> dict | None:
    if not STATE_FILE.exists():
        return None
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception as e:
        log(f"Не удалось прочитать {STATE_FILE}: {e}")
        return None


def save_state(state: dict) -> None:
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
    tmp.replace(STATE_FILE)


async def idle_forever(reason: str) -> None:
    log(reason)
    log("Скрипт переведён в режим ожидания, чтобы Bothost не перезапускал его по кругу.")
    await asyncio.Event().wait()


async def fetch_participants_page(
    client: TelegramClient,
    input_channel,
    p_filter,
    offset: int = 0,
    limit: int = 200,
):
    while True:
        try:
            return await client(
                GetParticipantsRequest(
                    channel=input_channel,
                    filter=p_filter,
                    offset=offset,
                    limit=limit,
                    hash=0,
                )
            )
        except FloodWaitError as e:
            wait_sec = e.seconds + 3
            log(f"[FloodWait] Пауза при загрузке списка участников: ждём {wait_sec} сек...")
            await asyncio.sleep(wait_sec)


def extract_bannable_peers(res, skip_ids: set[int]) -> list[tuple[datetime.datetime, int, InputPeerUser]]:
    users_by_id = {u.id: u for u in getattr(res, "users", [])}
    batch = []
    min_dt = datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)

    for p in getattr(res, "participants", []):
        if isinstance(p, (ChannelParticipantAdmin, ChannelParticipantCreator)):
            continue
        uid = getattr(p, "user_id", None)
        if not uid or uid in skip_ids:
            continue
        user = users_by_id.get(uid)
        access_hash = getattr(user, "access_hash", None) if user else None
        if access_hash is None:
            continue
        join_date = getattr(p, "date", None) or min_dt
        batch.append((join_date, uid, InputPeerUser(uid, access_hash)))

    batch.sort(key=lambda item: item[0], reverse=True)
    return batch


async def collect_from_admin_log(
    client: TelegramClient,
    input_channel,
    skip_ids: set[int],
    limit: int,
) -> list[tuple[datetime.datetime, int, InputPeerUser]]:
    batch = []
    local_seen = set(skip_ids)
    min_dt = datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)
    try:
        async for event in client.iter_admin_log(input_channel, join=True, limit=limit):
            user = event.user
            uid = getattr(user, "id", None) or event.user_id
            if not uid or uid in local_seen:
                continue
            access_hash = getattr(user, "access_hash", None) if user else None
            if access_hash is None:
                continue
            local_seen.add(uid)
            dt = getattr(event, "date", None) or min_dt
            batch.append((dt, uid, InputPeerUser(uid, access_hash)))
    except FloodWaitError as e:
        wait_sec = e.seconds + 3
        log(f"[FloodWait] Журнал событий: ждём {wait_sec} сек...")
        await asyncio.sleep(wait_sec)
    except Exception as e:
        log(f"Журнал событий недоступен: {e}")

    batch.sort(key=lambda item: item[0], reverse=True)
    return batch


async def collect_from_search(
    client: TelegramClient,
    input_channel,
    skip_ids: set[int],
    max_needed: int,
) -> list[tuple[datetime.datetime, int, InputPeerUser]]:
    log("Запускаю расширенный поиск по буквам и цифрам (обход лимита 200)...")
    found: dict[int, tuple[datetime.datetime, int, InputPeerUser]] = {}

    for ch in SEARCH_ALPHABET:
        res = await fetch_participants_page(
            client,
            input_channel,
            ChannelParticipantsSearch(ch),
            offset=0,
            limit=200,
        )
        for item in extract_bannable_peers(res, skip_ids):
            _, uid, _ = item
            if uid not in found:
                found[uid] = item
        await asyncio.sleep(0.25)

    result = sorted(found.values(), key=lambda item: item[0], reverse=True)
    log(f"Расширенный поиск нашёл новых участников: {len(result)}")
    return result[:max_needed]


async def ban_batch(
    client: TelegramClient,
    input_channel,
    batch: list[tuple[datetime.datetime, int, InputPeerUser]],
    state: dict,
    skip_ids: set[int],
    limit: int,
) -> int:
    banned_in_batch = 0

    for _, uid, peer in batch:
        if state["banned"] >= limit:
            break
        if uid in skip_ids:
            continue

        while True:
            try:
                await client.edit_permissions(input_channel, peer, view_messages=False)
                state["banned"] += 1
                banned_in_batch += 1
                skip_ids.add(uid)
                break
            except FloodWaitError as e:
                wait_sec = e.seconds + 3
                log(f"[FloodWait] Ждём {wait_sec} сек. (забанено {state['banned']}/{limit})...")
                save_state(state)
                await asyncio.sleep(wait_sec)
            except UserNotParticipantError:
                skip_ids.add(uid)
                break
            except (UserAdminInvalidError, ChatAdminRequiredError):
                log(f"Нет прав на бан {uid}, пропускаю.")
                state["errors"] += 1
                skip_ids.add(uid)
                if uid not in state["skipped_ids"]:
                    state["skipped_ids"].append(uid)
                break
            except Exception as e:
                log(f"Ошибка при бане {uid}: {e}")
                state["errors"] += 1
                skip_ids.add(uid)
                if uid not in state["skipped_ids"]:
                    state["skipped_ids"].append(uid)
                break

        if state["banned"] % 25 == 0 or state["banned"] == limit:
            save_state(state)
            log(f"Прогресс: забанено {state['banned']}/{limit} (ошибок: {state['errors']})")

        await asyncio.sleep(DELAY)

    save_state(state)
    return banned_in_batch


async def main() -> None:
    if not STRING_SESSION:
        await idle_forever(
            "ОШИБКА: не задана переменная окружения STRING_SESSION. "
            "Добавь её во вкладке «Переменные» на Bothost и перезапусти бота."
        )
        return

    state = load_state()
    if state and state.get("done"):
        await idle_forever(
            f"Чистка уже завершена ранее! Забанено: {state.get('banned', 0)}, "
            f"ошибок: {state.get('errors', 0)}. Можешь удалять этого бота с Bothost."
        )
        return

    if not state or state.get("channel") != CHANNEL:
        state = {
            "channel": CHANNEL,
            "limit": LIMIT,
            "banned": 0,
            "errors": 0,
            "skipped_ids": [],
            "done": False,
        }
        save_state(state)
    else:
        log(f"Продолжаю чистку с сохранённого счётчика: уже забанено {state['banned']}/{LIMIT}")

    client = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH)
    await client.connect()

    if not await client.is_user_authorized():
        await client.disconnect()
        await idle_forever(
            "ОШИБКА: STRING_SESSION недействительна или сессия завершена. "
            "Сгенерируй новую строку в Google Colab и обнови переменную STRING_SESSION."
        )
        return

    try:
        me = await client.get_me()
        log(f"Вход выполнен: {me.first_name} (id={me.id})")

        channel = await client.get_entity(CHANNEL)
        input_channel = await client.get_input_entity(channel)
        log(f"Канал найден: {getattr(channel, 'title', CHANNEL)}")

        try:
            full = await client(GetFullChannelRequest(input_channel))
            total_subs = getattr(full.full_chat, "participants_count", None)
            if total_subs is not None:
                log(f"Подписчиков в канале сейчас: {total_subs}")
        except Exception:
            pass

        admin_ids = {
            admin.id
            async for admin in client.iter_participants(input_channel, filter=ChannelParticipantsAdmins)
        }
        admin_ids.add(me.id)
        log(f"Защищено админов (включая тебя): {len(admin_ids)}")

        skip_ids = set(admin_ids) | set(state.get("skipped_ids", []))
        wave = 0
        empty_recent_retries = 0
        tried_admin_log = False
        tried_search = False

        while state["banned"] < LIMIT:
            wave += 1
            remaining = LIMIT - state["banned"]

            # 1. Основной режим: берём свежую волну до 200 последних подписчиков с актуальными access_hash
            res = await fetch_participants_page(
                client, input_channel, ChannelParticipantsRecent(), offset=0, limit=200
            )
            batch = extract_bannable_peers(res, skip_ids)

            if batch:
                empty_recent_retries = 0
                batch = batch[:remaining]
                log(f"Волна #{wave}: получено {len(batch)} свежих подписчиков, начинаю бан...")
                await ban_batch(client, input_channel, batch, state, skip_ids, LIMIT)
                continue

            # Даём Telegram короткую паузу на обновление списка после волны банов
            if empty_recent_retries < 2:
                empty_recent_retries += 1
                log("Список свежих подписчиков обновляется, жду 5 сек...")
                await asyncio.sleep(5)
                continue

            # 2. Резерв: добираем из журнала событий за 48ч (с access_hash)
            if not tried_admin_log:
                tried_admin_log = True
                log("Пробую добрать подписчиков из журнала событий (48ч)...")
                log_batch = await collect_from_admin_log(client, input_channel, skip_ids, remaining)
                if log_batch:
                    log(f"Из журнала событий взято: {len(log_batch)}")
                    await ban_batch(client, input_channel, log_batch, state, skip_ids, LIMIT)
                    empty_recent_retries = 0
                    continue

            # 3. Резерв: расширенный поиск по алфавиту и цифрам (если канал большой и recent перестал отдавать)
            if not tried_search:
                tried_search = True
                search_batch = await collect_from_search(client, input_channel, skip_ids, remaining)
                if search_batch:
                    await ban_batch(client, input_channel, search_batch, state, skip_ids, LIMIT)
                    empty_recent_retries = 0
                    continue

            log("Новых доступных к бану подписчиков больше нет.")
            break

        state["done"] = True
        save_state(state)
    finally:
        await client.disconnect()

    await idle_forever(
        f"ГОТОВО! Чистка канала {CHANNEL} завершена. Забанено: {state['banned']}, ошибок: {state['errors']}. "
        f"Теперь можно остановить и удалить этого бота на Bothost."
    )


if __name__ == "__main__":
    asyncio.run(main())
