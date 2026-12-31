# ban_bothost.py — мультиаккаунтная версия (STRING_SESSION + STRING_SESSION_2)
import asyncio
import datetime
import json
import os
import re
import time
from dataclasses import dataclass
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
# Сессии задаются во вкладке «Переменные» на Bothost:
#   STRING_SESSION   — основной аккаунт
#   STRING_SESSION_2 — второй аккаунт (@peace_pleasee)
#   STRING_SESSION_3 — третий аккаунт (необязательно) и т.д.
DEFAULT_API_ID = int(os.environ.get("API_ID", "28227757"))
DEFAULT_API_HASH = os.environ.get("API_HASH", "d1cd1966944a415d6f22c38f39038516")

ACCOUNT_CREDS = {
    1: (DEFAULT_API_ID, DEFAULT_API_HASH),
    2: (
        int(os.environ.get("API_ID_2", "29458980")),
        os.environ.get("API_HASH_2", "9e7528a167614535023d863285a9279c"),
    ),
}

CHANNEL = os.environ.get("CHANNEL", "@lol_man_life").strip()
LIMIT = int(os.environ.get("LIMIT", "8500"))       # Сколько последних подписчиков забанить
DELAY = float(os.environ.get("DELAY", "0.5"))      # Пауза между банами в секундах (не ниже 0.3)

# Сохраняем то же имя файла состояния, чтобы продолжить с текущего прогресса без сброса
STATE_DIR = Path("data")
STATE_DIR.mkdir(exist_ok=True)
STATE_FILE = STATE_DIR / "ban_state_v2.json"

SEARCH_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzабвгдеёжзийклмнопрстуфхцчшщыэюя"


@dataclass
class Worker:
    env_name: str
    label: str
    client: TelegramClient
    me_id: int
    input_channel: object
    cooldown_until: float = 0.0
    disabled: bool = False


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


def get_creds_for_slot(slot: int) -> tuple[int, str]:
    if slot in ACCOUNT_CREDS:
        return ACCOUNT_CREDS[slot]
    api_id = os.environ.get(f"API_ID_{slot}")
    api_hash = os.environ.get(f"API_HASH_{slot}")
    if api_id and api_hash:
        return int(api_id), api_hash.strip()
    return DEFAULT_API_ID, DEFAULT_API_HASH


def collect_session_vars() -> list[tuple[int, str, str]]:
    found: list[tuple[int, str, str]] = []
    for key, val in os.environ.items():
        val = (val or "").strip()
        if not val:
            continue
        if key == "STRING_SESSION":
            found.append((1, key, val))
        else:
            m = re.fullmatch(r"STRING_SESSION_(\d+)", key)
            if m:
                found.append((int(m.group(1)), key, val))
    found.sort(key=lambda item: item[0])
    return found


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


async def pick_ready_worker(workers: list[Worker], state: dict) -> Worker | None:
    active = [w for w in workers if not w.disabled]
    if not active:
        return None

    now = time.monotonic()
    ready = [w for w in active if w.cooldown_until <= now]
    if ready:
        # Выбираем аккаунт, который дольше всех отдыхал
        ready.sort(key=lambda w: w.cooldown_until)
        return ready[0]

    soonest = min(active, key=lambda w: w.cooldown_until)
    wait_sec = max(1, int(soonest.cooldown_until - now) + 1)
    log(
        f"[FloodWait] Все аккаунты ({len(active)}) на паузе. "
        f"Ждём {wait_sec} сек. до освобождения {soonest.label} "
        f"(забанено {state['banned']}/{LIMIT})..."
    )
    save_state(state)
    await asyncio.sleep(wait_sec)
    return soonest


async def fetch_participants_page(worker: Worker, p_filter, offset: int = 0, limit: int = 200):
    try:
        return await worker.client(
            GetParticipantsRequest(
                channel=worker.input_channel,
                filter=p_filter,
                offset=offset,
                limit=limit,
                hash=0,
            )
        )
    except FloodWaitError as e:
        wait_sec = e.seconds + 3
        worker.cooldown_until = time.monotonic() + wait_sec
        log(f"[FloodWait] {worker.label} при загрузке списка: пауза {wait_sec} сек. Переключаюсь...")
        return None
    except ChatAdminRequiredError:
        log(f"ОШИБКА: {worker.label} не имеет прав администратора в {CHANNEL} — отключаю из ротации.")
        worker.disabled = True
        return None


async def collect_from_admin_log(
    worker: Worker,
    skip_ids: set[int],
    limit: int,
) -> list[tuple[datetime.datetime, int, InputPeerUser]] | None:
    batch = []
    local_seen = set(skip_ids)
    min_dt = datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)
    try:
        async for event in worker.client.iter_admin_log(worker.input_channel, join=True, limit=limit):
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
        worker.cooldown_until = time.monotonic() + wait_sec
        log(f"[FloodWait] {worker.label} в журнале событий: пауза {wait_sec} сек. Переключаюсь...")
        return None
    except Exception as e:
        log(f"Журнал событий недоступен ({worker.label}): {e}")

    batch.sort(key=lambda item: item[0], reverse=True)
    return batch


async def collect_from_search(
    worker: Worker,
    skip_ids: set[int],
    max_needed: int,
) -> list[tuple[datetime.datetime, int, InputPeerUser]] | None:
    log(f"Запускаю расширенный поиск по буквам и цифрам через {worker.label}...")
    found: dict[int, tuple[datetime.datetime, int, InputPeerUser]] = {}

    for ch in SEARCH_ALPHABET:
        res = await fetch_participants_page(
            worker,
            ChannelParticipantsSearch(ch),
            offset=0,
            limit=200,
        )
        if res is None:
            return None
        for item in extract_bannable_peers(res, skip_ids):
            _, uid, _ = item
            if uid not in found:
                found[uid] = item
        await asyncio.sleep(0.25)

    result = sorted(found.values(), key=lambda item: item[0], reverse=True)
    log(f"Расширенный поиск нашёл новых участников: {len(result)}")
    return result[:max_needed]


async def ban_batch(
    worker: Worker,
    batch: list[tuple[datetime.datetime, int, InputPeerUser]],
    state: dict,
    skip_ids: set[int],
    limit: int,
) -> bool:
    """Возвращает True, если волна дошла до конца без FloodWait/отключения воркера."""
    for _, uid, peer in batch:
        if state["banned"] >= limit:
            break
        if uid in skip_ids:
            continue

        try:
            await worker.client.edit_permissions(worker.input_channel, peer, view_messages=False)
            state["banned"] += 1
            skip_ids.add(uid)
        except FloodWaitError as e:
            wait_sec = e.seconds + 3
            worker.cooldown_until = time.monotonic() + wait_sec
            save_state(state)
            log(
                f"[FloodWait] {worker.label}: пауза {wait_sec} сек. "
                f"(забанено {state['banned']}/{limit}). Переключаюсь на свободный аккаунт..."
            )
            return False
        except UserNotParticipantError:
            skip_ids.add(uid)
        except ChatAdminRequiredError:
            log(
                f"ОШИБКА: у {worker.label} нет прав на бан участников в {CHANNEL}. "
                f"Отключаю этот аккаунт из ротации."
            )
            worker.disabled = True
            save_state(state)
            return False
        except UserAdminInvalidError:
            log(f"Пропускаю админа {uid}.")
            skip_ids.add(uid)
            if uid not in state["skipped_ids"]:
                state["skipped_ids"].append(uid)
        except Exception as e:
            log(f"Ошибка при бане {uid} ({worker.label}): {e}")
            state["errors"] += 1
            skip_ids.add(uid)
            if uid not in state["skipped_ids"]:
                state["skipped_ids"].append(uid)

        if state["banned"] % 25 == 0 or state["banned"] == limit:
            save_state(state)
            log(
                f"Прогресс ({worker.label}): забанено {state['banned']}/{limit} "
                f"(ошибок: {state['errors']})"
            )

        await asyncio.sleep(DELAY)

    save_state(state)
    return True


async def main() -> None:
    session_vars = collect_session_vars()
    if not session_vars:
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

    log(f"Найдено сессий в переменных окружения: {len(session_vars)} ({', '.join(k for _, k, _ in session_vars)})")

    workers: list[Worker] = []
    all_clients: list[TelegramClient] = []

    try:
        for slot, env_name, session_str in session_vars:
            api_id, api_hash = get_creds_for_slot(slot)
            client = TelegramClient(StringSession(session_str), api_id, api_hash)
            all_clients.append(client)
            await client.connect()

            if not await client.is_user_authorized():
                log(f"ВНИМАНИЕ: {env_name} недействительна или сессия завершена — пропускаю.")
                continue

            me = await client.get_me()
            label = f"{env_name} ({me.first_name})"
            try:
                channel = await client.get_entity(CHANNEL)
                input_channel = await client.get_input_entity(channel)
            except Exception as e:
                log(f"ВНИМАНИЕ: {label} не смог открыть канал {CHANNEL}: {e} — пропускаю.")
                continue

            workers.append(
                Worker(
                    env_name=env_name,
                    label=label,
                    client=client,
                    me_id=me.id,
                    input_channel=input_channel,
                )
            )
            log(f"Подключён аккаунт: {label} (id={me.id}, api_id={api_id})")

        if not workers:
            await idle_forever(
                "ОШИБКА: ни один аккаунт не смог авторизоваться и открыть канал. "
                "Проверь переменные STRING_SESSION / STRING_SESSION_2."
            )
            return

        # Получаем список админов и проверяем, что подключённые аккаунты действительно админы
        primary = workers[0]
        try:
            full = await primary.client(GetFullChannelRequest(primary.input_channel))
            total_subs = getattr(full.full_chat, "participants_count", None)
            if total_subs is not None:
                log(f"Подписчиков в канале сейчас: {total_subs}")
        except Exception:
            pass

        admin_ids = {
            admin.id
            async for admin in primary.client.iter_participants(
                primary.input_channel, filter=ChannelParticipantsAdmins
            )
        }
        for w in workers:
            if w.me_id not in admin_ids:
                log(
                    f"ВНИМАНИЕ: {w.label} не найден среди админов {CHANNEL}! "
                    f"Назначь его админом с правом блокировки и перезапусти бота. Пока отключаю."
                )
                w.disabled = True
            admin_ids.add(w.me_id)

        active_workers = [w for w in workers if not w.disabled]
        if not active_workers:
            await idle_forever(
                f"ОШИБКА: ни один из подключённых аккаунтов не является администратором {CHANNEL}."
            )
            return

        log(f"Активных аккаунтов в ротации: {len(active_workers)}. Защищено админов: {len(admin_ids)}")

        skip_ids = set(admin_ids) | set(state.get("skipped_ids", []))
        wave = 0
        empty_recent_retries = 0
        tried_admin_log = False
        tried_search = False

        while state["banned"] < LIMIT:
            worker = await pick_ready_worker(workers, state)
            if worker is None:
                log("Все аккаунты отключены из-за отсутствия прав. Останавливаю чистку.")
                break

            wave += 1
            remaining = LIMIT - state["banned"]

            # 1. Основной режим: берём волну до 200 самых свежих подписчиков от имени активного аккаунта
            res = await fetch_participants_page(
                worker, ChannelParticipantsRecent(), offset=0, limit=200
            )
            if res is None:
                continue

            batch = extract_bannable_peers(res, skip_ids)
            if batch:
                empty_recent_retries = 0
                batch = batch[:remaining]
                log(f"Волна #{wave} [{worker.label}]: получено {len(batch)} свежих подписчиков, начинаю бан...")
                await ban_batch(worker, batch, state, skip_ids, LIMIT)
                continue

            if empty_recent_retries < 2:
                empty_recent_retries += 1
                log("Список свежих подписчиков обновляется, жду 5 сек...")
                await asyncio.sleep(5)
                continue

            # 2. Резерв: добираем из журнала событий (48ч)
            if not tried_admin_log:
                log(f"Пробую добрать подписчиков из журнала событий через {worker.label}...")
                log_batch = await collect_from_admin_log(worker, skip_ids, remaining)
                if log_batch is None:
                    continue
                tried_admin_log = True
                if log_batch:
                    log(f"Из журнала событий взято: {len(log_batch)}")
                    await ban_batch(worker, log_batch, state, skip_ids, LIMIT)
                    empty_recent_retries = 0
                    continue

            # 3. Резерв: расширенный поиск по буквам и цифрам
            if not tried_search:
                search_batch = await collect_from_search(worker, skip_ids, remaining)
                if search_batch is None:
                    continue
                tried_search = True
                if search_batch:
                    await ban_batch(worker, search_batch, state, skip_ids, LIMIT)
                    empty_recent_retries = 0
                    continue

            log("Новых доступных к бану подписчиков больше нет.")
            break

        state["done"] = True
        save_state(state)
    finally:
        for client in all_clients:
            try:
                await client.disconnect()
            except Exception:
                pass

    await idle_forever(
        f"ГОТОВО! Чистка канала {CHANNEL} завершена. Забанено: {state['banned']}, ошибок: {state['errors']}. "
        f"Теперь можно остановить и удалить этого бота на Bothost."
    )


if __name__ == "__main__":
    asyncio.run(main())
