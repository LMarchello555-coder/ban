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
from telethon.tl.types import (
    ChannelParticipantAdmin,
    ChannelParticipantCreator,
    ChannelParticipantsAdmins,
)

# === НАСТРОЙКИ ===
# Главный секрет STRING_SESSION задаётся во вкладке «Переменные» на Bothost!
API_ID = int(os.environ.get("API_ID", "28227757"))
API_HASH = os.environ.get("API_HASH", "d1cd1966944a415d6f22c38f39038516")
STRING_SESSION = os.environ.get("STRING_SESSION", "").strip()
CHANNEL = os.environ.get("CHANNEL", "@lol_man_life").strip()
LIMIT = int(os.environ.get("LIMIT", "8500"))       # Сколько последних подписчиков забанить
DELAY = float(os.environ.get("DELAY", "0.5"))      # Пауза между банами в секундах (не ниже 0.3)
FALLBACK_TO_ALL_LIST = True                        # Если в журнале за 48ч меньше LIMIT — добрать по дате входа

# Папка data/ сохраняется на Bothost между перезапусками
STATE_DIR = Path("data")
STATE_DIR.mkdir(exist_ok=True)
STATE_FILE = STATE_DIR / "ban_state.json"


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


async def collect_recent_user_ids(client: TelegramClient, channel, admin_ids: set[int], limit: int) -> list[int]:
    ids: list[int] = []
    seen = set(admin_ids)

    # 1. Точный список последних вступивших из журнала событий (последние 48 часов)
    log("Собираю последних вступивших из журнала событий (48ч)...")
    try:
        async for event in client.iter_admin_log(channel, join=True, limit=limit):
            uid = event.user_id
            if uid and uid not in seen:
                seen.add(uid)
                ids.append(uid)
    except Exception as e:
        log(f"Журнал событий недоступен или ошибка чтения: {e}")

    log(f"Найдено в журнале событий: {len(ids)}")

    # 2. Если ботов накрутили больше 48 часов назад — добираем по дате подписки
    if FALLBACK_TO_ALL_LIST and len(ids) < limit:
        log("Добираю участников из общего списка с сортировкой по дате подписки...")
        extra = []
        async for user in client.iter_participants(channel):
            if user.id in seen:
                continue
            part = getattr(user, "participant", None)
            if isinstance(part, (ChannelParticipantAdmin, ChannelParticipantCreator)):
                continue
            join_date = getattr(part, "date", None) or datetime.datetime.min.replace(
                tzinfo=datetime.timezone.utc
            )
            extra.append((join_date, user.id))

        extra.sort(key=lambda item: item[0], reverse=True)
        need = limit - len(ids)
        for _, uid in extra[:need]:
            seen.add(uid)
            ids.append(uid)

    log(f"Всего отобрано к бану: {len(ids)}")
    return ids[:limit]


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
            f"ошибок: {state.get('errors', 0)}. Можешь удалять этого бота с Bothost "
            f"(если нужно запустить заново — удали data/ban_state.json во вкладке «Файлы»)."
        )
        return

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
        log(f"Канал найден: {getattr(channel, 'title', CHANNEL)}")

        if state and state.get("channel") == CHANNEL and isinstance(state.get("target_ids"), list):
            target_ids = state["target_ids"]
            index = int(state.get("index", 0))
            banned = int(state.get("banned", 0))
            errors = int(state.get("errors", 0))
            log(f"Продолжаю с сохранённого места: {index}/{len(target_ids)} (забанено: {banned})")
        else:
            admin_ids = {
                admin.id
                async for admin in client.iter_participants(channel, filter=ChannelParticipantsAdmins)
            }
            admin_ids.add(me.id)
            log(f"Защищено админов (включая тебя): {len(admin_ids)}")

            target_ids = await collect_recent_user_ids(client, channel, admin_ids, LIMIT)
            index = 0
            banned = 0
            errors = 0
            state = {
                "channel": CHANNEL,
                "limit": LIMIT,
                "target_ids": target_ids,
                "index": index,
                "banned": banned,
                "errors": errors,
                "done": False,
            }
            save_state(state)

        total = len(target_ids)
        while index < total:
            uid = target_ids[index]
            while True:
                try:
                    await client.edit_permissions(channel, uid, view_messages=False)
                    banned += 1
                    break
                except FloodWaitError as e:
                    wait_sec = e.seconds + 3
                    log(f"[FloodWait] Ждём {wait_sec} сек. (прогресс {index}/{total}, забанено {banned})...")
                    state["index"] = index
                    state["banned"] = banned
                    state["errors"] = errors
                    save_state(state)
                    await asyncio.sleep(wait_sec)
                except UserNotParticipantError:
                    break
                except (UserAdminInvalidError, ChatAdminRequiredError):
                    log(f"Нет прав на бан {uid}, пропускаю.")
                    errors += 1
                    break
                except Exception as e:
                    log(f"Ошибка при бане {uid}: {e}")
                    errors += 1
                    break

            index += 1
            if index % 25 == 0 or index == total:
                state["index"] = index
                state["banned"] = banned
                state["errors"] = errors
                save_state(state)
                log(f"Прогресс: обработано {index}/{total}, забанено: {banned}, ошибок: {errors}")

            await asyncio.sleep(DELAY)

        state["done"] = True
        state["index"] = index
        state["banned"] = banned
        state["errors"] = errors
        save_state(state)
    finally:
        await client.disconnect()

    await idle_forever(
        f"ГОТОВО! Чистка канала {CHANNEL} завершена. Забанено: {banned}, ошибок: {errors}. "
        f"Теперь можно остановить и удалить этого бота на Bothost."
    )


if __name__ == "__main__":
    asyncio.run(main())
