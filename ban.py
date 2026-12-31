import asyncio
import datetime
from telethon import TelegramClient
from telethon.errors import FloodWaitError, UserAdminInvalidError, ChatAdminRequiredError
from telethon.tl.types import (
    ChannelParticipantAdmin,
    ChannelParticipantCreator,
    ChannelParticipantsAdmins,
)

# === НАСТРОЙКИ ===
API_ID = 28227757
API_HASH = "d1cd1966944a415d6f22c38f39038516"
CHANNEL = "@lol_man_life"
LIMIT = 8500                       # Сколько последних подписчиков забанить
DELAY = 0.5                        # Пауза между банами в секундах (меньше 0.3 не ставь)
FALLBACK_TO_ALL_LIST = True        # Если в журнале за 48ч меньше 8500 — добрать по дате входа

client = TelegramClient("ban_session", API_ID, API_HASH)


async def collect_recent_user_ids(channel, admin_ids: set[int], limit: int) -> list[int]:
    ids = []
    seen = set(admin_ids)

    # 1. Точный список последних вступивших из журнала событий (последние 48 часов)
    print("Собираю последних вступивших из журнала событий (48ч)...")
    async for event in client.iter_admin_log(channel, join=True, limit=limit):
        uid = event.user_id
        if uid and uid not in seen:
            seen.add(uid)
            ids.append(uid)

    print(f"Найдено в журнале событий: {len(ids)}")

    # 2. Если ботов накрутили больше 48 часов назад — добираем по дате подписки
    if FALLBACK_TO_ALL_LIST and len(ids) < limit:
        print("Добираю участников из общего списка с сортировкой по дате подписки...")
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

    print(f"Всего к бану: {len(ids)}")
    return ids[:limit]


async def main():
    await client.start()
    me = await client.get_me()
    channel = await client.get_entity(CHANNEL)

    # Сохраняем ID всех админов, чтобы гарантированно их не тронуть
    admin_ids = {
        admin.id
        async for admin in client.iter_participants(channel, filter=ChannelParticipantsAdmins)
    }
    admin_ids.add(me.id)

    target_ids = await collect_recent_user_ids(channel, admin_ids, LIMIT)
    banned = 0
    errors = 0

    for uid in target_ids:
        while True:
            try:
                await client.edit_permissions(channel, uid, view_messages=False)
                banned += 1
                if banned % 50 == 0:
                    print(f"Прогресс: забанено {banned} из {len(target_ids)} (ошибок: {errors})")
                break
            except FloodWaitError as e:
                wait_sec = e.seconds + 3
                print(f"[FloodWait] Ждём {wait_sec} сек. (забанено {banned}/{len(target_ids)})...")
                await asyncio.sleep(wait_sec)
            except (UserAdminInvalidError, ChatAdminRequiredError):
                print(f"Нет прав на бан {uid}, пропускаю.")
                errors += 1
                break
            except Exception as e:
                print(f"Ошибка при бане {uid}: {e}")
                errors += 1
                break

        await asyncio.sleep(DELAY)

    print(f"Готово! Забанено: {banned}, ошибок: {errors}")


with client:
    client.loop.run_until_complete(main())
