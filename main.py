#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Отложенная публикация случайных фото из альбома ВК в сообщество.

Скрипт запускается вручную (раз в несколько недель). Он создаёт отложенные
записи в сообществе с датой публикации: понедельник, среда, пятница в 06:00 МСК.
Дальше VK публикует их сам, даже если компьютер выключен.

Команды:
  python main.py              создать отложенные посты на 4 недели (по умолчанию)
  python main.py --weeks 2    создать на 2 недели
  python main.py --dry-run    только показать, что будет создано (ничего не публикуется)
  python main.py --status     показать статистику из локальной базы
  python main.py --reset      очистить локальную историю (сами посты в VK не удаляются)
  python main.py --reset --yes  то же без вопроса подтверждения
"""

import argparse
import logging
import os
import random
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Константы
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(BASE_DIR, ".env")
DB_PATH = os.path.join(BASE_DIR, "bot.db")
LOG_PATH = os.path.join(BASE_DIR, "bot.log")
LOCK_PATH = os.path.join(BASE_DIR, "bot.lock")

API_URL = "https://api.vk.com/method/"
API_VERSION = "5.199"
REQUEST_PAUSE = 0.34                       # не более 3 запросов в секунду
MOSCOW_TZ = timezone(timedelta(hours=3))   # Москва, без летнего времени
PUBLISH_HOUR = 6                           # 06:00 МСК
PUBLISH_WEEKDAYS = (0, 2, 4)               # пн=0, ср=2, пт=4
LOCK_MAX_AGE = 3600                        # lock-файл старше часа считается зависшим
STOP_CODES = {5, 9, 14, 15}                # ошибки, при которых продолжать нельзя
MAX_WEEKS = 12                             # больше не нужно: скрипт запускают чаще
POST_ATTEMPTS = 3                          # попыток на слот при временных сбоях записи в базу

# ---------------------------------------------------------------------------
# Логирование: INFO и ERROR в bot.log и на экран (без токена!)
# ---------------------------------------------------------------------------
log = logging.getLogger("vk_scheduler")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
_fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
_fh.setFormatter(_fmt)
_sh = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
log.addHandler(_fh)
log.addHandler(_sh)


def safe(text, token):
    """Убирает токен из любого текста перед записью в лог."""
    if token:
        text = text.replace(token, "***")
    return text


# ---------------------------------------------------------------------------
# Конфигурация
# ---------------------------------------------------------------------------
class ConfigError(Exception):
    pass


def load_config():
    """Читает .env и проверяет обязательные переменные."""
    load_dotenv(ENV_PATH)
    required = ["VK_USER_TOKEN", "OWNER_ID", "ALBUM_ID", "GROUP_ID"]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        raise ConfigError(
            f"Не заданы переменные в .env: {', '.join(missing)}. См. .env.example"
        )
    try:
        cfg = {
            "token": os.getenv("VK_USER_TOKEN").strip(),
            "owner_id": int(os.getenv("OWNER_ID")),
            # ID сообщества берём без минуса, даже если он случайно введён с минусом
            "group_id": abs(int(os.getenv("GROUP_ID"))),
            "album_id": int(os.getenv("ALBUM_ID")),
            "fallback_caption": os.getenv("FALLBACK_CAPTION", "").strip(),
            "max_caption": int(os.getenv("MAX_CAPTION_LENGTH", "1000") or 1000),
            "dry_run": os.getenv("DRY_RUN", "false").strip().lower()
            in ("1", "true", "yes"),
        }
    except ValueError:
        raise ConfigError(
            "OWNER_ID, ALBUM_ID, GROUP_ID и MAX_CAPTION_LENGTH должны быть числами"
        )
    return cfg


# ---------------------------------------------------------------------------
# Клиент VK API
# ---------------------------------------------------------------------------
class VKError(Exception):
    def __init__(self, code, msg):
        super().__init__(f"код {code}: {msg}")
        self.code = code
        self.msg = msg


class VKClient:
    def __init__(self, token):
        self.token = token
        self.session = requests.Session()
        self._last = 0.0

    def _pause(self):
        """Соблюдаем лимит 3 запроса в секунду."""
        wait = REQUEST_PAUSE - (time.time() - self._last)
        if wait > 0:
            time.sleep(wait)
        self._last = time.time()

    def call(self, method, **params):
        """Вызов метода VK API. Токен передаётся в теле POST, а не в адресе."""
        params["access_token"] = self.token
        params["v"] = API_VERSION
        net_errors = 0
        rate_attempts = 0
        while True:
            self._pause()
            try:
                r = self.session.post(API_URL + method, data=params, timeout=20)
                data = r.json()
            except (requests.RequestException, ValueError) as e:
                net_errors += 1
                log.error("Сетевая ошибка (%s), попытка %d/3: %s",
                          method, net_errors, safe(str(e), self.token))
                if net_errors >= 3:
                    raise
                time.sleep(5)
                continue

            if "error" in data:
                err = data["error"]
                code = err.get("error_code")
                msg = err.get("error_msg", "")
                # Код 6: слишком много запросов. Экспоненциальная задержка 2, 4, 8, 16 сек
                if code == 6 and rate_attempts < 4:
                    rate_attempts += 1
                    delay = 2 ** rate_attempts
                    log.info("Слишком много запросов (код 6), пауза %d с", delay)
                    time.sleep(delay)
                    continue
                raise VKError(code, msg)
            return data["response"]


def fetch_album(vk, cfg):
    """Все фото альбома с пагинацией (photos.get отдаёт максимум 1000 за раз)."""
    photos, offset = [], 0
    while True:
        resp = vk.call(
            "photos.get",
            owner_id=cfg["owner_id"],
            album_id=cfg["album_id"],
            extended=1,
            count=1000,
            offset=offset,
        )
        items = resp.get("items", [])
        photos.extend(items)
        offset += len(items)
        if not items or offset >= resp.get("count", 0):
            break
    return photos


# ---------------------------------------------------------------------------
# Локальная база SQLite (bot.db)
# ---------------------------------------------------------------------------
def db_open():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS posted_photos (
            photo_id   TEXT PRIMARY KEY,   -- "owner_id_photo_id"
            owner_id   INTEGER,
            group_id   INTEGER,
            publish_at TEXT UNIQUE,        -- время публикации (UTC, ISO); уникально для слота
            post_id    INTEGER,            -- ID отложенной записи в VK
            created_at TEXT                -- когда скрипт создал запись (UTC)
        )
    """)
    conn.commit()
    return conn


def photo_key(photo):
    return f"{photo['owner_id']}_{photo['id']}"


def iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def check_weeks(weeks):
    """Возвращает текст ошибки для --weeks или None, если значение допустимо."""
    if weeks < 1 or weeks > MAX_WEEKS:
        return f"--weeks должен быть от 1 до {MAX_WEEKS}, получено: {weeks}"
    return None


# ---------------------------------------------------------------------------
# Логика публикации
# ---------------------------------------------------------------------------
def build_slots(weeks, now_utc):
    """Моменты публикации (UTC): пн/ср/пт в 06:00 МСК на ближайшие `weeks` недель.

    Слот, наступающий раньше чем через 15 минут, не берётся: VK не принимает
    время, слишком близкое к текущему.
    """
    slots = []
    today_msk = now_utc.astimezone(MOSCOW_TZ).date()
    for i in range(weeks * 7 + 1):
        d = today_msk + timedelta(days=i)
        if d.weekday() in PUBLISH_WEEKDAYS:
            slot = datetime(d.year, d.month, d.day, PUBLISH_HOUR, 0, tzinfo=MOSCOW_TZ)
            if slot > now_utc + timedelta(minutes=15):
                slots.append(slot)
    return slots


def schedule(vk, cfg, conn, weeks):
    """Создаёт отложенные посты на первые свободные слоты.

    Каждый слот обрабатывается независимо: сбой одного слота (временная ошибка VK,
    ошибка записи в базу) не прерывает остальные. Постоянные ошибки (STOP_CODES)
    по-прежнему останавливают работу. Возвращает (создано, не удалось).
    """
    now = datetime.now(timezone.utc)
    slots = build_slots(weeks, now)

    # Пропускаем слоты, которые уже заняты в базе (защита от повторного запуска)
    taken = {row[0] for row in conn.execute("SELECT publish_at FROM posted_photos")}
    free_slots = [s for s in slots if iso(s) not in taken]
    if not free_slots:
        log.info("На ближайшие %d нед. все слоты уже заполнены, новых постов нет", weeks)
        return 0, 0

    log.info("Свободных слотов: %d. Загружаю альбом...", len(free_slots))
    photos = fetch_album(vk, cfg)
    used = {row[0] for row in conn.execute("SELECT photo_id FROM posted_photos")}
    pool = [p for p in photos if photo_key(p) not in used]
    log.info("В альбоме фото: %d, доступно для публикации: %d", len(photos), len(pool))

    created = failed = 0
    for slot in free_slots:
        if not pool:
            log.error("Неопубликованные фото в альбоме закончились. "
                      "Добавьте новые фото или выполните --reset")
            break

        local_time = slot.astimezone(MOSCOW_TZ).strftime("%d.%m.%Y %H:%M МСК")

        if cfg["dry_run"]:
            # Случайное фото из оставшихся, без повторов (только для показа)
            photo = pool.pop(random.randrange(len(pool)))
            caption = build_caption(photo, cfg)
            log.info("[DRY_RUN] Запланировано бы на %s: фото %s, подпись: %r",
                     local_time, photo_key(photo), caption[:80])
            continue

        # Случайное фото из оставшихся, без повторов.
        # При сбое слота фото возвращается в пул: иначе оно пропало бы из выборки.
        photo = pool.pop(random.randrange(len(pool)))
        try:
            ok = post_slot(vk, cfg, conn, photo, slot, local_time, now)
        except VKError:
            pool.append(photo)
            raise
        if ok:
            created += 1
        else:
            pool.append(photo)
            failed += 1

    log.info("Итог: создано отложенных постов: %d, не удалось: %d", created, failed)
    return created, failed


def post_slot(vk, cfg, conn, photo, slot, local_time, created_at):
    """Создаёт один отложенный пост и сохраняет его в базе.

    Возвращает True при успехе. Свои ошибки (VK кроме STOP_CODES, пустой ответ,
    конфликт в базе) обрабатывает внутри и возвращает False; VKError из STOP_CODES
    пробрасывает наружу.
    """
    caption = build_caption(photo, cfg)
    attachment = build_attachment(photo)
    key = photo_key(photo)

    try:
        resp = vk.call(
            "wall.post",
            owner_id=-cfg["group_id"],
            from_group=1,
            message=caption,
            attachments=attachment,
            publish_date=int(slot.timestamp()),
        )
    except VKError as e:
        log.error("Ошибка VK при планировании на %s: %s", local_time, e)
        if e.code in STOP_CODES:
            raise
        return False

    post_id = resp.get("post_id") if isinstance(resp, dict) else None
    if not isinstance(post_id, int) or post_id <= 0:
        # Пост мог быть создан, но ID не пришёл. В базе его нет — перед повторным
        # запуском проверьте отложенные записи в VK, чтобы не опубликовать фото дважды.
        log.error("VK не вернул post_id для слота %s (ответ: %r). Пост мог быть создан — "
                  "проверьте отложенные записи в сообществе", local_time, resp)
        return False

    # Пост в VK уже создан: ошибка записи в базу не должна оставить его без учёта.
    # Повторяем запись несколько раз, при неудаче громко сообщаем post_id.
    for attempt in range(1, POST_ATTEMPTS + 1):
        try:
            conn.execute(
                "INSERT INTO posted_photos VALUES (?, ?, ?, ?, ?, ?)",
                (key, photo["owner_id"], cfg["group_id"], iso(slot), post_id, iso(created_at)),
            )
            conn.commit()
            log.info("Создан отложенный пост %s на %s, фото %s", post_id, local_time, key)
            return True
        except sqlite3.IntegrityError as e:
            conn.rollback()
            # Такой пост (фото или слот) уже учтён в базе — второй раз не создаём
            log.error("Пост %s на %s (фото %s) уже есть в локальной базе: %s. "
                      "Проверьте отложенные записи в VK на дубли", post_id, local_time, key, e)
            return False
        except sqlite3.Error as e:
            conn.rollback()
            log.error("Не удалось записать пост %s в базу (попытка %d/%d): %s",
                      post_id, attempt, POST_ATTEMPTS, e)
            if attempt < POST_ATTEMPTS:
                time.sleep(attempt)

    log.error("ВНИМАНИЕ: пост %s на %s создан в VK, но не сохранён в bot.db. "
              "Удалите его вручную в сообществе либо не выполняйте --reset, "
              "иначе фото может опубликоваться повторно", post_id, local_time)
    return False


def build_caption(photo, cfg):
    """Подпись = описание фото из VK. Если описания нет, берём FALLBACK_CAPTION."""
    text = (photo.get("text") or "").strip()
    return (text or cfg["fallback_caption"])[: cfg["max_caption"]]


def build_attachment(photo):
    """Строка вложения: photo{owner}_{id} и, если есть, _{access_key}."""
    att = f"photo{photo['owner_id']}_{photo['id']}"
    if photo.get("access_key"):
        att += f"_{photo['access_key']}"
    return att



# ---------------------------------------------------------------------------
# Служебные команды
# ---------------------------------------------------------------------------
def show_status(conn):
    now_iso = iso(datetime.now(timezone.utc))
    total = conn.execute("SELECT COUNT(*) FROM posted_photos").fetchone()[0]
    upcoming = conn.execute(
        "SELECT COUNT(*) FROM posted_photos WHERE publish_at >= ?", (now_iso,)
    ).fetchone()[0]
    print(f"Всего записано в базе: {total}")
    print(f"Ещё не опубликовано (по расписанию): {upcoming}")
    if upcoming:
        print("Ближайшие записи, которые ждут публикации в VK:")
        for row in conn.execute(
            "SELECT publish_at, post_id, photo_id FROM posted_photos "
            "WHERE publish_at >= ? ORDER BY publish_at", (now_iso,)
        ):
            local = datetime.fromisoformat(row[0]).astimezone(MOSCOW_TZ)
            print(f"  {local:%d.%m.%Y %H:%M МСК}  пост {row[1]}  фото {row[2]}")


def reset_history(conn, assume_yes=False):
    """Очищает локальную историю; без --yes требует подтверждения.

    Посты в VK не удаляются: после сброса скрипт «забудет» уже запланированное,
    и в сообществе останутся отложенные записи, созданные раньше.
    """
    upcoming = conn.execute(
        "SELECT COUNT(*) FROM posted_photos WHERE publish_at >= ?",
        (iso(datetime.now(timezone.utc)),),
    ).fetchone()[0]

    if not assume_yes:
        print("ВНИМАНИЕ: будут очищены ВСЕ записи локальной базы bot.db.")
        print("Уже созданные отложенные посты в VK НЕ удаляются: после сброса скрипт")
        print("может снова выбрать те же фото и создать дубли. Сначала удалите")
        print("ненужные отложенные записи в сообществе.")
        print(f"Сейчас в базе {upcoming} записей, которые VK ещё не опубликовал.")
        print("Продолжить? Введите ДА (yes): ", end="", flush=True)
        try:
            answer = sys.stdin.readline().strip().lower() if sys.stdin else ""
        except (OSError, ValueError):
            answer = ""
        if answer not in ("да", "yes", "y", "д"):
            raise SystemExit("Сброс отменён (подтверждение не получено). "
                             "Для сброса без вопроса добавьте --yes")

    conn.execute("DELETE FROM posted_photos")
    conn.commit()
    log.info("История очищена (%d будущих записей было в базе). Уже созданные отложенные "
             "посты в VK не удалены, при необходимости удалите их вручную в группе",
             upcoming)


def _pid_alive(pid):
    """Проверяет, есть ли сейчас процесс с таким PID."""
    if not pid or not isinstance(pid, int) or pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            # Процесса нет или нет прав его открыть (системный процесс) — считаем живым
            return bool(kernel32.GetLastError() == 5)
        try:
            code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return True
            return code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _lock_pid():
    """PID из bot.lock или None, если файл не читается."""
    try:
        with open(LOCK_PATH, encoding="utf-8") as f:
            return int(f.read().strip())
    except (OSError, ValueError):
        return None


def acquire_lock():
    """Защита от двух одновременных запусков.

    lock снимается только если процесс, создавший его, уже завершился (или PID
    в файле нет/он не разобрать). Возраст файла сам по себе не основание.
    """
    if os.path.exists(LOCK_PATH):
        pid = _lock_pid()
        if _pid_alive(pid):
            raise SystemExit(
                f"Скрипт уже запущен (bot.lock, PID {pid}). Если это не так, "
                "убедитесь, что процесса нет, и удалите bot.lock"
            )
        age = time.time() - os.path.getmtime(LOCK_PATH)
        log.warning("Найден bot.lock от завершившегося процесса (PID %s, возраст %.0f мин), "
                    "удаляю", pid if pid else "неизвестен", age / 60)
        os.remove(LOCK_PATH)
    with open(LOCK_PATH, "w", encoding="utf-8") as f:
        f.write(str(os.getpid()))


def release_lock():
    try:
        os.remove(LOCK_PATH)
    except FileNotFoundError:
        pass


# ---------------------------------------------------------------------------
# Точка входа
# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Отложенная публикация фото в сообщество ВК")
    ap.add_argument("--weeks", type=int, default=4,
                    help=f"на сколько недель вперёд создать посты (1–{MAX_WEEKS}, по умолчанию 4)")
    ap.add_argument("--dry-run", action="store_true", help="только показать, без публикации")
    ap.add_argument("--status", action="store_true", help="показать статистику")
    ap.add_argument("--reset", action="store_true", help="очистить локальную историю")
    ap.add_argument("--yes", action="store_true",
                    help="не спрашивать подтверждение при --reset")
    args = ap.parse_args()

    weeks_error = check_weeks(args.weeks)
    if weeks_error:
        ap.error(weeks_error)

    # Статус и сброс не требуют токена
    if args.status or args.reset:
        conn = db_open()
        if args.status:
            show_status(conn)
            conn.close()
            return 0
        try:
            reset_history(conn, assume_yes=args.yes)
        except SystemExit as e:
            print(e)
            conn.close()
            return 1
        conn.close()
        return 0

    try:
        cfg = load_config()
    except ConfigError as e:
        log.error(str(e))
        return 1
    if args.dry_run:
        cfg["dry_run"] = True
    if cfg["dry_run"]:
        log.info("Включён DRY_RUN: посты создаваться не будут")

    conn = db_open()
    acquire_lock()
    try:
        vk = VKClient(cfg["token"])
        created, failed = schedule(vk, cfg, conn, args.weeks)
        log.info("Работа завершена")
        # Ненулевой код возврата, если часть слотов не удалась: это видно скриптам
        # и планировщику, даже без разбора лога.
        return 2 if failed else 0
    except VKError as e:
        if e.code == 5:
            log.error("Токен недействителен или отозван (код 5). Получите новый токен "
                      "и обновите VK_USER_TOKEN в .env")
        elif e.code == 14:
            log.error("Капча (код 14): требуется ручное вмешательство. "
                      "Зайдите в VK вручную и запустите скрипт позже")
        elif e.code == 9:
            log.error("Flood control (код 9): VK ограничил действия. Повторите позже")
        elif e.code == 15:
            log.error("Нет доступа (код 15): проверьте ALBUM_ID, OWNER_ID и права токена")
        else:
            log.error("Ошибка VK: %s", e)
        return 1
    except Exception as e:
        log.error("Непредвиденная ошибка: %s", safe(str(e), cfg["token"]))
        return 1
    finally:
        conn.close()
        release_lock()


if __name__ == "__main__":
    sys.exit(main())
