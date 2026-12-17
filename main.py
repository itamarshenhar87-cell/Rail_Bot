import asyncio
import csv
import hashlib
import html
import io
import os
import re
import sqlite3
import tempfile
import time
import zipfile
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request

# === הגדרות ===
BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
RENDER_EXTERNAL_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
WEBHOOK_SECRET = hashlib.sha256(BOT_TOKEN.encode()).hexdigest()[:32]

GTFS_URL = "https://gtfs.mot.gov.il/gtfsfiles/israel-public-transportation.zip"
DB_PATH = Path("/tmp/rail.db")
DB_MAX_AGE_SECONDS = 12 * 3600  # רענון אוטומטי אם הקובץ ישן מ-12 שעות

TZ = ZoneInfo("Asia/Jerusalem")
MIN_BUFFER_MIN = 4   # מרווח ביטחון מינימלי להחלפה (בדקות)
MAX_WAIT_MIN = 35    # המתנה מקסימלית על הרציף

# מסלולים קבועים לכפתורים (ניתן לשנות או להוסיף כאן)
FAVORITES = {
    "go": ("חוף הכרמל", "רחובות"),
    "back": ("רחובות", "חוף הכרמל"),
}

DAYS_COL = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
DAYS_HE = ["ב׳", "ג׳", "ד׳", "ה׳", "ו׳", "ש׳", "א׳"]

sync_lock = asyncio.Lock()


# === עזרי טלגרם ===
async def tg_call(method: str, payload: dict) -> dict:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.post(url, json=payload)
        return r.json()


async def send_msg(chat_id: int, text: str, reply_markup: dict | None = None) -> None:
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    await tg_call("sendMessage", payload)


# === סנכרון GTFS חסכוני בזיכרון (On-Demand) ===
def is_db_fresh() -> bool:
    if not DB_PATH.exists():
        return False
    return (time.time() - DB_PATH.stat().st_mtime) < DB_MAX_AGE_SECONDS


def to_minutes(hhmmss: str) -> int:
    h, m, _ = hhmmss.split(":")
    return int(h) * 60 + int(m)


def sync_gtfs_blocking() -> None:
    headers = {"User-Agent": "Mozilla/5.0"}
    tmp_db = Path("/tmp/rail.tmp.db")
    if tmp_db.exists():
        tmp_db.unlink()

    with tempfile.NamedTemporaryFile(dir="/tmp", suffix=".zip") as tmp_zip:
        # אתר משרד התחבורה חסר לעיתים תעודת ביניים בשרשרת ה-SSL
        with httpx.stream(
            "GET", GTFS_URL, headers=headers, follow_redirects=True, timeout=180, verify=False
        ) as r:
            r.raise_for_status()
            for chunk in r.iter_bytes(chunk_size=1024 * 256):
                tmp_zip.write(chunk)
        tmp_zip.flush()

        conn = sqlite3.connect(tmp_db)
        cur = conn.cursor()
        cur.executescript("""
            PRAGMA synchronous = OFF;
            PRAGMA journal_mode = MEMORY;
            CREATE TABLE stops (stop_id TEXT PRIMARY KEY, stop_name TEXT);
            CREATE TABLE calendar (
                service_id TEXT PRIMARY KEY,
                sunday INT, monday INT, tuesday INT, wednesday INT,
                thursday INT, friday INT, saturday INT,
                start_date TEXT, end_date TEXT
            );
            CREATE TABLE trips (trip_id TEXT PRIMARY KEY, route_id TEXT, service_id TEXT);
            CREATE TABLE stop_times (
                trip_id TEXT, stop_id TEXT, arr_min INT, dep_min INT, seq INT
            );
        """)

        with zipfile.ZipFile(tmp_zip.name) as zf:
            def read_csv(name: str):
                with zf.open(name) as f:
                    yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))

            rail_agencies = {
                row["agency_id"]
                for row in read_csv("agency.txt")
                if "רכבת ישראל" in row["agency_name"]
            } or {"2"}

            rail_routes = {
                row["route_id"]
                for row in read_csv("routes.txt")
                if row["agency_id"] in rail_agencies
            }

            trips = [
                (row["trip_id"], row["route_id"], row["service_id"])
                for row in read_csv("trips.txt")
                if row["route_id"] in rail_routes
            ]
            rail_trip_ids = {t[0] for t in trips}
            cur.executemany("INSERT INTO trips VALUES (?, ?, ?)", trips)

            calendars = [
                (
                    row["service_id"],
                    int(row["sunday"]), int(row["monday"]), int(row["tuesday"]),
                    int(row["wednesday"]), int(row["thursday"]), int(row["friday"]), int(row["saturday"]),
                    row["start_date"], row["end_date"],
                )
                for row in read_csv("calendar.txt")
            ]
            cur.executemany("INSERT INTO calendar VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", calendars)

            # הזרמה בחבילות קטנות לשמירה על שימוש נמוך ב-RAM
            used_stops = set()
            batch = []
            for row in read_csv("stop_times.txt"):
                if row["trip_id"] in rail_trip_ids:
                    sid = row["stop_id"]
                    used_stops.add(sid)
                    batch.append((
                        row["trip_id"],
                        sid,
                        to_minutes(row["arrival_time"]),
                        to_minutes(row["departure_time"]),
                        int(row["stop_sequence"]),
                    ))
                    if len(batch) >= 5000:
                        cur.executemany("INSERT INTO stop_times VALUES (?, ?, ?, ?, ?)", batch)
                        batch.clear()
            if batch:
                cur.executemany("INSERT INTO stop_times VALUES (?, ?, ?, ?, ?)", batch)

            stops = [
                (row["stop_id"], row["stop_name"])
                for row in read_csv("stops.txt")
                if row["stop_id"] in used_stops
            ]
            cur.executemany("INSERT INTO stops VALUES (?, ?)", stops)

        cur.executescript("""
            CREATE INDEX idx_st_trip ON stop_times(trip_id);
            CREATE INDEX idx_st_stop ON stop_times(stop_id);
        """)
        conn.commit()
        conn.close()

    tmp_db.replace(DB_PATH)


async def ensure_db(chat_id: int, force: bool = False) -> None:
    if not force and is_db_fresh():
        return
    if not sync_lock.locked():
        await send_msg(chat_id, "⏳ טוען לוח זמנים עדכני ממשרד התחבורה (כ-30–40 שניות)...")
    async with sync_lock:
        if not force and is_db_fresh():
            return
        await asyncio.to_thread(sync_gtfs_blocking)


# === אלגוריתם ההחלפה המוקדמת ===
def normalize_name(s: str) -> str:
    return re.sub(r"[\-\"'״׳\s]+", " ", s).strip()


def fmt_min(m: int) -> str:
    return f"{(m // 60) % 24:02d}:{m % 60:02d}"


def seat_badge(idx2: int) -> str:
    if idx2 == 0:
        return "🟢 תחנת המוצא של רכבת ההמשך (הכי ריקה)"
    if idx2 <= 2:
        return f"🟢 תחנה {idx2 + 1} במסלול (סיכוי טוב למושב)"
    if idx2 <= 5:
        return f"🟡 תחנה {idx2 + 1} במסלול"
    return f"🔴 תחנה {idx2 + 1} במסלול (עמוסה)"


def find_early_transfers(origin_q: str, dest_q: str, target_dt: datetime):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("SELECT stop_id, stop_name FROM stops")
    all_stops = cur.fetchall()

    def resolve_station(q: str):
        nq = normalize_name(q)
        for sid, sname in all_stops:
            if nq in normalize_name(sname):
                return sid, sname
        return None

    origin = resolve_station(origin_q)
    dest = resolve_station(dest_q)
    if not origin or not dest:
        conn.close()
        return None, None, []

    origin_id, origin_name = origin
    dest_id, dest_name = dest

    date_str = target_dt.strftime("%Y%m%d")
    day_col = DAYS_COL[target_dt.weekday()]
    now_min = target_dt.hour * 60 + target_dt.minute

    cur.execute(f"""
        SELECT st.trip_id, st.stop_id, s.stop_name, st.arr_min, st.dep_min, st.seq
        FROM stop_times st
        JOIN trips t ON st.trip_id = t.trip_id
        JOIN calendar c ON t.service_id = c.service_id
        JOIN stops s ON st.stop_id = s.stop_id
        WHERE c.{day_col} = 1 AND c.start_date <= ? AND c.end_date >= ?
        ORDER BY st.trip_id, st.seq
    """, (date_str, date_str))

    trips = defaultdict(list)
    for trip_id, stop_id, stop_name, arr_m, dep_m, _ in cur.fetchall():
        trips[trip_id].append((stop_id, stop_name, arr_m, dep_m))
    conn.close()

    leg1_candidates = []
    leg2_candidates = []

    for tid, stops in trips.items():
        idx_map = {s[0]: i for i, s in enumerate(stops)}
        if origin_id in idx_map:
            i = idx_map[origin_id]
            dep_o = stops[i][3]
            if now_min <= dep_o <= now_min + 180:
                leg1_candidates.append((tid, i, stops))
        if dest_id in idx_map:
            j = idx_map[dest_id]
            arr_d = stops[j][2]
            if now_min <= arr_d <= now_min + 360:
                leg2_candidates.append((tid, j, stops))

    results = []
    for tid1, i_orig, stops1 in leg1_candidates:
        dep_origin = stops1[i_orig][3]

        direct = next((s for s in stops1[i_orig + 1:] if s[0] == dest_id), None)
        if direct:
            results.append({"direct": True, "dep": dep_origin, "arr": direct[2]})
            continue

        after_origin = {s[0]: (idx, s[1], s[2]) for idx, s in enumerate(stops1) if idx > i_orig}
        best_for_leg1 = None

        for tid2, j_dest, stops2 in leg2_candidates:
            if tid1 == tid2:
                continue
            arr_dest = stops2[j_dest][2]
            if arr_dest <= dep_origin:
                continue

            valid = []
            for idx2 in range(j_dest):
                sid, sname, _, dep2 = stops2[idx2]
                if sid in after_origin:
                    _, _, arr1 = after_origin[sid]
                    wait = dep2 - arr1
                    if MIN_BUFFER_MIN <= wait <= MAX_WAIT_MIN:
                        valid.append({
                            "station": sname,
                            "idx2": idx2,
                            "arr1": arr1,
                            "dep2": dep2,
                            "wait": wait,
                        })

            if not valid:
                continue

            earliest = min(valid, key=lambda x: x["idx2"])
            latest = max(valid, key=lambda x: x["idx2"])
            cand = {
                "direct": False,
                "dep": dep_origin,
                "arr": arr_dest,
                "earliest": earliest,
                "latest": latest,
            }

            if best_for_leg1 is None or (cand["arr"], cand["earliest"]["idx2"]) < (
                best_for_leg1["arr"], best_for_leg1["earliest"]["idx2"]
            ):
                best_for_leg1 = cand

        if best_for_leg1:
            results.append(best_for_leg1)

    results.sort(key=lambda r: (r["dep"], r["arr"]))
    return origin_name, dest_name, results[:5]


def format_reply(origin_name: str | None, dest_name: str | None, results: list, target_dt: datetime) -> str:
    if not origin_name or not dest_name:
        return "לא מצאתי אחת מהתחנות. שלח <code>/stations</code> כדי לראות את רשימת השמות."

    day_label = f"יום {DAYS_HE[target_dt.weekday()]} {target_dt.strftime('%d/%m')} מ-{target_dt.strftime('%H:%M')}"
    header = f"🚆 <b>{html.escape(origin_name)} ← {html.escape(dest_name)}</b>\n<i>{day_label}</i>\n"

    if not results:
        return header + "\nלא נמצאו נסיעות בחלון הזמן הזה."

    blocks = [header]
    for idx, r in enumerate(results, 1):
        if r["direct"]:
            blocks.append(f"<b>{idx}. {fmt_min(r['dep'])} ← {fmt_min(r['arr'])}</b> | רכבת ישירה ✅")
            continue

        e = r["earliest"]
        l = r["latest"]
        lines = [
            f"<b>{idx}. יציאה {fmt_min(r['dep'])} | הגעה {fmt_min(r['arr'])}</b>",
            f"🔄 החלפה מוקדמת: <b>{html.escape(e['station'])}</b> ({fmt_min(e['arr1'])} ← {fmt_min(e['dep2'])}, המתנה {e['wait']} דק׳)",
            f"💺 {seat_badge(e['idx2'])}",
        ]
        if l["station"] != e["station"]:
            lines.append(
                f"ℹ️ <i>החלפה מאוחרת רגילה:</i> {html.escape(l['station'])} (תחנה {l['idx2'] + 1} של הרכבת)"
            )
        blocks.append("\n".join(lines))

    return "\n\n".join(blocks)


def main_menu_markup() -> dict:
    return {
        "inline_keyboard": [
            [{"text": f"🚆 {o} ← {d}", "callback_data": f"fav:{key}"}]
            for key, (o, d) in FAVORITES.items()
        ]
    }


# === עיבוד הודעות ===
async def process_update(update: dict) -> None:
    chat_id = None
    try:
        if "callback_query" in update:
            cb = update["callback_query"]
            chat_id = cb["message"]["chat"]["id"]
            await tg_call("answerCallbackQuery", {"callback_query_id": cb["id"]})
            data = cb.get("data", "")
            if data.startswith("fav:"):
                key = data.split(":", 1)[1]
                o_q, d_q = FAVORITES[key]
                await ensure_db(chat_id)
                now = datetime.now(TZ)
                o_name, d_name, res = find_early_transfers(o_q, d_q, now)
                await send_msg(chat_id, format_reply(o_name, d_name, res, now))
            return

        msg = update.get("message")
        if not msg or "text" not in msg:
            return

        chat_id = msg["chat"]["id"]
        text = msg["text"].strip()

        if text.startswith("/start"):
            help_text = (
                "בחר מסלול קבוע או השתמש בפקודות:\n"
                "• <code>/at 06:20 go</code> — בדיקה לשעה מסוימת היום\n"
                "• <code>/at 06:20 go מחר</code> — בדיקה למחר\n"
                "• <code>/find מוצא, יעד</code> — חיפוש חופשי בין כל שתי תחנות\n"
                "• <code>/refresh</code> — רענון ידני של לוח הזמנים"
            )
            await send_msg(chat_id, help_text, reply_markup=main_menu_markup())
            return

        if text.startswith("/refresh"):
            await ensure_db(chat_id, force=True)
            await send_msg(chat_id, "✅ לוח הזמנים רוענן בהצלחה.")
            return

        if text.startswith("/stations"):
            await ensure_db(chat_id)
            conn = sqlite3.connect(DB_PATH)
            names = [row[0] for row in conn.execute("SELECT stop_name FROM stops ORDER BY stop_name")]
            conn.close()
            await send_msg(chat_id, "<b>תחנות רכבת ישראל:</b>\n" + html.escape("\n".join(names)))
            return

        if text.startswith("/find"):
            body = text[len("/find"):].strip()
            parts = [p.strip() for p in body.split(",")]
            if len(parts) != 2:
                await send_msg(chat_id, "שימוש: <code>/find חוף הכרמל, תל אביב סבידור</code>")
                return
            await ensure_db(chat_id)
            now = datetime.now(TZ)
            o_name, d_name, res = find_early_transfers(parts[0], parts[1], now)
            await send_msg(chat_id, format_reply(o_name, d_name, res, now))
            return

        if text.startswith("/at"):
            parts = text.split()
            if len(parts) < 3 or parts[2] not in FAVORITES:
                await send_msg(chat_id, "שימוש: <code>/at 06:20 go</code> או <code>/at 06:20 back מחר</code>")
                return
            hh, mm = map(int, parts[1].split(":"))
            target_dt = datetime.now(TZ).replace(hour=hh, minute=mm, second=0, microsecond=0)
            if len(parts) >= 4 and parts[3] in ("מחר", "tomorrow"):
                target_dt += timedelta(days=1)
            o_q, d_q = FAVORITES[parts[2]]
            await ensure_db(chat_id)
            o_name, d_name, res = find_early_transfers(o_q, d_q, target_dt)
            await send_msg(chat_id, format_reply(o_name, d_name, res, target_dt))
            return

        await send_msg(chat_id, "שלח <code>/start</code> להצגת התפריט.", reply_markup=main_menu_markup())

    except Exception as exc:
        if chat_id:
            await send_msg(chat_id, f"❌ שגיאה: <code>{html.escape(str(exc))}</code>")


# === שרת FastAPI + רישום Webhook אוטומטי ===
@asynccontextmanager
async def lifespan(_: FastAPI):
    if RENDER_EXTERNAL_URL:
        await tg_call("setWebhook", {
            "url": f"{RENDER_EXTERNAL_URL}/webhook",
            "secret_token": WEBHOOK_SECRET,
        })
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def health():
    return {"status": "ok", "db_fresh": is_db_fresh()}


@app.post("/webhook")
async def webhook(
    request: Request,
    background_tasks: BackgroundTasks,
    x_telegram_bot_api_secret_token: str | None = Header(default=None),
):
    if x_telegram_bot_api_secret_token != WEBHOOK_SECRET:
        raise HTTPException(status_code=403, detail="Invalid secret")
    update = await request.json()
    background_tasks.add_task(process_update, update)
    return {"ok": True}
