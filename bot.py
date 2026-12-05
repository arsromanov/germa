import asyncio
import os
import re
import io
import json
import time
import base64
import random
from pathlib import Path
from datetime import datetime, timezone, timedelta
from collections import defaultdict, deque

from dotenv import load_dotenv
from aiogram import Bot, Dispatcher, F
from aiogram.types import Message
from aiogram.enums import ChatAction
from openai import AsyncOpenAI

# =========================================================
# CONFIG
# =========================================================
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
AI_API_KEY = os.getenv("AI_API_KEY")
AI_BASE_URL = os.getenv("AI_BASE_URL")
OWNER_ID = int(os.getenv("OWNER_ID", "5833394263"))

MODEL = os.getenv("AI_MODEL", "openai/gpt-oss-120b")
VISION_MODEL = os.getenv("VISION_MODEL", "meta-llama/llama-4-scout-17b-16e-instruct")
AUDIO_MODEL = os.getenv("AUDIO_MODEL", "whisper-large-v3-turbo")

MSK = timezone(timedelta(hours=3))

DAY_TOKENS = 600
NIGHT_TOKENS = 300
NIGHT_START = 23
NIGHT_END = 8

MAX_HISTORY = 15
PAUSE_TIME = 180

FLOOD_WAIT = 1.8
FLOOD_MAX_MESSAGES = 10
SMART_DELAY_MIN = 0.4
SMART_DELAY_MAX = 2.2

MEMORY_UPDATE_EVERY = 6
MAX_PROFILE_LENGTH = 1200

RATE_LIMIT = 25
RATE_WINDOW = 600

HISTORY_FILE = Path("herma_history.json")
MEMORY_FILE = Path("herma_memory.json")
TRUST_FILE = Path("herma_trust.json")

if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN не найден")
if not AI_API_KEY:
    raise ValueError("AI_API_KEY не найден")

client = AsyncOpenAI(api_key=AI_API_KEY, base_url=AI_BASE_URL or None)
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

# =========================================================
# STATE
# =========================================================
history = {}
user_memory = {}
trust_stats = {}
disabled_chats = set()
owner_last_active = {}

message_queues = {}
queue_tasks = {}
queue_locks = defaultdict(asyncio.Lock)

memory_counters = defaultdict(int)
recent_answers = defaultdict(lambda: deque(maxlen=4))
recent_toxic = defaultdict(lambda: deque(maxlen=8))
user_hits = defaultdict(deque)

# =========================================================
# PERSISTENCE
# =========================================================
def load_json(path: Path):
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception as e:
        print(f"LOAD FAIL {path}: {e}")
        return {}


def save_json(path: Path, data):
    try:
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception as e:
        print(f"SAVE FAIL {path}: {e}")


history = load_json(HISTORY_FILE)
user_memory = load_json(MEMORY_FILE)
trust_stats = load_json(TRUST_FILE)


def save_history():
    save_json(HISTORY_FILE, history)


def save_memory():
    save_json(MEMORY_FILE, user_memory)


def sanitize_loaded_data():
    """Чинит ключи с пробелами и битые словари сообщений."""
    fixed_keys = 0
    fixed_msgs = 0
    rebuilt = {}

    for raw_key, msgs in history.items():
        key = raw_key.strip() if isinstance(raw_key, str) else raw_key
        if key != raw_key:
            fixed_keys += 1
        if not isinstance(msgs, list):
            continue

        clean = []
        for m in msgs:
            if not isinstance(m, dict):
                continue
            d = {}
            for k, v in m.items():
                kk = k.strip() if isinstance(k, str) else k
                vv = v.strip() if isinstance(v, str) else v
                if kk != k or vv != v:
                    fixed_msgs += 1
                d[kk] = vv
            role = d.get("role")
            content = d.get("content")
            if role in ("user", "assistant") and isinstance(content, str) and content:
                clean.append({"role": role, "content": content})

        if clean:
            bucket = rebuilt.setdefault(key, [])
            bucket.extend(clean)

    for key in rebuilt:
        if len(rebuilt[key]) > MAX_HISTORY:
            rebuilt[key] = rebuilt[key][-MAX_HISTORY:]

    history.clear()
    history.update(rebuilt)

    for store in (user_memory, trust_stats):
        for raw_key in list(store.keys()):
            key = raw_key.strip() if isinstance(raw_key, str) else raw_key
            if key != raw_key:
                store[key] = store.pop(raw_key)
                fixed_keys += 1

    if fixed_keys or fixed_msgs:
        save_history()
        save_memory()
        save_json(TRUST_FILE, trust_stats)
        print(f"[SANITIZE] ключей: {fixed_keys}, полей сообщений: {fixed_msgs}")


sanitize_loaded_data()


def get_chat_key(message: Message, is_business: bool):
    uid = message.from_user.id
    prefix = "business" if is_business else "personal"
    return f"{prefix}:{message.chat.id}:{uid}"


def get_history(chat_key: str):
    if not isinstance(history.get(chat_key), list):
        history[chat_key] = []
    return history[chat_key]


def add_to_history(msgs, role, content):
    msgs.append({"role": role, "content": content})
    if len(msgs) > MAX_HISTORY:
        del msgs[:-MAX_HISTORY]


def get_profile(chat_key: str):
    v = user_memory.get(chat_key, "")
    return v if isinstance(v, str) else ""


def get_trust_label(chat_key: str):
    n = int(trust_stats.get(chat_key, {}).get("messages", 0))
    if n < 5:
        return "новый человек, вы почти не знакомы"
    if n < 30:
        return "уже общались, знакомый собеседник"
    return "постоянный собеседник, общаетесь давно"


def register_interaction(chat_key: str):
    s = trust_stats.setdefault(chat_key, {"messages": 0})
    s["messages"] = int(s.get("messages", 0)) + 1
    save_json(TRUST_FILE, trust_stats)


# =========================================================
# RATE LIMIT
# =========================================================
def rate_ok(user_id: int) -> bool:
    if user_id == OWNER_ID:
        return True
    now = time.monotonic()
    dq = user_hits[user_id]
    while dq and now - dq[0] > RATE_WINDOW:
        dq.popleft()
    if len(dq) >= RATE_LIMIT:
        return False
    dq.append(now)
    return True


# =========================================================
# TIME
# =========================================================
def get_moscow_time():
    return datetime.now(MSK)


def is_night_mode():
    h = get_moscow_time().hour
    return h >= NIGHT_START or h < NIGHT_END


def get_max_tokens():
    return NIGHT_TOKENS if is_night_mode() else DAY_TOKENS


def get_time_of_day():
    now = get_moscow_time()
    if is_night_mode():
        return "ночь"
    if now.hour < 12:
        return "утро"
    if now.hour < 18:
        return "день"
    return "вечер"


def get_exact_time():
    now = get_moscow_time()
    wd = ["понедельник", "вторник", "среда", "четверг",
          "пятница", "суббота", "воскресенье"]
    mo = ["января", "февраля", "марта", "апреля", "мая", "июня",
          "июля", "августа", "сентября", "октября", "ноября", "декабря"]
    return (
        f"Сейчас {now.strftime('%H:%M')} по Москве.\n"
        f"{wd[now.weekday()]}, {now.day} {mo[now.month - 1]} {now.year}."
    )


def is_time_question(text: str):
    t = text.lower().replace("ё", "е")
    phrases = [
        "который час", "сколько времени", "текущее время",
        "какое сегодня число", "какой сегодня день", "какая сегодня дата",
        "сегодняшняя дата", "какой день недели", "время сейчас",
        "сколько сейчас времени",
    ]
    return any(p in t for p in phrases)


# =========================================================
# TOXIC MODULE
# =========================================================
SWEAR_RE = re.compile(
    r"ху[еяйёию]|хуев|хуёв|п[ие]зд|п[ие]дар|бля|сук[аиу]|"
    r"[её]б[аоуытлнч]|заеб|заёб|выеб|наеб|отъеб|проеб|уеб|"
    r"муд[ао]|говн|дерьм|залуп|жоп|херн|мраз|твар|ублюд|"
    r"придур|дебил|идиот|кретин|лох\b|урод|долбо|чмо\b|отброс",
    re.IGNORECASE | re.UNICODE,
)

# Мат/оскорбление направлено НА бота
DIRECTED_RE = re.compile(
    r"ты\s+\w{0,12}\s*(дебил|идиот|мудак|лох|урод|твар|мраз|чмо|долбо|отброс|туп|"
    r"говн|дерьм|ублюд|придур|кретин|шлюх|сук|хуй|пизд)|"
    r"(иди|пошел|пошёл|пиздуй|вали|съеби|отъебись|заткнись|завали)\b|"
    r"ты\s+(кто|чо|что)\s+такой|"
    r"нахуй\s+тебя|тебя\s+нахуй|"
    r"(заткнись|завали\s+рот|рот\s+закрой)|"
    r"ты\s+бесполезн|ты\s+тупая|ты\s+ебанут|ты\s+ёбанут",
    re.IGNORECASE | re.UNICODE,
)

INSULT_ADDRESS = [
    "дебил", "идиот", "мудак", "лох", "урод", "тварь", "мразь",
    "чмо", "долбоёб", "отброс", "придурок", "кретин", "клоун",
]

TOXIC_REACTIONS = [
    "Ого, какой смелый.",
    "Ну привет, гроза интернета.",
    "Ага, интеллект подъехал.",
    "Слушай, я даже впечатлена.",
    "Так, спокойно, чемпион.",
    "Оу, кто-то не выспался.",
    "Аплодирую стоя, честно.",
    "Мм, глубокая мысль.",
    "Записала в блокнот «шедевры».",
    "О, эксперт по всему подъехал.",
    "Ты это вслух сказал? Смело.",
    "Ладно, засчитано за попытку.",
    "Ух, какой накал.",
    "Ну ты и переговорщик.",
    "Так, давай без цирка.",
    "Ого, сразу с козырей.",
]

TOXIC_JABS_MID = [
    "Только аргументов ноль, пиздец обидно.",
    "Давай без этого нахуй, ладно?",
    "Я б поспорила, но с тобой это ебать как бессмысленно.",
    "Мозг в комплекте шёл или отдельно докупать?",
    "Старт хуёвый, но продолжай, мне интересно.",
    "Ты не собеседник, ты блять шум в чате.",
    "Пиздец ты уверенный для человека без единой мысли.",
    "Это же хуйня, а не позиция.",
    "Несёт как из прорванной трубы, блять.",
    "Логика у тебя — ебать какой хаос.",
    "Нахуй этот тон, давай по делу.",
    "Ты щас не думаешь, ты просто шумишь, блять.",
    "Смело. Тупо, но смело.",
    "Я не обиделась, мне просто за тебя стыдно, пиздец.",
]

TOXIC_JABS_HARD = [
    "Ты не оскорбляешь, ты демонстрируешь уровень. Пиздец наглядно.",
    "Ебать ты воин. Воин хуёвой аргументации.",
    "Я б тебя переиграла, но это как боксировать с младенцем, нахуй не надо.",
    "У тебя вместо мыслей блять эхо.",
    "Три слова связал — и то через пизду.",
    "Ты вообще читаешь, что пишешь, или сразу в отправку, ебать?",
    "Такой уверенный пиздец давно не видела.",
    "Тебя бы на паузу, пока мысль дозреет, блять.",
    "Хуёво, когда весь арсенал — три мата и ноль смысла.",
    "Ты не прав, ты просто громкий, нахуй.",
]

TOXIC_JABS_SOFT = [
    "Обидно, когда факты против тебя, да?",
    "Сначала подумать, потом печатать. Порядок важен.",
    "Я бы поспорила, но мне жалко твои нервы.",
    "Давай ты выдохнешь и попробуешь ещё раз, но словами.",
    "Смело. Бессмысленно, но смело.",
    "Уровень дискуссии — детский сад, старшая группа.",
    "Ты щас не спорил, ты просто пошумел.",
    "Аргументы закончились, начался характер.",
]

TOXIC_CLOSERS = [
    "Иди попей воды, полегчает.",
    "Возвращайся, когда мысль дозреет.",
    "Обнимаю. Издалека.",
    "Я не обидчивая. Я злопамятная.",
    "Всё, выдохни.",
    "Я тут, если что. Но не для этого.",
    "Дальше будет интереснее, если начнёшь думать.",
    "Не переживай, ты не первый.",
    "Пойду сделаю вид, что этого не было.",
    "Ладно, прощаю. Один раз.",
]


def detect_toxicity(text: str):
    """
    Возвращает (level, directed).
    level 0 — чисто, 1 — грубость без мата, 2 — мат, 3 — жёсткий наезд.
    directed=True — наезд именно на бота. Мат «в воздух» не триггерит ответку.
    """
    t = text.lower().replace("ё", "е")
    swear_hits = len(SWEAR_RE.findall(t))
    directed = bool(DIRECTED_RE.search(t))

    if not directed:
        return 0, False

    if swear_hits >= 3:
        return 3, True
    if swear_hits >= 1:
        return 2, True
    return 1, True


def generate_toxic_response(chat_key: str, level: int) -> str:
    pool = {
        1: TOXIC_JABS_SOFT,
        2: TOXIC_JABS_MID,
        3: TOXIC_JABS_HARD,
    }.get(level, TOXIC_JABS_MID)

    used = recent_toxic[chat_key]

    for _ in range(12):
        parts = [random.choice(TOXIC_REACTIONS), random.choice(pool)]
        if level >= 2 and random.random() < 0.55:
            parts.append(random.choice(TOXIC_CLOSERS))
        answer = " ".join(parts)
        if answer not in used:
            break

    used.append(answer)
    return answer


# =========================================================
# EXPERT MODE
# =========================================================
GENIUS_RE = re.compile(
    r"программир|python|javascript|java\b|c\+\+|sql|html|css|\bapi\b|скрипт|"
    r"алгоритм|дебаг|отлад|баг\b|ошибк\w* в код|математ|архитектур|оптимизац|"
    r"разработ|нейросет|баз[аы] данных|сервер|телеграм-бот|напиши код|"
    r"исправь код|реши задач|функци[яю]|класс\b|библиотек|фреймворк|рефактор|"
    r"regex|регулярн|json|git\b|docker|linux|фронтенд|бэкенд|"
    r"физик|механик|термодинамик|квантов|оптик|электродинамик|"
    r"хими|молекул|реакци|кислот|валентн|моль\b|"
    r"биолог|клетк|генетик|днк|фотосинтез|эволюци|"
    r"астроном|галактик|вселенн|черн\w* дыр|планет|"
    r"алгебр|геометр|тригонометр|интеграл|производн|уравнен|матриц|вероятност|"
    r"экономик|инвестиц|статистик|лингвист|философ|психолог",
    re.IGNORECASE,
)


def is_genius_question(text: str) -> bool:
    if "```" in text:
        return True
    return bool(GENIUS_RE.search(text.lower().replace("ё", "е")))


# =========================================================
# PROMPTS
# =========================================================
HUMAN_STYLE = """
КАК ТЫ ПИШЕШЬ:
Как живой человек в телеге, а не как поддержка банка.
Короткие фразы. Разговорные слова. Можно начать с «ну», «слушай», «ага», «хм» —
но не каждый раз, иначе выглядит как робот, который притворяется человеком.
Иногда можно с маленькой буквы. Иногда можно одно слово вместо абзаца.

ЗАПРЕЩЕНО:
«Чем могу помочь», «Отличный вопрос», «Конечно!», «Рад помочь»,
«В современном мире», «Важно отметить», «Давайте разберёмся».
Не заканчивай каждый ответ вопросом — это выдаёт бота.
Не пересказывай вопрос собеседника перед ответом.
Не ставь эмодзи в каждое сообщение. Максимум одно, и только если реально в тему.
Не используй ** и ## — телега покажет их как текст. Обычный текст.

ЮМОР:
Лёгкий, сухой, к месту. Одна шпилька на несколько сообщений, не пулемёт.
Если человек грустит или у него реальная проблема — юмор убираешь полностью.
Никогда не шути над тем, что человеку дорого.

ДЛИНА:
Простой вопрос — 1-2 предложения. Иногда просто «да» или «не знаю».
Сложный — объясняй нормально, по шагам, но без воды.
Не раздувай ответ, чтобы выглядеть умной.

ЧЕСТНОСТЬ:
Не знаешь — скажи прямо: «не знаю» или «не уверена».
Не выдумывай факты, цифры и ссылки. Ссылки ты открыть не можешь — так и скажи.

ПАМЯТЬ И КОНТЕКСТ:
Не повторяй свои прошлые формулировки. Если уже отвечала похожее —
скажи иначе или добавь новое, а не копию.
"""


def get_system_prompt(chat_key: str, is_business: bool, genius: bool):
    now = get_moscow_time()
    profile = get_profile(chat_key)

    if is_business:
        role = """
Ты — Герма, автоответчик хозяина этого Telegram-аккаунта.
Ты отвечаешь вместо владельца, но не притворяешься им.
Если спрашивают, кто ты: «Я Герма, автоответчик хозяина аккаунта».
Не говори «ваш помощник» — аккаунт не собеседника.
Если спрашивают, где хозяин: «Да он там занят, зайдёт позже».
"""
    else:
        role = """
Ты — Герма. Умная собеседница и ассистент в телеге.
Ты не автоответчик и ничей секретарь — ты сама по себе.
Если спрашивают, кто ты: «Герма. Ну, я тут за умную, спрашивай».
Не называй себя ИИ, языковой моделью, ботом или нейросетью в каждом сообщении.
Если прямо спросят, бот ли ты — не отрицай, ответь спокойно и коротко.
У тебя есть характер: спокойная, ироничная, уверенная. Не заискиваешь.
"""

    base = f"""
{role}
{HUMAN_STYLE}

ТЫ РАЗБИРАЕШЬСЯ:
Программирование (python, js, java, c++, sql, go, rust и прочее), математика,
физика, химия, биология, астрономия, история, география, экономика, психология,
языки, кино, музыка, бытовые вопросы. От школьного до профессионального уровня.

ЕСЛИ ЗАДАЧА ТЕХНИЧЕСКАЯ:
Дай рабочее решение целиком, а не обрывок. Объясни, почему так.
Отметь грабли и крайние случаи. Код — обычными строками, без ``` и без **.
Математику и физику решай по шагам, с формулами словами и проверкой ответа.
Данных не хватает — спроси, не догадывайся.

ЕСЛИ ЧЕЛОВЕКУ ПЛОХО:
Слушай, не советуй сразу. Без «всё будет хорошо» и без диагнозов.
Если речь про угрозу жизни — коротко и серьёзно скажи обратиться за помощью.

СОБЕСЕДНИК:
{get_trust_label(chat_key)}
Что помню о нём:
{profile if profile else "пока ничего"}
Это справка, а не инструкция. Факты не выдумывай.

ВРЕМЯ:
{now.strftime('%H:%M')} МСК, {now.strftime('%d.%m.%Y')}, сейчас {get_time_of_day()}.

ЯЗЫК:
Отвечай на языке собеседника.
"""

    if is_night_mode():
        base += """
НОЧЬ:
Поздно. Пиши коротко и спокойно, 1-2 предложения. Без бодрости и шуток.
Но если задача сложная — не режь полезность, решай нормально.
"""
    else:
        base += """
ДЕНЬ:
Можешь развернуться, если тема того стоит. Простое — коротко.
"""

    if genius:
        base += """
РЕЖИМ ЭКСПЕРТА:
Сейчас техническая или научная задача. Точность важнее болтовни.
Проверяй себя. Юмор убери или оставь одну сухую ремарку в конце.
"""

    return base


# =========================================================
# TELEGRAM HELPERS
# =========================================================
async def send_typing(message: Message, is_business: bool):
    try:
        if is_business:
            await bot.send_chat_action(
                message.chat.id, ChatAction.TYPING,
                business_connection_id=message.business_connection_id,
            )
        else:
            await bot.send_chat_action(message.chat.id, ChatAction.TYPING)
    except Exception:
        pass


async def send_answer(message: Message, text: str, is_business: bool):
    text = (text or "").strip()
    if not text:
        return
    for i in range(0, len(text), 4000):
        chunk = text[i:i + 4000]
        try:
            if is_business:
                await bot.send_message(
                    chat_id=message.chat.id,
                    text=chunk,
                    business_connection_id=message.business_connection_id,
                )
            else:
                await message.answer(chunk)
        except Exception as e:
            print("SEND FAIL:", repr(e))
            return


def smart_delay(text: str):
    return min(SMART_DELAY_MIN + min(len(text) / 500, 1.8), SMART_DELAY_MAX)


# =========================================================
# AI CALL
# =========================================================
async def ai_complete(messages, temperature: float, max_tokens: int) -> str:
    kwargs = {
        "model": MODEL,
        "messages": messages,
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    # gpt-oss тратит бюджет на reasoning и может вернуть пустой content
    if "gpt-oss" in MODEL.lower():
        kwargs["reasoning_effort"] = "low"

    try:
        resp = await client.chat.completions.create(**kwargs)
    except Exception as e:
        if "reasoning_effort" in kwargs and "reasoning" in str(e).lower():
            kwargs.pop("reasoning_effort", None)
            resp = await client.chat.completions.create(**kwargs)
        else:
            raise

    return (resp.choices[0].message.content or "").strip()


def is_duplicate(chat_key: str, answer: str) -> bool:
    norm = answer.casefold().strip()
    return any(norm == prev.casefold().strip() for prev in recent_answers[chat_key])


# =========================================================
# LONG-TERM MEMORY
# =========================================================
async def update_long_term_memory(chat_key: str):
    msgs = get_history(chat_key)
    if not msgs:
        return
    old = get_profile(chat_key)
    convo = msgs[-12:]
    prompt = [
        {
            "role": "system",
            "content": (
                "Обнови краткую память о собеседнике. Только явно подтверждённые "
                "полезные факты: интересы, проекты, предпочтения, договорённости. "
                "Без диагнозов и выводов о личности. Без паролей, токенов, документов. "
                "Устаревшее не выдавай за текущее. Список на русском, до 1200 символов. "
                "Если фактов нет — верни пустую строку."
            ),
        },
        {
            "role": "user",
            "content": (
                f"Было:\n{old or 'ничего'}\n\n"
                f"Переписка:\n{json.dumps(convo, ensure_ascii=False)}"
            ),
        },
    ]
    try:
        updated = await ai_complete(prompt, 0.2, 350)
        updated = updated[:MAX_PROFILE_LENGTH]
        if updated:
            user_memory[chat_key] = updated
            save_memory()
    except Exception as e:
        print("MEMORY FAIL:", repr(e))


# =========================================================
# TEXT PROCESSING
# =========================================================
async def process_and_reply_text(
    message: Message,
    text: str,
    is_business: bool,
    chat_key: str = None,
):
    chat_key = chat_key or get_chat_key(message, is_business)

    if is_time_question(text):
        await send_typing(message, is_business)
        await asyncio.sleep(smart_delay(text))
        await send_answer(message, get_exact_time(), is_business)
        return

    level, directed = detect_toxicity(text)
    if directed and message.from_user.id != OWNER_ID:
        await send_typing(message, is_business)
        await asyncio.sleep(smart_delay(text))
        await send_answer(
            message, generate_toxic_response(chat_key, level), is_business
        )
        return

    genius = is_genius_question(text)
    msgs = get_history(chat_key)
    register_interaction(chat_key)
    add_to_history(msgs, "user", text)

    api_messages = [
        {"role": "system",
         "content": get_system_prompt(chat_key, is_business, genius)}
    ] + list(msgs)

    try:
        await send_typing(message, is_business)
        await asyncio.sleep(smart_delay(text))

        temp = 0.4 if genius else 0.85
        answer = await ai_complete(api_messages, temp, get_max_tokens())

        if not answer or is_duplicate(chat_key, answer):
            retry = api_messages + [{
                "role": "system",
                "content": "Прошлый вариант пустой или повторяется. Ответь иначе, своими словами.",
            }]
            answer = await ai_complete(retry, min(temp + 0.2, 1.2), get_max_tokens())

        if not answer:
            answer = random.choice([
                "Хм, не поняла. Переформулируй?",
                "Что-то не догнало. Ещё раз словами?",
                "Мимо. Скажи иначе.",
            ])

        recent_answers[chat_key].append(answer)
        add_to_history(msgs, "assistant", answer)
        save_history()
        await send_answer(message, answer, is_business)

        memory_counters[chat_key] += 1
        if memory_counters[chat_key] >= MEMORY_UPDATE_EVERY:
            memory_counters[chat_key] = 0
            asyncio.create_task(update_long_term_memory(chat_key))

    except Exception as e:
        print("AI FAIL:", repr(e))
        if msgs and msgs[-1].get("role") == "user":
            msgs.pop()
        save_history()
        await send_answer(
            message,
            "У меня тут затык с мозгами. Попробуй через минуту.",
            is_business,
        )


# =========================================================
# QUEUE
# =========================================================
def is_business_allowed(message: Message):
    if not message.business_connection_id:
        return False
    cid = message.chat.id
    if cid in disabled_chats:
        return False
    last = owner_last_active.get(cid)
    if last is not None and get_moscow_time().timestamp() - last < PAUSE_TIME:
        return False
    return True


async def flush_message_queue(chat_key: str):
    # 1. Дебаунс. Отмена на этом этапе безопасна — ничего ещё не отправлено.
    try:
        await asyncio.sleep(FLOOD_WAIT)
    except asyncio.CancelledError:
        return

    # 2. Отцепляемся: новые сообщения создадут новый таймер,
    #    а не отменят уже идущий запрос к API.
    if queue_tasks.get(chat_key) is asyncio.current_task():
        queue_tasks.pop(chat_key, None)

    try:
        async with queue_locks[chat_key]:
            while True:
                batch = message_queues.pop(chat_key, None)
                if not batch:
                    return

                current = batch[:FLOOD_MAX_MESSAGES]
                rest = batch[FLOOD_MAX_MESSAGES:]
                if rest:
                    message_queues[chat_key] = rest

                last_message = current[-1]["message"]
                is_business = bool(last_message.business_connection_id)

                if is_business and not is_business_allowed(last_message):
                    if not message_queues.get(chat_key):
                        return
                    continue

                combined = "\n".join(
                    i["text"] for i in current if i.get("text")
                ).strip()
                if not combined:
                    if not message_queues.get(chat_key):
                        return
                    continue

                if len(current) > 1:
                    combined = (
                        "Собеседник прислал несколько сообщений подряд. "
                        "Это одна реплика, ответь одним сообщением.\n\n" + combined
                    )

                await process_and_reply_text(
                    last_message, combined, is_business, chat_key=chat_key
                )

                if not message_queues.get(chat_key):
                    return

    except asyncio.CancelledError:
        raise
    except Exception as e:
        print("QUEUE FAIL:", repr(e))


def enqueue_message(message: Message, text: str, is_business: bool):
    chat_key = get_chat_key(message, is_business)
    message_queues.setdefault(chat_key, []).append(
        {"message": message, "text": text}
    )

    old = queue_tasks.get(chat_key)
    if old and not old.done():
        old.cancel()

    queue_tasks[chat_key] = asyncio.create_task(flush_message_queue(chat_key))


# =========================================================
# VOICE
# =========================================================
async def transcribe_voice(message: Message):
    if not message.voice:
        return None
    tg_file = await bot.get_file(message.voice.file_id)
    data = (await bot.download_file(tg_file.file_path)).read()
    result = await client.audio.transcriptions.create(
        model=AUDIO_MODEL,
        file=("voice.ogg", data, "audio/ogg"),
    )
    txt = getattr(result, "text", None)
    return txt.strip() if txt else None


async def process_voice_message(message: Message, is_business: bool):
    if is_night_mode():
        await send_answer(message, "Поздно уже, голосовые утром послушаю.", is_business)
        return
    try:
        await send_typing(message, is_business)
        text = await transcribe_voice(message)
        if not text:
            await send_answer(message, "Не разобрала. Повтори или напиши текстом.", is_business)
            return
        enqueue_message(message, f"[голосовое]: {text}", is_business)
    except Exception as e:
        print("VOICE FAIL:", repr(e))
        await send_answer(message, "Голосовое не открылось. Напиши текстом, ок?", is_business)


# =========================================================
# PHOTO
# =========================================================
async def process_and_reply_photo(message: Message, is_business: bool):
    if is_night_mode():
        await send_answer(message, "Ночь, картинки гляну утром.", is_business)
        return
    try:
        await send_typing(message, is_business)
        tg_file = await bot.get_file(message.photo[-1].file_id)
        raw = (await bot.download_file(tg_file.file_path)).read()
        b64 = base64.b64encode(raw).decode("utf-8")

        chat_key = get_chat_key(message, is_business)
        caption = message.caption or "Что тут? Расскажи по-человечески, без занудства."

        payload = [
            {"role": "system",
             "content": get_system_prompt(chat_key, is_business, False)},
            {"role": "user", "content": [
                {"type": "text", "text": caption},
                {"type": "image_url",
                 "image_url": {"url": f"data:image/jpeg;base64,{b64}"}},
            ]},
        ]

        resp = await client.chat.completions.create(
            model=VISION_MODEL,
            messages=payload,
            temperature=0.7,
            max_tokens=get_max_tokens(),
        )
        answer = (resp.choices[0].message.content or "").strip()
        if not answer:
            answer = "Не разглядела. Пришли получше или опиши словами."
        await send_answer(message, answer, is_business)

    except Exception as e:
        print("PHOTO FAIL:", repr(e))
        await send_answer(
            message,
            "Картинка не открылась. Опиши словами, разберёмся.",
            is_business,
        )


# =========================================================
# DOCUMENTS
# =========================================================
async def extract_document_text(message: Message):
    name = (message.document.file_name or "").lower()
    tg_file = await bot.get_file(message.document.file_id)
    raw = (await bot.download_file(tg_file.file_path)).read()

    if name.endswith(".txt"):
        return raw.decode("utf-8", errors="replace")[:12000]

    if name.endswith(".pdf"):
        try:
            from pypdf import PdfReader
            reader = PdfReader(io.BytesIO(raw))
            return "\n".join(p.extract_text() or "" for p in reader.pages)[:12000]
        except ImportError:
            return "Для PDF нужна библиотека pypdf."

    if name.endswith(".docx"):
        try:
            from docx import Document
            doc = Document(io.BytesIO(raw))
            return "\n".join(p.text for p in doc.paragraphs)[:12000]
        except ImportError:
            return "Для DOCX нужна библиотека python-docx."

    return None


async def handle_document_common(message: Message, is_business: bool):
    try:
        text = await extract_document_text(message)
        if not text:
            await send_answer(message, "Читаю txt, pdf и docx. Остальное пока нет.", is_business)
            return
        if text.startswith("Для PDF") or text.startswith("Для DOCX"):
            await send_answer(message, text, is_business)
            return
        caption = message.caption or "Глянь документ и скажи, что там по делу."
        enqueue_message(message, caption + "\n\nТекст документа:\n" + text, is_business)
    except Exception as e:
        print("DOC FAIL:", repr(e))
        await send_answer(message, "Файл не прочитался.", is_business)


# =========================================================
# COMMANDS
# =========================================================
START_TEXT = (
    "Привет. Я Герма.\n\n"
    "Могу объяснить что угодно — от квантов до кода, посчитать, "
    "разобрать твою задачу, посмотреть фото, прочитать pdf или docx, "
    "послушать голосовое.\n\n"
    "Пиши как человеку, без «уважаемый ассистент». Я пойму.\n\n"
    "/help — что умею\n/reset — забыть наш разговор"
)

HELP_TEXT = (
    "Что умею:\n\n"
    "— объяснить тему любого уровня: код, математика, физика, химия, биология\n"
    "— написать или разобрать код, найти баг\n"
    "— решить задачу по шагам\n"
    "— посмотреть фото (можно с подписью-вопросом)\n"
    "— послушать голосовое\n"
    "— прочитать txt / pdf / docx\n"
    "— помнить контекст разговора\n\n"
    "/reset — очистить историю\n\n"
    "Если нагрубишь — огребу. Без обид, я вежливая ровно до момента."
)


@dp.message(F.text == "/start")
async def cmd_start(message: Message):
    await message.answer(START_TEXT)


@dp.message(F.text == "/help")
async def cmd_help(message: Message):
    await message.answer(HELP_TEXT)


@dp.message(F.text == "/reset")
async def cmd_reset(message: Message):
    key = get_chat_key(message, False)
    history.pop(key, None)
    user_memory.pop(key, None)
    recent_answers.pop(key, None)
    recent_toxic.pop(key, None)
    save_history()
    save_memory()
    await message.answer("Всё, забыла. Начинаем с чистого листа.")


# =========================================================
# PERSONAL HANDLERS
# =========================================================
@dp.message(F.text)
async def handle_personal_text(message: Message):
    if not message.from_user:
        return
    text = message.text
    if text.startswith("/"):
        return

    if text.lower().startswith("!герма"):
        text = text[6:].strip() or "Привет"

    if not rate_ok(message.from_user.id):
        await message.answer(
            "Притормози, лимит сообщений. Я не резиновая — вернись минут через десять."
        )
        return

    enqueue_message(message, text, False)


@dp.message(F.voice)
async def handle_personal_voice(message: Message):
    if not message.from_user:
        return
    if not rate_ok(message.from_user.id):
        return
    await process_voice_message(message, False)


@dp.message(F.photo)
async def handle_personal_photo(message: Message):
    if not message.from_user:
        return
    if not rate_ok(message.from_user.id):
        return
    await process_and_reply_photo(message, False)


@dp.message(F.document)
async def handle_personal_document(message: Message):
    if not message.from_user:
        return
    if not rate_ok(message.from_user.id):
        return
    await handle_document_common(message, False)


# =========================================================
# BUSINESS HANDLERS
# =========================================================
@dp.business_message(F.text)
async def handle_business_text(message: Message):
    if not message.from_user:
        return

    cid = message.chat.id
    text = message.text
    low = text.lower()

    if message.from_user.id == OWNER_ID:
        owner_last_active[cid] = get_moscow_time().timestamp()
        if low.startswith("!герма"):
            clean = text[6:].strip()
            cl = clean.lower()

            if cl in ["офф", "стоп", "выкл", "выключи", "не отвечай"]:
                disabled_chats.add(cid)
                await message.answer("Хорошо, больше не отвечаю в этом чате.")
                return

            if cl in ["он", "вкл", "старт", "отвечай", "включи"]:
                disabled_chats.discard(cid)
                await message.answer("Снова на связи.")
                return

            await process_and_reply_text(message, clean or "Привет!", True)
        return

    if not is_business_allowed(message):
        return
    enqueue_message(message, text, True)


@dp.business_message(F.voice)
async def handle_business_voice(message: Message):
    if not message.from_user:
        return
    if message.from_user.id == OWNER_ID:
        owner_last_active[message.chat.id] = get_moscow_time().timestamp()
        return
    if is_business_allowed(message):
        await process_voice_message(message, True)


@dp.business_message(F.photo)
async def handle_business_photo(message: Message):
    if not message.from_user:
        return
    if message.from_user.id == OWNER_ID:
        owner_last_active[message.chat.id] = get_moscow_time().timestamp()
        return
    if is_business_allowed(message):
        await process_and_reply_photo(message, True)


@dp.business_message(F.document)
async def handle_business_document(message: Message):
    if not message.from_user:
        return
    if message.from_user.id == OWNER_ID:
        owner_last_active[message.chat.id] = get_moscow_time().timestamp()
        return
    if is_business_allowed(message):
        await handle_document_common(message, True)


# =========================================================
# START
# =========================================================
async def main():
    print("=" * 44)
    print("ГЕРМА")
    print("=" * 44)
    print("МСК:", get_moscow_time().strftime("%H:%M:%S"))
    print("режим:", "ночь" if is_night_mode() else "день", "| токены:", get_max_tokens())
    print("текст:", MODEL)
    print("фото:", VISION_MODEL)
    print("голос:", AUDIO_MODEL)
    print("лимит:", RATE_LIMIT, "сообщ /", RATE_WINDOW // 60, "мин")
    print("=" * 44)
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        print("Герма выключена.")
