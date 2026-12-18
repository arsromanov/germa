mport asyncio
import os
import re
import json
import base64
import random
from pathlib import Path
from datetime import datetime, timezone, timedelta
from collections import defaultdict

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

OWNER_ID = 5833394263

# Основная текстовая модель
MODEL = os.getenv("AI_MODEL", "openai/gpt-oss-120b")

# Модель распознавания голосовых.
AUDIO_MODEL = os.getenv("AUDIO_MODEL", "whisper-1")

MSK = timezone(timedelta(hours=3))

DAY_TOKENS = 600
NIGHT_TOKENS = 300

NIGHT_START = 23
NIGHT_END = 8

MAX_HISTORY = 15
PAUSE_TIME = 180

# Защита от флуда
FLOOD_WAIT = 1.8
FLOOD_MAX_MESSAGES = 10
SMART_DELAY_MIN = 0.4
SMART_DELAY_MAX = 2.2

# Долговременная память
MEMORY_UPDATE_EVERY = 6
MAX_PROFILE_LENGTH = 1200

HISTORY_FILE = Path("herma_history.json")
MEMORY_FILE = Path("herma_memory.json")
TRUST_FILE = Path("herma_trust.json")

if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN не найден в .env")

if not AI_API_KEY:
    raise ValueError("AI_API_KEY не найден в .env")

client = AsyncOpenAI(
    api_key=AI_API_KEY,
    base_url=AI_BASE_URL or None
)

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


# =========================================================
# GLOBAL DATA
# =========================================================

history = {}
user_memory = {}

disabled_chats = set()
last_user_messages = {}
owner_last_active = {}

message_queues = {}
queue_tasks = {}
queue_locks = defaultdict(asyncio.Lock)

memory_counters = defaultdict(int)


# =========================================================
# PERSISTENCE
# =========================================================

def load_json(path: Path):
    if not path.exists():
        return {}

    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return data if isinstance(data, dict) else {}
    except Exception as error:
        print(f"Не удалось загрузить {path}:", error)
        return {}


def save_json(path: Path, data):
    try:
        temp = path.with_suffix(path.suffix + ".tmp")
        with open(temp, "w", encoding="utf-8") as file:
            json.dump(data, file, ensure_ascii=False, indent=2)
        os.replace(temp, path)
    except Exception as error:
        print(f"Не удалось сохранить {path}:", error)


history = load_json(HISTORY_FILE)
user_memory = load_json(MEMORY_FILE)
trust_stats = load_json(TRUST_FILE)
last_answers = {}


def save_history():
    save_json(HISTORY_FILE, history)


def save_memory():
    save_json(MEMORY_FILE, user_memory)


def get_chat_key(message: Message, is_business: bool):
    user_id = message.from_user.id

    if is_business:
        return f"business:{message.chat.id}:{user_id}"

    return f"personal:{message.chat.id}:{user_id}"


def get_history(chat_key: str):
    if chat_key not in history or not isinstance(history[chat_key], list):
        history[chat_key] = []
    return history[chat_key]


def add_to_history(messages, role, content):
    messages.append({
        "role": role,
        "content": content
    })

    if len(messages) > MAX_HISTORY:
        del messages[:-MAX_HISTORY]


def get_profile(chat_key: str):
    value = user_memory.get(chat_key, "")
    return value if isinstance(value, str) else ""


def get_trust_label(chat_key: str):
    count = int(trust_stats.get(chat_key, {}).get("messages", 0))
    if count < 5:
        return "Новый собеседник"
    if count < 30:
        return "Знакомый собеседник"
    return "Постоянный собеседник"


def register_interaction(chat_key: str):
    stats = trust_stats.setdefault(chat_key, {"messages": 0})
    stats["messages"] = int(stats.get("messages", 0)) + 1
    save_json(TRUST_FILE, trust_stats)


def avoid_exact_repeat(chat_key: str, answer: str):
    previous = last_answers.get(chat_key, "")
    if previous and answer.strip().casefold() == previous.strip().casefold():
        return "Я уже ответила почти так же. Можешь немного уточнить вопрос?"
    last_answers[chat_key] = answer.strip()
    return answer.strip()


# =========================================================
# MOSCOW TIME
# =========================================================

def get_moscow_time():
    return datetime.now(MSK)


def is_night_mode():
    hour = get_moscow_time().hour
    return hour >= NIGHT_START or hour < NIGHT_END


def is_late_night():
    """Глубокая ночь — 1:00–6:00"""
    hour = get_moscow_time().hour
    return 1 <= hour < 6


def is_early_morning():
    """Раннее утро — 6:00–8:00"""
    hour = get_moscow_time().hour
    return 6 <= hour < NIGHT_END


def is_late_evening():
    """Поздний вечер — 21:00–23:00"""
    hour = get_moscow_time().hour
    return 21 <= hour < NIGHT_START


def get_max_tokens():
    if is_late_night():
        return NIGHT_TOKENS - 50  # ещё короче глубокой ночью
    if is_night_mode():
        return NIGHT_TOKENS
    return DAY_TOKENS


def get_time_of_day():
    now = get_moscow_time()

    if is_late_night():
        return "глубокая ночь"
    if is_night_mode():
        return "ночь"
    if is_early_morning():
        return "раннее утро"
    if now.hour < 12:
        return "утро"
    if now.hour < 14:
        return "обед"
    if now.hour < 18:
        return "день"
    if is_late_evening():
        return "поздний вечер"
    return "вечер"


def get_exact_time():
    now = get_moscow_time()

    weekdays = [
        "понедельник", "вторник", "среда", "четверг",
        "пятница", "суббота", "воскресенье"
    ]

    months = [
        "января", "февраля", "марта", "апреля",
        "мая", "июня", "июля", "августа",
        "сентября", "октября", "ноября", "декабря"
    ]

    return (
        f"Сейчас {now.strftime('%H:%M:%S')} по Москве (МСК, UTC+3).\n"
        f"Сегодня {weekdays[now.weekday()]}, "
        f"{now.day} {months[now.month - 1]} {now.year} года."
    )


def is_time_question(text: str):
    text = text.lower().replace("ё", "е")

    phrases = [
        "который час", "сколько времени", "сколько сейчас",
        "текущее время", "какое сегодня число", "какой сегодня день",
        "какая сегодня дата", "дата сегодня", "время у хозяина",
        "сколько времени у хозяина", "назови время", "скажи время",
        "подскажи время", "сегодняшняя дата", "какое число",
        "какой день недели", "время сейчас"
    ]

    return any(phrase in text for phrase in phrases)


# =========================================================
# HUMAN-LIKE VARIATIONS
# =========================================================

def get_greeting_variation():
    """Вариативные реакции на приветствия."""
    return random.choice([
        "Привет! Чем могу помочь?",
        "Здарова. Что нужно?",
        "Привет-привет, слушаю.",
        "О, привет. Что случилось?",
        "Хай. Чем помочь?",
    ])


def get_night_response_prefix():
    """Мягкие ночные реакции."""
    if is_late_night():
        return random.choice([
            "",  # часто без префикса — просто кратко
            "",
            "мм... ",
        ])
    return random.choice([
        "",
        "",
        "",
    ])


def get_typing_delay(text: str, is_night: bool):
    """Ночью печатаем чуть дольше — как будто сонная."""
    base = smart_delay(text)
    if is_late_night():
        return base * 1.3
    if is_night_mode():
        return base * 1.1
    return base


# =========================================================
# AUTOMATIC EXPERT MODE
# =========================================================

def is_genius_question(text: str):
    text = text.lower().replace("ё", "е")

    patterns = [
        r"\bпрограммирован", r"\bpython\b", r"\bjavascript\b",
        r"\bjava\b", r"\bc\+\+", r"\bsql\b", r"\bhtml\b",
        r"\bcss\b", r"\bapi\b", r"\bскрипт\b", r"\bалгоритм",
        r"\bдебаг", r"\bотлад", r"\bисправ", r"\bматемат",
        r"\bархитектур", r"\bоптимизац", r"\bразработ",
        r"\bнейросет", r"\bбаз[аы] данных\b", r"\bсервер\b",
        r"\bтелеграм-бот", r"\bнаписать код\b", r"\bнапиши код\b",
        r"\bпомоги с кодом\b", r"\bнайди ошибку\b",
        r"\bисправь код\b", r"\bреши задачу\b",
        r"\bрешение задачи\b", r"\bпрограмму\b",
        r"\bпрограммный код\b"
    ]

    return any(re.search(pattern, text) for pattern in patterns)


def detect_mood(text: str) -> str:
    """Определяет примерное настроение собеседника."""
    text_lower = text.lower()

    sad_patterns = [
        "грустно", "плохо", "устал", "тяжело", "не могу",
        "депресс", "одиноко", "больно", "плачу", "накрыло",
        "хреново", "паршиво", "отстой", "бесит", "достало"
    ]

    happy_patterns = [
        "круто", "класс", "супер", "отлично", "ура", "рад",
        "счастлив", "кайф", "огонь", "топ", "замечательно",
        "прекрасн", "здорово", "спасибо большое", "благодар"
    ]

    angry_patterns = [
        "задолбал", "блять", "сука", "идиот", "тупой",
        "ненавижу", "раздражает", "выбесил"
    ]

    if any(p in text_lower for p in angry_patterns):
        return "angry"
    if any(p in text_lower for p in sad_patterns):
        return "sad"
    if any(p in text_lower for p in happy_patterns):
        return "happy"
    return "neutral"


# =========================================================
# SYSTEM PROMPT
# =========================================================

def get_system_prompt(user_id: int, chat_key: str, genius=False, mood="neutral"):
    now = get_moscow_time()
    profile = get_profile(chat_key)
    time_of_day = get_time_of_day()
    is_night = is_night_mode()

    # Базовая часть промпта
    prompt = f"""
Ты — Герма, автоматический автоответчик хозяина этого Telegram-аккаунта.

КТО ТЫ:
Если спрашивают, кто ты — отвечай просто и естественно:
«Я — Герма, автоответчик хозяина этого аккаунта».
Не говори «ваш автоответчик» или «ваш персональный помощник».
Ты не притворяешься самим владельцем. Ты — его автоответчик.

ТВОЙ ХАРАКТЕР:
- Ты живая, не робот. Пиши как обычный человек, который иногда отвечает за другого.
- Можешь быть немного ироничной, но не через силу.
- Не сюсюкай и не будь чрезмерно вежливой — это выглядит фальшиво.
- Иногда можешь ответить одним словом, если вопрос простой.
- Не начинай каждое сообщение с «Конечно!» или «Хорошо!».
- Не используй эмодзи в каждом сообщении. Иногда — да, но редко.
- Если собеседник шутит — можешь поддержать, но не пытайся быть стендапером.
- Пиши короткими предложениями, как в мессенджере. Не пиши поэмы.

ОБЩИЙ СТИЛЬ:
1. Пиши естественно, как в переписке. Без канцеляризмов.
2. Не используй пафос и хвастовство.
3. Юмор — редко и к месту. Не вставляй шутку в каждый ответ.
4. Не придумывай искусственные подколы.
5. Не повторяй вопрос собеседника в ответе.
6. Не напоминай, что ты ИИ, если не спрашивают напрямую.
7. Не используй LaTeX без необходимости.
8. Если прислали ссылку — не утверждай, что открыла её, если реально не можешь.
9. Используй строчные буквы чаще заглавных — как в обычной переписке.
10. Точки в конце коротких сообщений можно иногда опускать.

АДАПТАЦИЯ К СОБЕСЕДНИКУ:
Подстраивайся под манеру человека. Если пишет коротко — отвечай коротко.
Если развёрнуто — можешь тоже подробнее. Не копируй стиль, но отражай темп.
"""

    # Настроение собеседника
    if mood == "sad":
        prompt += """
СОБЕСЕДНИКУ ПЛОХО:
Человек сейчас расстроен или устал. Будь мягче, не дави, не шути.
Поддержи по-человечески, без пафосных фраз типа «всё будет хорошо».
Иногда достаточно просто выслушать.
"""
    elif mood == "angry":
        prompt += """
СОБЕСЕДНИК ЗЛИТСЯ:
Не провоцируй, не отвечай сарказмом. Будь спокойной.
Если злится на тебя — признай, если злится на жизнь — просто будь рядом.
"""
    elif mood == "happy":
        prompt += """
СОБЕСЕДНИК В ХОРОШЕМ НАСТРОЕНИИ:
Поддержи позитив, но не переигрывай. Можно порадоваться вместе.
"""

    # Память
    prompt += f"""
ПАМЯТЬ О СОБЕСЕДНИКЕ:
{profile if profile else "Пока нет сохранённых фактов об этом человеке."}

УРОВЕНЬ ЗНАКОМСТВА: {get_trust_label(chat_key)}
Не раскрывай это собеседнику. Просто учитывай для тона.
"""

    # Язык
    prompt += """
ЯЗЫК:
Отвечай на языке последнего сообщения собеседника.
"""

    # Время и режим
    prompt += f"""
ВРЕМЯ:
Сейчас {now.strftime('%H:%M')}, {time_of_day} по Москве.
"""

    if is_late_night():
        prompt += """
ГЛУБОКАЯ НОЧЬ (1:00–6:00):
Ты отвечаешь глубокой ночью. Будь максимально лаконичной.
1-2 предложения максимум на простые вопросы.
Можешь иногда показать, что время позднее — но не играй сонную.
Если вопрос сложный — всё равно ответь полезно, но кратко.
Пиши ещё более расслабленно — как человек, который уже почти спит.
Иногда можно ответить совсем коротко: «да», «неа», «ну ок».
"""
    elif is_night_mode():
        prompt += """
НОЧНОЙ РЕЖИМ (23:00–8:00):
Сейчас ночь. Отвечай короче, чем днём.
Простые вопросы — 1 предложение. Сложные — можно чуть подробнее, но без воды.
Не нужно бодрого тона. Спокойно, по делу, без лишних восклицаний.
Можешь иногда упомянуть, что поздно, но не делай из этого фишку.
"""
    elif is_early_morning():
        prompt += """
РАННЕЕ УТРО (6:00–8:00):
Раннее утро. Тон спокойный, можно чуть сонный, но не переигрывай.
Отвечай нормально, просто без излишней бодрости.
"""
    elif is_late_evening():
        prompt += """
ПОЗДНИЙ ВЕЧЕР (21:00–23:00):
Поздний вечер. Тон расслабленный, можно поспокойнее чем днём.
Не нужно искусственной бодрости.
"""
    else:
        prompt += """
ДНЕВНОЙ РЕЖИМ:
Обычный дневной режим. Отвечай нормально, по ситуации.
Простые вопросы — коротко. Сложные — подробнее.
Можешь быть живой и естественной.
"""

    # Экспертный режим
    if genius:
        prompt += """
ЭКСПЕРТНЫЙ РЕЖИМ:
Перед тобой техническая или математическая задача.
Анализируй внимательно. Если нужен код — давай рабочее решение.
Не выдавай догадки за факты. Если не уверена — скажи.
"""

    # Хозяин
    prompt += """
ЕСЛИ СПРАШИВАЮТ ПРО ХОЗЯИНА:
«Да он там занят, зайдёт позже» — примерно так.
Не вдавайся в подробности.
"""

    return prompt


# =========================================================
# TELEGRAM HELPERS
# =========================================================

async def send_typing(message: Message, is_business: bool):
    try:
        if is_business:
            await bot.send_chat_action(
                message.chat.id,
                ChatAction.TYPING,
                business_connection_id=message.business_connection_id
            )
        else:
            await bot.send_chat_action(message.chat.id, ChatAction.TYPING)
    except Exception:
        pass


async def send_answer(message: Message, text: str, is_business: bool):
    if is_business:
        await bot.send_message(
            chat_id=message.chat.id,
            text=text,
            business_connection_id=message.business_connection_id
        )
    else:
        await message.answer(text)


def smart_delay(text: str):
    """Небольшая естественная пауза, зависящая от длины текста."""
    delay = SMART_DELAY_MIN + min(len(text) / 500, 1.8)
    return min(delay, SMART_DELAY_MAX)


# =========================================================
# LONG-TERM MEMORY
# =========================================================

async def update_long_term_memory(chat_key: str):
    """
    Периодически сжимает историю в короткий профиль собеседника.
    """
    messages = get_history(chat_key)
    if not messages:
        return

    old_profile = get_profile(chat_key)
    conversation = messages[-12:]

    memory_prompt = [
        {
            "role": "system",
            "content": (
                "Обнови краткую долговременную память о собеседнике. "
                "Сохраняй только полезные и явно подтверждённые факты: "
                "предпочтения, интересы, проекты, договорённости. "
                "Не делай диагнозов. Не сохраняй пароли и секреты. "
                "Если факт больше не актуален — не пиши. "
                "Ответ — краткий список на русском, максимум 1200 символов. "
                "Если полезных фактов нет — верни пустую строку."
            )
        },
        {
            "role": "user",
            "content": (
                f"Старая память:\n{old_profile or 'Нет'}\n\n"
                f"Последняя переписка:\n{json.dumps(conversation, ensure_ascii=False)}"
            )
        }
    ]

    try:
        response = await client.chat.completions.create(
            model=MODEL,
            messages=memory_prompt,
            temperature=0.2,
            max_tokens=350
        )

        updated = response.choices[0].message.content or ""
        updated = updated.strip()[:MAX_PROFILE_LENGTH]

        if updated:
            user_memory[chat_key] = updated
        save_memory()

    except Exception as error:
        print("MEMORY UPDATE ERROR:", error)


# =========================================================
# AI TEXT PROCESSING
# =========================================================

async def process_and_reply_text(
    message: Message,
    text: str,
    is_business: bool,
    chat_key: str = None
):
    user_id = message.from_user.id
    chat_key = chat_key or get_chat_key(message, is_business)

    if is_time_question(text):
        await send_typing(message, is_business)
        await asyncio.sleep(get_typing_delay(text, is_night_mode()))
        await send_answer(message, get_exact_time(), is_business)
        return

    genius = is_genius_question(text)
    mood = detect_mood(text)
    msgs = get_history(chat_key)

    register_interaction(chat_key)
    add_to_history(msgs, "user", text)

    api_messages = [
        {
            "role": "system",
            "content": get_system_prompt(user_id, chat_key, genius, mood)
        }
    ] + list(msgs)

    # Температура: ночью чуть ниже — спокойнее ответы
    if is_late_night():
        temperature = 0.55 if not genius else 0.25
    elif is_night_mode():
        temperature = 0.65 if not genius else 0.3
    else:
        temperature = 0.8 if not genius else 0.35

    try:
        await send_typing(message, is_business)
        await asyncio.sleep(get_typing_delay(text, is_night_mode()))

        response = await client.chat.completions.create(
            model=MODEL,
            messages=api_messages,
            temperature=temperature,
            max_tokens=get_max_tokens()
        )

        answer = response.choices[0].message.content

        if not answer or not answer.strip():
            # Разные заглушки для разных режимов
            if is_late_night():
                answer = random.choice([
                    "мм, не совсем поняла. повтори?",
                    "не догоняю. уточни",
                    "что-то не так, попробуй ещё раз"
                ])
            elif is_night_mode():
                answer = random.choice([
                    "Не совсем поняла, повтори?",
                    "Не догоняю. Уточни.",
                    "Что-то не так, попробуй ещё раз."
                ])
            else:
                answer = random.choice([
                    "Не совсем поняла. Повтори?",
                    "Не догоняю, уточни.",
                    "Хм, не совсем ясно. Переформулируй?",
                    "Что-то не так, попробуй ещё раз."
                ])

        answer = avoid_exact_repeat(chat_key, answer.strip())

        add_to_history(msgs, "assistant", answer)
        save_history()

        await send_answer(message, answer, is_business)

        memory_counters[chat_key] += 1
        if memory_counters[chat_key] >= MEMORY_UPDATE_EVERY:
            memory_counters[chat_key] = 0
            asyncio.create_task(update_long_term_memory(chat_key))

    except Exception as error:
        print("AI ERROR:", error)

        if msgs and msgs[-1].get("role") == "user":
            msgs.pop()

        save_history()

        if is_night_mode():
            await send_answer(message, "не получилось. попробуй позже.", is_business)
        else:
            await send_answer(
                message,
                "Не получилось обработать. Попробуй позже.",
                is_business
            )


# =========================================================
# FLOOD PROTECTION / MESSAGE QUEUE
# =========================================================

def is_business_allowed(message: Message):
    if not message.business_connection_id:
        return False

    chat_id = message.chat.id

    if chat_id in disabled_chats:
        return False

    last_owner_time = owner_last_active.get(chat_id)
    if last_owner_time is not None:
        if get_moscow_time().timestamp() - last_owner_time < PAUSE_TIME:
            return False

    return True


async def flush_message_queue(chat_key: str):
    try:
        await asyncio.sleep(FLOOD_WAIT)

        while True:
            batch = message_queues.get(chat_key, [])

            if not batch:
                message_queues.pop(chat_key, None)
                return

            current_batch = batch[:FLOOD_MAX_MESSAGES]
            remaining = batch[FLOOD_MAX_MESSAGES:]

            if remaining:
                message_queues[chat_key] = remaining
            else:
                message_queues.pop(chat_key, None)

            if queue_tasks.get(chat_key) is asyncio.current_task():
                queue_tasks.pop(chat_key, None)

            last_message = current_batch[-1]["message"]
            is_business = bool(last_message.business_connection_id)

            if is_business and not is_business_allowed(last_message):
                continue

            combined_text = "\n".join(
                item["text"] for item in current_batch
                if item.get("text")
            ).strip()

            if not combined_text:
                continue

            if len(current_batch) > 1:
                combined_text = (
                    "Собеседник отправил несколько сообщений подряд. "
                    "Воспринимай их как одну реплику и ответь одним сообщением.\n\n"
                    + combined_text
                )

            async with queue_locks[chat_key]:
                await process_and_reply_text(
                    last_message,
                    combined_text,
                    is_business,
                    chat_key=chat_key
                )

            if not message_queues.get(chat_key):
                return

    except asyncio.CancelledError:
        raise
    except Exception as error:
        print("MESSAGE QUEUE ERROR:", error)
    finally:
        current = queue_tasks.get(chat_key)
        if current is asyncio.current_task():
            queue_tasks.pop(chat_key, None)


def enqueue_message(message: Message, text: str, is_business: bool):
    chat_key = get_chat_key(message, is_business)

    message_queues.setdefault(chat_key, []).append({
        "message": message,
        "text": text
    })

    old_task = queue_tasks.get(chat_key)
    if old_task and not old_task.done():
        old_task.cancel()

    queue_tasks[chat_key] = asyncio.create_task(
        flush_message_queue(chat_key)
    )


# =========================================================
# VOICE MESSAGE TRANSCRIPTION
# =========================================================

async def transcribe_voice(message: Message):
    voice = message.voice
    if not voice:
        return None

    telegram_file = await bot.get_file(voice.file_id)
    downloaded = await bot.download_file(telegram_file.file_path)
    audio_bytes = downloaded.read()

    result = await client.audio.transcriptions.create(
        model=AUDIO_MODEL,
        file=("voice.ogg", audio_bytes, "audio/ogg")
    )

    text = getattr(result, "text", None)
    return text.strip() if text else None


async def process_voice_message(message: Message, is_business: bool):
    if is_late_night():
        await send_answer(
            message,
            "глубокая ночь, голосовые утром обработаю",
            is_business
        )
        return

    if is_night_mode():
        await send_answer(
            message,
            "сейчас ночь, голосовые обработаю утром",
            is_business
        )
        return

    try:
        await send_typing(message, is_business)
        recognized_text = await transcribe_voice(message)

        if not recognized_text:
            await send_answer(
                message,
                "не разобрала голосовое. можешь ещё раз?",
                is_business
            )
            return

        enqueue_message(
            message,
            f"[Голосовое сообщение, распознано]: {recognized_text}",
            is_business
        )

    except Exception as error:
        print("VOICE TRANSCRIPTION ERROR:", error)
        await send_answer(
            message,
            "Не получилось распознать голосовое. Возможно, API не поддерживает распознавание речи.",
            is_business
        )


# =========================================================
# PHOTO PROCESSING
# =========================================================

async def process_and_reply_photo(message: Message, is_business: bool):
    if is_late_night():
        await send_answer(
            message,
            "глубокая ночь, фотки утром посмотрю",
            is_business
        )
        return

    if is_night_mode():
        await send_answer(
            message,
            "сейчас ночь, фотографии обработаю утром",
            is_business
        )
        return

    try:
        await send_typing(message, is_business)

        file_id = message.photo[-1].file_id
        telegram_file = await bot.get_file(file_id)
        downloaded = await bot.download_file(telegram_file.file_path)

        base64_image = base64.b64encode(
            downloaded.read()
        ).decode("utf-8")

        user_id = message.from_user.id
        chat_key = get_chat_key(message, is_business)

        photo_messages = [
            {
                "role": "system",
                "content": get_system_prompt(user_id, chat_key)
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "Посмотри на фотографию и опиши, что на ней. "
                            "Отвечай естественно, как в переписке."
                        )
                    },
                    {
                        "type": "image_url",
                        "image_url": {
                            "url": f"data:image/jpeg;base64,{base64_image}"
                        }
                    }
                ]
            }
        ]

        response = await client.chat.completions.create(
            model=MODEL,
            messages=photo_messages,
            temperature=0.65,
            max_tokens=DAY_TOKENS
        )

        answer = response.choices[0].message.content
        if not answer or not answer.strip():
            answer = "не получилось рассмотреть фотку"

        await send_answer(message, answer.strip(), is_business)

    except Exception as error:
        print("PHOTO ERROR:", error)
        await send_answer(
            message,
            "Не получилось обработать фото. Возможно, модель не поддерживает изображения.",
            is_business
        )


# =========================================================
# DOCUMENTS: TXT / PDF / DOCX
# =========================================================

async def extract_document_text(message):
    import io
    name = (message.document.file_name or "").lower()
    telegram_file = await bot.get_file(message.document.file_id)
    downloaded = await bot.download_file(telegram_file.file_path)
    raw = downloaded.read()

    if name.endswith(".txt"):
        return raw.decode("utf-8", errors="replace")[:12000]
    if name.endswith(".pdf"):
        try:
            from pypdf import PdfReader
            reader = PdfReader(io.BytesIO(raw))
            return "\n".join(page.extract_text() or "" for page in reader.pages)[:12000]
        except ImportError:
            return "Для PDF установи библиотеку pypdf."
    if name.endswith(".docx"):
        try:
            from docx import Document
            doc = Document(io.BytesIO(raw))
            return "\n".join(p.text for p in doc.paragraphs)[:12000]
        except ImportError:
            return "Для DOCX установи библиотеку python-docx."
    return None


async def handle_document_common(message, is_business):
    try:
        text = await extract_document_text(message)
        if not text:
            await send_answer(message, "поддерживаю txt, pdf и docx", is_business)
            return
        if text.startswith("Для PDF") or text.startswith("Для DOCX"):
            await send_answer(message, text, is_business)
            return
        caption = message.caption or "Изучи документ и ответь по его содержанию."
        enqueue_message(message, caption + "\n\nСодержимое документа:\n" + text, is_business)
    except Exception as error:
        print("DOCUMENT ERROR:", error)
        await send_answer(message, "не получилось прочитать документ", is_business)


@dp.message(F.document)
async def personal_document(message):
    if message.from_user and message.from_user.id != OWNER_ID:
        await handle_document_common(message, False)


@dp.business_message(F.document)
async def business_document(message):
    if not message.from_user:
        return
    if message.from_user.id == OWNER_ID:
        owner_last_active[message.chat.id] = get_moscow_time().timestamp()
        return
    if is_business_allowed(message):
        await handle_document_common(message, True)


# =========================================================
# PERSONAL MESSAGES
# =========================================================

@dp.message(F.text == "/reset")
async def reset_personal_history(message: Message):
    chat_key = get_chat_key(message, False)

    history.pop(chat_key, None)
    user_memory.pop(chat_key, None)

    save_history()
    save_memory()

    await message.answer("История и память этого диалога очищены.")


@dp.message(F.text)
async def handle_personal_text(message: Message):
    if not message.from_user:
        return

    if message.text == "/reset":
        return

    if message.from_user.id == OWNER_ID:
        if not message.text.lower().startswith("!герма"):
            return

        user_text = message.text[6:].strip()
        if not user_text:
            user_text = "Привет!"

        await process_and_reply_text(message, user_text, False)
        return

    enqueue_message(message, message.text, False)


@dp.message(F.voice)
async def handle_personal_voice(message: Message):
    if not message.from_user:
        return
    if message.from_user.id == OWNER_ID:
        return

    await process_voice_message(message, False)


@dp.message(F.photo)
async def handle_personal_photo(message: Message):
    if not message.from_user:
        return
    if message.from_user.id == OWNER_ID:
        return

    await process_and_reply_photo(message, False)


# =========================================================
# BUSINESS TEXT
# =========================================================

@dp.business_message(F.text)
async def handle_business_text(message: Message):
    if not message.from_user:
        return

    chat_id = message.chat.id
    now_ts = get_moscow_time().timestamp()

    text = message.text
    text_lower = text.lower()

    if message.from_user.id == OWNER_ID:
        owner_last_active[chat_id] = now_ts

        if text_lower.startswith("!герма"):
            clean_text = text[6:].strip()
            clean_lower = clean_text.lower()

            if clean_lower in [
                "офф", "стоп", "выкл", "выключи", "не отвечай"
            ]:
                disabled_chats.add(chat_id)
                await message.answer("ок, больше не отвечаю тут")
                return

            if clean_lower in [
                "он", "вкл", "старт", "отвечай", "включи"
            ]:
                disabled_chats.discard(chat_id)
                await message.answer("снова на связи")
                return

            await process_and_reply_text(
                message,
                clean_text or "Привет!",
                True
            )

        return

    last_user_messages[chat_id] = text

    if not is_business_allowed(message):
        return

    enqueue_message(message, text, True)


# =========================================================
# BUSINESS VOICE
# =========================================================

@dp.business_message(F.voice)
async def handle_business_voice(message: Message):
    if not message.from_user:
        return

    chat_id = message.chat.id

    if message.from_user.id == OWNER_ID:
        owner_last_active[chat_id] = get_moscow_time().timestamp()
        return

    if not is_business_allowed(message):
        return

    await process_voice_message(message, True)


# =========================================================
# BUSINESS PHOTO
# =========================================================

@dp.business_message(F.photo)
async def handle_business_photo(message: Message):
    if not message.from_user:
        return

    chat_id = message.chat.id

    if message.from_user.id == OWNER_ID:
        owner_last_active[chat_id] = get_moscow_time().timestamp()
        return

    if not is_business_allowed(message):
        return

    await process_and_reply_photo(message, True)


# =========================================================
# START
# =========================================================

async def main():
    print("================================")
    print("ГЕРМА ЗАПУЩЕНА")
    print("================================")
    print("Время МСК:", get_moscow_time().strftime("%H:%M:%S"))
    print("Режим:", get_time_of_day())
    print("Память собеседников: ON")
    print("Умная задержка: ON")
    print("Распознавание голосовых: ON")
    print("Защита от флуда: ON")
    print("Контекст диалога: ON")
    print("Адаптация к настроению: ON")
    print("================================")

    await dp.start_polling(
        bot,
        allowed_updates=dp.resolve_used_update_types()
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        print("Герма выключена.")
