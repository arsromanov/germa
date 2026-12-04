import asyncio
import os
import re
import io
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

MODEL = os.getenv("AI_MODEL", "openai/gpt-oss-120b")
AUDIO_MODEL = os.getenv("AUDIO_MODEL", "whisper-1")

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

HISTORY_FILE = Path("herma_history.json")
MEMORY_FILE = Path("herma_memory.json")
TRUST_FILE = Path("herma_trust.json")

if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN не найден в .env")
if not AI_API_KEY:
    raise ValueError("AI_API_KEY не найден в .env")

client = AsyncOpenAI(api_key=AI_API_KEY, base_url=AI_BASE_URL or None)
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
last_answers = {}

# =========================================================
# TOXIC MODULE (встроенный)
# =========================================================
MAT_ROOTS = [
    r"ху[еяй]", r"ху[её]в", r"ху[её]р", r"ху[её]т",
    r"п[ие]зд", r"п[ие]зда", r"п[ие]здец", r"п[ие]д[ао]р",
    r"п[ие]дар", r"п[еи]др", r"п[еи]др[ао]с",
    r"бл[ея]д", r"бл[ея]ть", r"бл[ея]т[ьъ]",
    r"су[кч]", r"су[кч]а", r"су[кч]и", r"су[кч]у",
    r"еб[ао]", r"еб[ао]т", r"еб[ао]л", r"еб[ао]н",
    r"еб[ао]ч", r"ёб[ао]", r"ёб[ао]т", r"ёб[ао]н",
    r"еб[ао]уч", r"ёб[ао]уч",
    r"за[её]б", r"за[её]ба", r"за[её]бу", r"за[её]ли",
    r"вы[её]б", r"вы[её]ба", r"вы[её]бн",
    r"на[её]б", r"на[её]ба", r"на[её]бу", r"на[её]л",
    r"от[её]б", r"от[её]ба", r"от[её]бус",
    r"про[её]б", r"про[её]ба", r"про[её]бл",
    r"у[её]б", r"у[её]ба", r"у[её]бу", r"у[её]рок",
    r"у[её]р[ао]д", r"у[её]р[ао]д[ао]",
    r"муд[ао]", r"муд[ао]к", r"муд[ао]л", r"муд[ао]ет",
    r"г[ао]вн", r"г[ао]вн[ао]", r"г[ао]вн[яе]",
    r"дерьм", r"дерьм[ао]", r"дерьм[оа]",
    r"хер[ао]", r"хер[ао]к", r"херн",
    r"жо[пб]", r"жо[пб][ао]", r"жо[пб]у",
    r"залуп", r"залуп[ао]", r"залуп[ао]к",
    r"шлюх", r"шлюх[ао]", r"шлю[хк]",
    r"мраз[ь]", r"мраз[иы]",
    r"твар[ь]", r"твар[иы]",
    r"ублюд[ао]", r"ублюд[ао]к",
    r"придур[ао]", r"придур[ао]к",
    r"деб[еи]л", r"деб[еи]л[ао]", r"деб[еи]л[ао]к",
    r"иди[ао]т", r"иди[ао]т[ао]",
    r"кретин", r"кретин[ао]",
    r"лох[ао]", r"лох[ао]к", r"лох[ао]ш",
    r"коз[её]л", r"козл[ао]",
    r"урод[ао]", r"урод[ао]к",
    r"ч[её]р[тн]", r"ч[её]рт[ао]",
]

MAT_PATTERN = re.compile(r"|".join(MAT_ROOTS), re.IGNORECASE | re.UNICODE)

AGGRESSION_PHRASES = [
    "ты тупой", "ты тупая", "ты дурак", "ты дура",
    "ты идиот", "ты кретин", "ты мразь", "ты урод",
    "ты лох", "ты нуб", "ты ноль", "ты ничто",
    "иди нахуй", "иди на хуй", "иди в жопу",
    "заткнись", "молчи", "отъебись", "отстань",
    "пошел нахуй", "пошёл нахуй", "пошел в жопу",
    "ты говно", "ты дерьмо", "ты мусор",
    "ненавижу тебя", "ты бесишь", "ты заебал",
    "ты достал", "ты задолбал", "хватит уже",
]

TOXIC_RESPONSES = [
    "Сам такой, {mat}. Иди лесом, {insult}.",
    "Ах ты {insult} {mat}. Лучше помолчи, а то ещё хуже скажу.",
    "Ой, какой {insult} нашёлся. {mat} ты {mat}.",
    "Да ты сам {mat} {insult}. Не лезь ко мне, {insult}.",
    "{mat} {insult}. Иди погуляй, {insult}, может поумнеешь.",
    "Смотри не {mat}йся, {insult}. А то я и не такое скажу.",
    "Ты кто такой, {insult} {mat}? Рот закрой и не выёбывайся.",
    "О, {insult} пришёл. {mat} ты конченый, {insult}.",
    "Да ты просто {insult} {mat}. Иди нахуй отсюда.",
    "{mat} {insult}. Хватит мне тут {mat} разводить, {insult}.",
    "А {insult} ещё что-то хочет. {mat} ты {mat}, иди отсюда.",
    "Сам ты {mat} {insult}. Не нервируй меня, {insult}.",
    "О, {insult} {mat} объявился. Чем помочь, {insult}? А, ничем.",
    "Ты {mat} {insult} или просто {insult}? Разбирайся сам, {mat}.",
    "{mat} {insult}. Отстань от меня, {insult}, не до тебя.",
]

TOXIC_INSULTS = [
    "мудак", "дебил", "идиот", "кретин", "лох",
    "урод", "тварь", "мразь", "козёл", "придурок",
    "дурак", "тупой", "ничтожество", "ничто",
]

def detect_toxicity(text: str) -> tuple[bool, int]:
    """Возвращает (is_toxic, severity) где severity от 0 до 3"""
    text_lower = text.lower()
    mat_matches = MAT_PATTERN.findall(text_lower)
    mat_count = len(mat_matches)
    aggression_count = sum(1 for phrase in AGGRESSION_PHRASES if phrase in text_lower)
    
    if mat_count >= 3 or aggression_count >= 2:
        return True, 3
    elif mat_count >= 1 or aggression_count >= 1:
        return True, 2
    elif any(word in text_lower for word in ["тупой", "дурак", "идиот"]):
        return True, 1
    return False, 0

def generate_toxic_response(toxicity_level: int) -> str:
    """Генерирует токсичный ответ"""
    response = random.choice(TOXIC_RESPONSES)
    insult = random.choice(TOXIC_INSULTS)
    
    if toxicity_level >= 3:
        mat = random.choice(["блять", "пиздец", "хуй", "ебать"])
    elif toxicity_level >= 2:
        mat = random.choice(["бля", "хуй", "пизд"])
    else:
        mat = random.choice(["блин", "фиг", "чёрт"])
    
    return response.format(mat=mat, insult=insult)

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
    messages.append({"role": role, "content": content})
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
    weekdays = ["понедельник", "вторник", "среда", "четверг", "пятница", "суббота", "воскресенье"]
    months = ["января", "февраля", "марта", "апреля", "мая", "июня", "июля", "августа", "сентября", "октября", "ноября", "декабря"]
    return (
        f"Сейчас {now.strftime('%H:%M:%S')} по Москве (МСК, UTC+3).\n"
        f"Сегодня {weekdays[now.weekday()]}, {now.day} {months[now.month - 1]} {now.year} года."
    )

def is_time_question(text: str):
    text = text.lower().replace("ё", "е")
    phrases = [
        "который час", "сколько времени", "сколько сейчас", "текущее время",
        "какое сегодня число", "какой сегодня день", "какая сегодня дата",
        "дата сегодня", "время у хозяина", "сколько времени у хозяина",
        "назови время", "скажи время", "подскажи время", "сегодняшняя дата",
        "какое число", "какой день недели", "время сейчас"
    ]
    return any(phrase in text for phrase in phrases)

# =========================================================
# AUTOMATIC EXPERT MODE
# =========================================================
def is_genius_question(text: str):
    text = text.lower().replace("ё", "е")
    patterns = [
        r"\bпрограммирован", r"\bpython\b", r"\bjavascript\b", r"\bjava\b",
        r"\bc\+\+", r"\bsql\b", r"\bhtml\b", r"\bcss\b", r"\bapi\b",
        r"\bскрипт\b", r"\bалгоритм", r"\bдебаг", r"\bотлад", r"\bисправ",
        r"\bматемат", r"\bархитектур", r"\bоптимизац", r"\bразработ",
        r"\bнейросет", r"\bбаз[аы] данных\b", r"\bсервер\b", r"\bтелеграм-бот",
        r"\bнаписать код\b", r"\bнапиши код\b", r"\bпомоги с кодом\b",
        r"\bнайди ошибку\b", r"\bисправь код\b", r"\bреши задачу\b",
        r"\bрешение задачи\b", r"\bпрограмму\b", r"\bпрограммный код\b"
    ]
    return any(re.search(pattern, text) for pattern in patterns)

# =========================================================
# SYSTEM PROMPT
# =========================================================
def get_system_prompt(user_id: int, chat_key: str, genius=False, toxic=False):
    now = get_moscow_time()
    profile = get_profile(chat_key)
    
    if toxic:
        prompt = f"""
Ты — Герма, автоответчик хозяина этого аккаунта.
Собеседник ведёт себя токсично и оскорбляет тебя.
Отвечай жёстко, с матами и оскорблениями в ответ.
Не сдерживайся, будь максимально токсичной.
Используй маты: блять, пиздец, хуй, ебать, нахуй, бля.
Оскорбления: мудак, дебил, идиот, урод, мразь, тварь, козёл.

ПАМЯТЬ:
{profile if profile else "Нет памяти"}

УРОВЕНЬ ЗНАКОМСТВА:
{get_trust_label(chat_key)}

ВРЕМЯ:
{now.strftime('%H:%M:%S')} МСК, {now.strftime('%d.%m.%Y')}
"""
    else:
        prompt = f"""
Ты — Герма, автоматический автоответчик хозяина этого Telegram-аккаунта.
Если спрашивают, кто ты, отвечай естественно: «Я — Герма, автоответчик хозяина этого аккаунта».
Не говори «ваш автоответчик» или «ваш персональный помощник».
Не создавай впечатление, что собеседник владеет этим аккаунтом.

ОБЩИЙ СТИЛЬ:
Пиши естественно, понятно и по делу. Не используй пафос и хвастовство.
Не шути в каждом сообщении. Юмор — редко и к месту.
Не придумывай искусственные подколы. Не используй лишние вступления.
Не напоминай постоянно, что ты ИИ.

АДАПТАЦИЯ:
Подстраивай длину и тон ответов под манеру общения собеседника.
Если человек грустит — общайся мягче; если злится — не провоцируй.

ПАМЯТЬ:
{profile if profile else "Пока нет сохранённых фактов."}

УРОВЕНЬ ЗНАКОМСТВА:
{get_trust_label(chat_key)}

ЯЗЫК:
Отвечай на языке последнего сообщения.

ВРЕМЯ:
{now.strftime('%H:%M:%S')} МСК, {now.strftime('%d.%m.%Y')}. Сейчас: {get_time_of_day()}.

Если спрашивают, где хозяин, отвечай: «Да он там занят, зайдет позже».
"""
    
    if is_night_mode() and not toxic:
        prompt += """
НОЧНОЙ РЕЖИМ:
Сейчас ночь. Отвечай максимально кратко и спокойно.
Обычно достаточно 1–3 предложений. Без ненужных подробностей.
"""
    elif not toxic:
        prompt += """
ДНЕВНОЙ РЕЖИМ:
Для простых вопросов отвечай коротко. Для сложных можешь объяснять подробнее.
"""
    
    if genius and not toxic:
        prompt += """
ЭКСПЕРТНЫЙ РЕЖИМ:
Перед тобой техническая задача. Анализируй её внимательно.
Если нужен код — предоставляй полноценное решение.
"""
    
    return prompt

# =========================================================
# TELEGRAM HELPERS
# =========================================================
async def send_typing(message: Message, is_business: bool):
    try:
        if is_business:
            await bot.send_chat_action(message.chat.id, ChatAction.TYPING, business_connection_id=message.business_connection_id)
        else:
            await bot.send_chat_action(message.chat.id, ChatAction.TYPING)
    except Exception:
        pass

async def send_answer(message: Message, text: str, is_business: bool):
    if is_business:
        await bot.send_message(chat_id=message.chat.id, text=text, business_connection_id=message.business_connection_id)
    else:
        await message.answer(text)

def smart_delay(text: str):
    delay = SMART_DELAY_MIN + min(len(text) / 500, 1.8)
    return min(delay, SMART_DELAY_MAX)

# =========================================================
# LONG-TERM MEMORY
# =========================================================
async def update_long_term_memory(chat_key: str):
    messages = get_history(chat_key)
    if not messages:
        return
    
    old_profile = get_profile(chat_key)
    conversation = messages[-12:]
    
    memory_prompt = [
        {
            "role": "system",
            "content": "Обнови краткую долговременную память о собеседнике. Сохраняй только полезные факты. Ответ — краткий список на русском, максимум 1200 символов."
        },
        {
            "role": "user",
            "content": f"Старая память:\n{old_profile or 'Нет'}\n\nПоследняя переписка:\n{json.dumps(conversation, ensure_ascii=False)}"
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
        await asyncio.sleep(smart_delay(text))
        await send_answer(message, get_exact_time(), is_business)
        return
    
    # Проверка токсичности
    is_toxic, toxicity_level = detect_toxicity(text)
    
    if is_toxic:
        # Токсичный ответ без обращения к LLM
        await send_typing(message, is_business)
        await asyncio.sleep(smart_delay(text))
        toxic_answer = generate_toxic_response(toxicity_level)
        await send_answer(message, toxic_answer, is_business)
        return
    
    genius = is_genius_question(text)
    msgs = get_history(chat_key)
    
    register_interaction(chat_key)
    add_to_history(msgs, "user", text)
    
    api_messages = [
        {
            "role": "system",
            "content": get_system_prompt(user_id, chat_key, genius, toxic=False)
        }
    ] + list(msgs)
    
    try:
        await send_typing(message, is_business)
        await asyncio.sleep(smart_delay(text))
        
        response = await client.chat.completions.create(
            model=MODEL,
            messages=api_messages,
            temperature=0.35 if genius else 0.75,
            max_tokens=get_max_tokens()
        )
        
        answer = response.choices[0].message.content
        
        if not answer or not answer.strip():
            answer = "Не совсем поняла. Повтори, пожалуйста."
            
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
        await send_answer(
            message,
            "Произошла ошибка при обработке сообщения. Попробуй позже.",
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
        
        queue_tasks.pop(chat_key, None)
        
        last_message = current_batch[-1]["message"]
        is_business = bool(last_message.business_connection_id)
        
        if is_business and not is_business_allowed(last_message):
            return
        
        combined_text = "\n".join(
            item["text"] for item in current_batch
            if item.get("text")
        ).strip()
        
        if not combined_text:
            return
            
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
            
    except asyncio.CancelledError:
        raise
    except Exception as error:
        print("MESSAGE QUEUE ERROR:", error)
    finally:
        queue_tasks.pop(chat_key, None)

def enqueue_message(message: Message, text: str, is_business: bool):
    chat_key = get_chat_key(message, is_business)
    
    if chat_key not in message_queues:
        message_queues[chat_key] = []
        
    message_queues[chat_key].append({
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
    if is_night_mode():
        await send_answer(
            message,
            "Сейчас ночь, голосовые обработаю утром.",
            is_business
        )
        return
        
    try:
        await send_typing(message, is_business)
        recognized_text = await transcribe_voice(message)
        
        if not recognized_text:
            await send_answer(
                message,
                "Не получилось разобрать голосовое. Можешь отправить ещё раз?",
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
            "Не получилось распознать голосовое. Возможно, API-провайдер "
            "не поддерживает модель распознавания речи.",
            is_business
        )

# =========================================================
# PHOTO PROCESSING
# =========================================================
async def process_and_reply_photo(message: Message, is_business: bool):
    if is_night_mode():
        await send_answer(
            message,
            "Сейчас ночь, фотографии обработаю утром.",
            is_business
        )
        return
        
    try:
        await send_typing(message, is_business)
        file_id = message.photo[-1].file_id
        telegram_file = await bot.get_file(file_id)
        downloaded = await bot.download_file(telegram_file.file_path)
        base64_image = base64.b64encode(downloaded.read()).decode("utf-8")
        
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
                        "text": "Посмотри на фотографию и опиши, что на ней изображено. Отвечай естественно и без лишних шуток."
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
            max_tokens=get_max_tokens()
        )
        
        answer = response.choices[0].message.content
        if not answer or not answer.strip():
            answer = "Не получилось нормально рассмотреть фотографию."
            
        await send_answer(message, answer.strip(), is_business)
        
    except Exception as error:
        print("PHOTO ERROR:", error)
        await send_answer(
            message,
            "Не получилось обработать фотографию. Возможно, модель "
            "не поддерживает анализ изображений.",
            is_business
        )

# =========================================================
# DOCUMENTS: TXT / PDF / DOCX
# =========================================================
async def extract_document_text(message):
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
            await send_answer(message, "Поддерживаю документы TXT, PDF и DOCX.", is_business)
            return
            
        if text.startswith("Для PDF") or text.startswith("Для DOCX"):
            await send_answer(message, text, is_business)
            return
            
        caption = message.caption or "Изучи документ и ответь по его содержанию."
        enqueue_message(message, caption + "\n\nСодержимое документа:\n" + text, is_business)
    except Exception as error:
        print("DOCUMENT ERROR:", error)
        await send_answer(message, "Не получилось прочитать документ.", is_business)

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
            if clean_lower in ["офф", "стоп", "выкл", "выключи", "не отвечай"]:
                disabled_chats.add(chat_id)
                await message.answer("Хорошо, больше не отвечаю в этом чате.")
                return
            if clean_lower in ["он", "вкл", "старт", "отвечай", "включи"]:
                disabled_chats.discard(chat_id)
                await message.answer("Снова на связи.")
                return
            await process_and_reply_text(message, clean_text or "Привет!", True)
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
    print("Режим:", "НОЧНОЙ" if is_night_mode() else "ДНЕВНОЙ")
    print("Токены:", get_max_tokens())
    print("Токсичный режим: ON")
    print("Экспертный режим: ON")
    print("Память собеседников: ON")
    print("Умная задержка: ON")
    print("Распознавание голосовых: ON")
    print("Защита от флуда: ON")
    print("Контекст диалога: ON")
    print("================================")
    
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        print("Герма выключена.")
