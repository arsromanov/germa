import asyncio
from bot import dp, bot

async def main():
    print("Бот запущен на Render")
    # Запускаем бота напрямую
    await dp.start_polling(bot, allowed_updates=["message", "business_message"])

if __name__ == "__main__":
    asyncio.run(main())
