import asyncio
import os
import threading
from flask import Flask
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)

@app.route("/")
def health():
    return {"status": "ok", "message": "Герма работает"}

@app.route("/health")
def healthcheck():
    return {"alive": True}

def run_bot():
    from bot import main
    asyncio.run(main())

def run_flask():
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", 10000)))

if __name__ == "__main__":
    flask_thread = threading.Thread(target=run_flask, daemon=True)
    flask_thread.start()
    run_bot()
