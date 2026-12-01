"""gunicorn 入口：工厂应用。"""

from app import create_app

app = create_app()
