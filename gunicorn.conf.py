# Loaded automatically by gunicorn. Threads keep the app responsive while one request is slow
# (e.g. a Google Sheet pull or a Telegram call).
workers = 1
threads = 8
timeout = 120
