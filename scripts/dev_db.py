"""локальная dev-база на unix socket; не используется в production."""

import argparse
import os
from pathlib import Path

import pgserver

parser = argparse.ArgumentParser()
parser.add_argument("command", choices=["start", "stop"])
args = parser.parse_args()
os.environ["LC_ALL"] = "C"
os.environ["LANG"] = "C"
root = Path(__file__).resolve().parents[1] / ".runtime"
root.mkdir(exist_ok=True, mode=0o700)
data = root / "dev-postgres"
if args.command == "stop" and not (data / "PG_VERSION").exists():
    print("локальная база не создана")
else:
    server = pgserver.get_server(data, cleanup_mode=None if args.command == "start" else "stop")
    if args.command == "start":
        url = server.get_uri()
        (root / "dev-database-url").write_text(url)
        print(url)
    else:
        server.cleanup()
        print("локальная база остановлена; данные сохранены")
