"""rkit serve | dead | replay | purge"""

import argparse
import asyncio
import json
import logging

import uvicorn

from .config import get_settings
from .store import Store, make_pool


async def command(args: argparse.Namespace) -> None:
    async with make_pool(get_settings().database_url.get_secret_value(), 2) as pool:
        store = Store(pool)
        await store.migrate()
        if args.command == "dead":
            for event in await store.list_events("dead", args.route, args.limit):
                print(json.dumps(event, default=str))
        elif args.command == "replay":
            print(f"replayed {len(await store.replay(None, args.route, args.limit, args.per_second))}")
        else:
            print(f"deleted {await store.purge(args.days)}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="rkit", description="n8n reliability kit")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve", help="run the API and the worker")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    for name, text in (("dead", "list dead events"), ("replay", "queue dead events again")):
        p = sub.add_parser(name, help=text)
        p.add_argument("--route")
        p.add_argument("--limit", type=int, default=100)
        if name == "replay":
            p.add_argument("--per-second", type=float, default=5)
    purge = sub.add_parser("purge", help="delete delivered events and finished steps")
    purge.add_argument("--days", type=int, default=30)
    args = parser.parse_args()
    if args.command == "serve":
        logging.basicConfig(level=logging.INFO, format="%(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        uvicorn.run("reliability_kit.api:create_app", factory=True, host=args.host, port=args.port)
    else:
        asyncio.run(command(args))


if __name__ == "__main__":
    main()
