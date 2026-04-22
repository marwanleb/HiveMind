"""Wait for the hive to signal READY, then alert you.

Usage:
  python wait_ready.py
"""
import asyncio
import sys

import redis.asyncio as redis

from hive.config import STREAM_KEY, REDIS_URL

BOLD = "\033[1m"
GREEN = "\033[92m"
DIM = "\033[2m"
RESET = "\033[0m"


def beep():
    if sys.platform == "win32":
        import winsound
        for _ in range(3):
            winsound.Beep(1000, 300)
    else:
        for _ in range(3):
            print("\a", end="", flush=True)


async def main():
    r = redis.from_url(REDIS_URL, decode_responses=False)
    try:
        await r.ping()

        print(f"{BOLD}Waiting for hive to signal READY...{RESET}")
        print(f"{DIM}Watching stream for any message containing 'READY'{RESET}\n")

        last_id = "$"

        while True:
            result = await r.xread({STREAM_KEY: last_id}, block=5000)
            if not result:
                continue
            for entry_id, fields in result[0][1]:
                last_id = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
                content = fields.get(b"content", b"").decode()
                node = fields.get(b"node_id", b"???").decode()
                msg_type = fields.get(b"type", b"").decode()

                if "READY" in content.upper():
                    print(f"\n{GREEN}{BOLD}*** READY SIGNAL DETECTED ***{RESET}")
                    print(f"{GREEN}From: {node} ({msg_type}){RESET}")
                    print(f"{GREEN}Message: {content}{RESET}\n")

                    beep()

                    print(f"{BOLD}Inject a task with:{RESET}")
                    print(f"  python inject.py \"Your task here\"\n")
                    print(f"{DIM}Still watching...{RESET}")
    finally:
        await r.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nBye.")
