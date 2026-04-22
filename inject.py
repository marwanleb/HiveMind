"""Inject a human task into the hive stream and call a meeting.

Usage:
  python inject.py "Build a snake game in Python"
  python inject.py                                  # interactive prompt
"""
import sys
import time
import uuid

import redis

from hive.config import STREAM_KEY, REDIS_URL


def inject(message: str):
    r = redis.from_url(REDIS_URL, decode_responses=True)
    try:
        r.ping()

        meeting_id = str(uuid.uuid4())
        ts = str(time.time())

        r.xadd(STREAM_KEY, {
            "node_id": "human",
            "type": "human_task",
            "content": message,
            "meeting_id": "",
            "ts": ts,
        })

        r.xadd(STREAM_KEY, {
            "node_id": "human",
            "type": "meeting_call",
            "content": f"Human operator task: {message}",
            "meeting_id": meeting_id,
            "ts": ts,
        })

        print(f"Task injected + meeting called ({meeting_id[:8]})")
        print(f"Task: {message}")
    finally:
        r.close()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        inject(" ".join(sys.argv[1:]))
    else:
        msg = input("Task for the hive: ")
        if msg.strip():
            inject(msg.strip())
        else:
            print("Empty message, nothing sent.")
