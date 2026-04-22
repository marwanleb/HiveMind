import asyncio
import json
import os
import sys
import logging
from datetime import datetime

import redis.asyncio as redis

from hive.config import STREAM_KEY, REDIS_URL

logger = logging.getLogger(__name__)

# ANSI colors for node differentiation
NODE_COLORS = {
    "node-0": "\033[96m",  # cyan
    "node-1": "\033[93m",  # yellow
    "node-2": "\033[92m",  # green
    "node-3": "\033[95m",  # magenta
    "node-4": "\033[91m",  # red
}
RESET = "\033[0m"
DIM = "\033[2m"


def colorize(node_id: str, text: str) -> str:
    color = NODE_COLORS.get(node_id, "")
    return f"{color}{text}{RESET}"


def format_entry(fields: dict) -> str:
    node = fields.get("node_id", "???")
    msg_type = fields.get("type", "???")
    content = fields.get("content", "")

    if msg_type == "thought":
        prefix = colorize(node, f"[{node}] thought")
        return f"{prefix}: {content}"
    elif msg_type == "meeting_call":
        mid = fields.get("meeting_id", "")[:8]
        prefix = colorize(node, f"[{node}] MEETING CALL ({mid})")
        return f"{prefix}: {content}"
    elif msg_type == "meeting_attend":
        mid = fields.get("meeting_id", "")[:8]
        prefix = colorize(node, f"[{node}]")
        return f"{prefix} joined meeting {mid}"
    elif msg_type == "meeting_contribute":
        mid = fields.get("meeting_id", "")[:8]
        prefix = colorize(node, f"[{node}] ({mid})")
        return f"{prefix}: {content}"
    elif msg_type == "meeting_end_vote":
        mid = fields.get("meeting_id", "")[:8]
        prefix = colorize(node, f"[{node}]")
        return f"{prefix} voted to end {mid}: {content}"
    elif msg_type == "meeting_ended":
        mid = fields.get("meeting_id", "")[:8]
        return f"{DIM}--- meeting {mid} ended ---{RESET}"
    else:
        return f"[{node}] ({msg_type}) {content}"


async def observe(redis_client: redis.Redis):
    """Silent observer — reads the stream, logs to file and console. Never writes."""
    os.makedirs("logs", exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = os.path.join("logs", f"hive_{ts}.jsonl")
    logger.info(f"Observer logging to {log_path}")
    last_id = "0-0"

    with open(log_path, "a", encoding="utf-8") as log_file:
        try:
            while True:
                try:
                    result = await redis_client.xread({STREAM_KEY: last_id}, block=5000)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Observer read error")
                    await asyncio.sleep(2)
                    continue

                if not result:
                    continue

                entries = result[0][1]
                for entry_id, fields in entries:
                    eid = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
                    last_id = eid

                    decoded = {}
                    for k, v in fields.items():
                        key = k.decode() if isinstance(k, bytes) else k
                        val = v.decode() if isinstance(v, bytes) else v
                        decoded[key] = val

                    log_entry = {
                        "stream_id": eid,
                        "observed_at": datetime.now().isoformat(),
                        **decoded,
                    }
                    log_file.write(json.dumps(log_entry) + "\n")
                    log_file.flush()

                    line = format_entry(decoded)
                    try:
                        print(line)
                    except UnicodeEncodeError:
                        print(line.encode("ascii", errors="replace").decode("ascii"))
                    sys.stdout.flush()

        except asyncio.CancelledError:
            logger.info("Observer shutting down")


async def main():
    """Run observer standalone."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    r = redis.from_url(REDIS_URL, decode_responses=False)
    try:
        await observe(r)
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
