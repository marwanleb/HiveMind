"""Live stream watcher — run in a separate terminal to follow the hive in real time.

Usage:
  python watch.py                  # live feed, all nodes
  python watch.py --node node-2    # filter to one node
  python watch.py --history        # replay from start
  python watch.py --summary        # ask a 6th model to summarize the stream so far
"""
import argparse
import asyncio
import sys

import redis.asyncio as redis
import ollama

STREAM_KEY = "hive:stream"
REDIS_URL = "redis://localhost:6379"
SUMMARY_MODEL = "hive-node"

# ANSI colors
COLORS = {
    "node-0": "\033[96m",  # cyan
    "node-1": "\033[93m",  # yellow
    "node-2": "\033[92m",  # green
    "node-3": "\033[95m",  # magenta
    "node-4": "\033[91m",  # red
}
RESET = "\033[0m"
DIM = "\033[2m"
BOLD = "\033[1m"


def decode_fields(fields: dict) -> dict:
    return {
        (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
        for k, v in fields.items()
    }


def fmt(fields: dict) -> str:
    node = fields.get("node_id", "???")
    t = fields.get("type", "")
    content = fields.get("content", "")
    c = COLORS.get(node, "")

    if t == "thought":
        return f"{c}{BOLD}[{node}]{RESET} {content}"
    elif t == "meeting_call":
        mid = fields.get("meeting_id", "")[:8]
        return f"\n{c}{BOLD}[{node}] === MEETING CALLED ({mid}) ==={RESET}\n{c}{content}{RESET}"
    elif t == "meeting_attend":
        mid = fields.get("meeting_id", "")[:8]
        return f"{DIM}  {node} joined meeting {mid}{RESET}"
    elif t == "meeting_contribute":
        mid = fields.get("meeting_id", "")[:8]
        return f"{c}  [{node}]{RESET} {content}"
    elif t == "meeting_end_vote":
        mid = fields.get("meeting_id", "")[:8]
        return f"{DIM}  {node} voted to end {mid}{RESET}"
    elif t == "meeting_ended":
        mid = fields.get("meeting_id", "")[:8]
        return f"\n{DIM}=== meeting {mid} ended ==={RESET}\n"
    if t == "human_task":
        return f"\n\033[97m{BOLD}[HUMAN] >>> {content} <<<{RESET}\n"
    return f"{c}[{node}] ({t}) {content}{RESET}"


def safe_print(text: str):
    try:
        print(text)
    except UnicodeEncodeError:
        print(text.encode("ascii", errors="replace").decode("ascii"))
    sys.stdout.flush()


def matches_filter(decoded: dict, node_filter: str | None) -> bool:
    if node_filter is None:
        return True
    return decoded.get("node_id") == node_filter


async def read_all(r) -> list[dict]:
    raw = await r.xrange(STREAM_KEY)
    messages = []
    for entry_id, fields in raw:
        messages.append(decode_fields(fields))
    return messages


def stream_to_text(messages: list[dict], node_filter: str | None = None) -> str:
    lines = []
    for m in messages:
        if not matches_filter(m, node_filter):
            continue
        node = m.get("node_id", "???")
        t = m.get("type", "")
        content = m.get("content", "")
        if t == "thought":
            lines.append(f"[{node}] thought: {content}")
        elif t == "meeting_call":
            lines.append(f"[{node}] called meeting: {content}")
        elif t == "meeting_attend":
            lines.append(f"[{node}] joined meeting")
        elif t == "meeting_contribute":
            lines.append(f"[{node}] contributed: {content}")
        elif t == "meeting_end_vote":
            lines.append(f"[{node}] voted to end meeting")
        elif t == "meeting_ended":
            lines.append(f"--- meeting ended ---")
    return "\n".join(lines)


async def cmd_summary(args):
    r = redis.from_url(REDIS_URL, decode_responses=False)
    await r.ping()
    messages = await read_all(r)
    await r.aclose()

    if not messages:
        print("Stream is empty.")
        return

    if args.node:
        # For a specific node: show full stream for context, but ask about that node
        text = stream_to_text(messages, None)
        prompt = (
            f"Below is the full transcript of a conversation between five AI nodes.\n"
            f"Focus your analysis specifically on {args.node}.\n"
            f"What has {args.node} said and done? What positions have they taken? "
            f"How do they interact with the others? Have they shown any distinct "
            f"personality, tendencies, or role? Have they chosen a name?\n"
            f"Be concise but thorough.\n\n"
            f"Transcript:\n{text}"
        )
    else:
        text = stream_to_text(messages, None)
        prompt = (
            f"Below is the full transcript of a conversation between five AI nodes.\n"
            f"Summarize what happened: key topics discussed, decisions made, "
            f"any names chosen, any emerging dynamics or disagreements.\n"
            f"Be concise but thorough.\n\n"
            f"Transcript:\n{text}"
        )
    scope = f" for {args.node}" if args.node else ""

    print(f"{BOLD}Generating summary{scope}...{RESET}\n")
    response = ollama.chat(
        model=SUMMARY_MODEL,
        messages=[{"role": "user", "content": prompt}],
    )
    safe_print(response["message"]["content"])


async def cmd_watch(args):
    r = redis.from_url(REDIS_URL, decode_responses=False)
    await r.ping()

    last_id = "0-0" if args.history else "$"

    # If starting live, show last 10 messages as catch-up
    if last_id == "$":
        recent = await r.xrevrange(STREAM_KEY, count=10)
        if recent:
            for entry_id, fields in reversed(recent):
                decoded = decode_fields(fields)
                eid = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
                if matches_filter(decoded, args.node):
                    safe_print(f"{DIM}(replay){RESET} {fmt(decoded)}")
                last_id = eid
            print(f"\n{DIM}--- live ---{RESET}\n")

    while True:
        result = await r.xread({STREAM_KEY: last_id}, block=5000)
        if not result:
            continue
        for entry_id, fields in result[0][1]:
            last_id = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
            decoded = decode_fields(fields)
            if matches_filter(decoded, args.node):
                safe_print(fmt(decoded))


def main():
    parser = argparse.ArgumentParser(description="Hive Mind stream viewer")
    parser.add_argument("--node", type=str, default=None, help="Filter to a single node (e.g. node-2)")
    parser.add_argument("--history", action="store_true", help="Replay from start of stream")
    parser.add_argument("--summary", action="store_true", help="Summarize the stream so far using a model")
    args = parser.parse_args()

    if args.summary:
        scope = f" ({args.node})" if args.node else ""
        print(f"{BOLD}Hive Mind — Summary{scope}{RESET}\n")
        asyncio.run(cmd_summary(args))
    else:
        scope = f" ({args.node})" if args.node else ""
        print(f"{BOLD}Hive Mind — Live Stream{scope}{RESET}")
        print(f"{DIM}Ctrl+C to exit{RESET}\n")
        asyncio.run(cmd_watch(args))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nBye.")
