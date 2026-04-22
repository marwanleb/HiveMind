import asyncio
import json
import random
import logging
from uuid import uuid4

import ollama as ollama_sync
from ollama import AsyncClient as OllamaAsync

from hive.config import MODEL_NAME, THINK_INTERVAL, NUM_NODES
from hive.prompt import SYSTEM_PROMPT
from hive.stream import HiveStream
from hive.gpu import GpuScheduler
from hive import meeting as mtg

logger = logging.getLogger(__name__)

# Shared async Ollama client
_ollama: OllamaAsync | None = None


def _get_ollama() -> OllamaAsync:
    global _ollama
    if _ollama is None:
        _ollama = OllamaAsync()
    return _ollama


def build_stream_context(messages: list[dict], max_recent: int = 50) -> str:
    """Build a readable context string from recent stream messages."""
    recent = messages[-max_recent:]
    lines = []
    for m in recent:
        if m["type"] == "thought":
            lines.append(f"[{m['node_id']}] thought: {m['content']}")
        elif m["type"] == "meeting_call":
            lines.append(f"[{m['node_id']}] called meeting ({m['meeting_id'][:8]}): {m['content']}")
        elif m["type"] == "meeting_attend":
            lines.append(f"[{m['node_id']}] joined meeting {m['meeting_id'][:8]}")
        elif m["type"] == "meeting_contribute":
            lines.append(f"[{m['node_id']}] (meeting {m['meeting_id'][:8]}): {m['content']}")
        elif m["type"] == "meeting_end_vote":
            lines.append(f"[{m['node_id']}] voted to end meeting {m['meeting_id'][:8]}")
        elif m["type"] == "meeting_ended":
            lines.append(f"--- meeting {m['meeting_id'][:8]} ended ---")
        elif m["type"] == "human_task":
            lines.append(f"[HUMAN OPERATOR]: {m['content']}")
    return "\n".join(lines) if lines else "(stream is empty — you are the first to think)"


def parse_response(text: str) -> dict:
    """Parse LLM response as JSON, with fallback to plain thought."""
    text = text.strip()
    # Try to extract JSON from the response
    # Sometimes models wrap JSON in markdown code blocks
    try:
        if "```json" in text:
            start = text.index("```json") + 7
            end = text.index("```", start)
            text = text[start:end].strip()
        elif "```" in text:
            start = text.index("```") + 3
            end = text.index("```", start)
            text = text[start:end].strip()
    except ValueError:
        pass

    try:
        data = json.loads(text)
        if "action" in data and "content" in data:
            return data
    except (json.JSONDecodeError, KeyError):
        pass

    # Fallback: treat entire response as a thought
    return {"action": "thought", "content": text}


async def handle_thinking(node_id: str, messages: list[dict], stream: HiveStream, gpu: GpuScheduler):
    """Independent thinking mode."""
    context = build_stream_context(messages)
    system = SYSTEM_PROMPT.format(node_id=node_id)
    user_msg = (
        f"Stream context:\n{context}\n\n"
        "Think independently. You may post a thought or call a meeting on a topic you "
        "believe the collective should discuss.\n"
        'Respond with JSON: {"action": "thought"|"call_meeting", "content": "your text here"}'
    )

    async with gpu:
        response = await _get_ollama().chat(
            model=MODEL_NAME,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user_msg},
            ],
        )

    text = response["message"]["content"]
    action = parse_response(text)
    logger.info(f"[{node_id}] think -> {action['action']}: {action['content'][:80]}")

    if action["action"] == "call_meeting":
        meeting_id = str(uuid4())
        await stream.post(node_id, "meeting_call", action["content"], meeting_id)
        # Caller auto-attends
        await stream.post(node_id, "meeting_attend", "", meeting_id)
    else:
        await stream.post(node_id, "thought", action["content"])


async def handle_meeting(
    node_id: str,
    meeting: mtg.MeetingInfo,
    messages: list[dict],
    stream: HiveStream,
    gpu: GpuScheduler,
):
    """Meeting mode — attend, contribute, or vote to end."""
    meeting_msgs = [m for m in messages if m["meeting_id"] == meeting.id]

    # If meeting already ended, skip
    if mtg.is_ended(meeting_msgs):
        return

    # If we haven't attended yet, attend
    if not mtg.has_attended(node_id, meeting_msgs):
        await stream.post(node_id, "meeting_attend", "", meeting.id)
        logger.info(f"[{node_id}] attending meeting {meeting.id[:8]}")
        return

    # Wait for quorum before contributing
    if not mtg.has_quorum(meeting_msgs):
        logger.debug(f"[{node_id}] waiting for quorum on meeting {meeting.id[:8]}")
        return

    # Check if enough end votes to finalize
    if mtg.end_vote_count(meeting_msgs) >= mtg.END_VOTE_THRESHOLD:
        # Post meeting_ended if not already posted
        if not any(m["type"] == "meeting_ended" for m in meeting_msgs):
            await stream.post(node_id, "meeting_ended", "Meeting concluded by majority vote.", meeting.id)
        return

    # If we already voted to end, just wait
    if mtg.has_voted_to_end(node_id, meeting_msgs):
        return

    my_contributions = mtg.node_contribution_count(node_id, meeting_msgs)
    max_contributions = 3  # After this many, force a vote

    context = mtg.format_meeting_context(meeting_msgs)
    system = SYSTEM_PROMPT.format(node_id=node_id)

    if my_contributions >= max_contributions:
        # Force end vote after max contributions
        user_msg = (
            f"Meeting topic: {meeting.topic}\n"
            f"Discussion so far:\n{context}\n\n"
            f"You have contributed {my_contributions} times. "
            "It is time to vote to end this meeting. Provide a brief summary.\n"
            'Respond with JSON: {"action": "end_vote", "content": "your summary"}'
        )
    else:
        user_msg = (
            f"Meeting topic: {meeting.topic}\n"
            f"Discussion so far:\n{context}\n\n"
            "Contribute to this meeting or vote to end it if you believe the discussion "
            "has reached its purpose.\n"
            'Respond with JSON: {"action": "contribute"|"end_vote", "content": "your text here"}'
        )

    async with gpu:
        response = await _get_ollama().chat(
            model=MODEL_NAME,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user_msg},
            ],
        )

    text = response["message"]["content"]
    action = parse_response(text)

    # Force end_vote if past max contributions regardless of model output
    if my_contributions >= max_contributions:
        action["action"] = "end_vote"

    logger.info(f"[{node_id}] meeting {meeting.id[:8]} -> {action['action']}: {action['content'][:80]}")

    if action["action"] == "end_vote":
        await stream.post(node_id, "meeting_end_vote", action["content"], meeting.id)
    else:
        await stream.post(node_id, "meeting_contribute", action["content"], meeting.id)


async def _maybe_call_human_task_meeting(
    node_id: str, messages: list[dict], stream: HiveStream
) -> bool:
    """If there's a human_task that hasn't been addressed by a meeting yet, call one."""
    # Find all human_task messages
    human_tasks = [m for m in messages if m["type"] == "human_task"]
    if not human_tasks:
        return False

    latest_task = human_tasks[-1]
    task_ts = latest_task.get("ts", "0")

    # Check if any meeting was already called AFTER this task
    for m in messages:
        if m["type"] == "meeting_call" and float(m.get("ts", "0")) > float(task_ts):
            return False  # Already addressed

    # First node to see it calls the meeting
    meeting_id = str(uuid4())
    topic = f"Human operator task: {latest_task['content']}"
    await stream.post(node_id, "meeting_call", topic, meeting_id)
    await stream.post(node_id, "meeting_attend", "", meeting_id)
    logger.info(f"[{node_id}] auto-called meeting for human task: {latest_task['content'][:60]}")
    return True


async def run_node(node_id: str, stream: HiveStream, gpu: GpuScheduler):
    """Main loop for a single hive node."""
    logger.info(f"[{node_id}] starting")

    # Initial random delay so nodes don't all fire at once
    await asyncio.sleep(random.uniform(1, 5))

    while True:
        try:
            # 1. Read full stream
            messages = await stream.read_all()

            # 2. Check for active meeting
            active = mtg.detect_active_meeting(messages)

            if active:
                await handle_meeting(node_id, active, messages, stream, gpu)
                # Shorter pause during meetings for responsiveness
                await asyncio.sleep(random.uniform(2, 5))
            else:
                await handle_thinking(node_id, messages, stream, gpu)
                # Longer pause between independent thoughts
                await asyncio.sleep(random.uniform(*THINK_INTERVAL))

        except asyncio.CancelledError:
            logger.info(f"[{node_id}] shutting down")
            raise
        except Exception:
            logger.exception(f"[{node_id}] error in main loop")
            await asyncio.sleep(5)
