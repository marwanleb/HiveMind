import time
from enum import Enum
from hive.config import MEETING_QUORUM, END_VOTE_THRESHOLD, MEETING_TIMEOUT


class MeetingPhase(Enum):
    IDLE = "idle"
    CALLED = "called"
    ATTENDING = "attending"
    CONTRIBUTING = "contributing"
    VOTING = "voting"


class MeetingInfo:
    def __init__(self, meeting_id: str, topic: str, caller: str, called_ts: float):
        self.id = meeting_id
        self.topic = topic
        self.caller = caller
        self.called_ts = called_ts


def detect_active_meeting(messages: list[dict]) -> MeetingInfo | None:
    """Scan messages to find the most recent meeting that hasn't ended."""
    # Collect all meeting IDs that have ended
    ended = set()
    for m in messages:
        if m["type"] == "meeting_ended":
            ended.add(m["meeting_id"])

    # Find the most recent meeting_call whose meeting hasn't ended and hasn't timed out
    for m in reversed(messages):
        if m["type"] == "meeting_call" and m["meeting_id"] not in ended:
            called_ts = float(m["ts"])
            # Check timeout
            if time.time() - called_ts > MEETING_TIMEOUT:
                ended.add(m["meeting_id"])
                continue
            return MeetingInfo(
                meeting_id=m["meeting_id"],
                topic=m["content"],
                caller=m["node_id"],
                called_ts=called_ts,
            )
    return None


def has_attended(node_id: str, meeting_msgs: list[dict]) -> bool:
    return any(
        m["node_id"] == node_id and m["type"] == "meeting_attend"
        for m in meeting_msgs
    )


def attendance_count(meeting_msgs: list[dict]) -> int:
    attendees = set()
    for m in meeting_msgs:
        if m["type"] == "meeting_attend":
            attendees.add(m["node_id"])
    return len(attendees)


def has_quorum(meeting_msgs: list[dict]) -> bool:
    return attendance_count(meeting_msgs) >= MEETING_QUORUM


def end_vote_count(meeting_msgs: list[dict]) -> int:
    voters = set()
    for m in meeting_msgs:
        if m["type"] == "meeting_end_vote":
            voters.add(m["node_id"])
    return len(voters)


def is_ended(meeting_msgs: list[dict]) -> bool:
    for m in meeting_msgs:
        if m["type"] == "meeting_ended":
            return True
    return end_vote_count(meeting_msgs) >= END_VOTE_THRESHOLD


def has_voted_to_end(node_id: str, meeting_msgs: list[dict]) -> bool:
    return any(
        m["node_id"] == node_id and m["type"] == "meeting_end_vote"
        for m in meeting_msgs
    )


def node_contribution_count(node_id: str, meeting_msgs: list[dict]) -> int:
    return sum(
        1 for m in meeting_msgs
        if m["node_id"] == node_id and m["type"] == "meeting_contribute"
    )


def format_meeting_context(meeting_msgs: list[dict]) -> str:
    """Format meeting messages into a readable context string for the LLM."""
    lines = []
    for m in meeting_msgs:
        if m["type"] == "meeting_call":
            lines.append(f"[{m['node_id']}] called meeting — topic: {m['content']}")
        elif m["type"] == "meeting_attend":
            lines.append(f"[{m['node_id']}] joined the meeting")
        elif m["type"] == "meeting_contribute":
            lines.append(f"[{m['node_id']}]: {m['content']}")
        elif m["type"] == "meeting_end_vote":
            lines.append(f"[{m['node_id']}] voted to end the meeting: {m['content']}")
        elif m["type"] == "meeting_ended":
            lines.append(f"--- meeting ended ---")
    return "\n".join(lines)
