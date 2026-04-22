import time
import redis.asyncio as redis
from hive.config import STREAM_KEY, REDIS_URL


class HiveStream:
    def __init__(self, redis_client: redis.Redis):
        self.r = redis_client

    async def post(self, node_id: str, msg_type: str, content: str, meeting_id: str = "") -> str:
        fields = {
            "node_id": node_id,
            "type": msg_type,
            "content": content,
            "meeting_id": meeting_id,
            "ts": str(time.time()),
        }
        entry_id = await self.r.xadd(STREAM_KEY, fields)
        return entry_id

    async def read_all(self) -> list[dict]:
        raw = await self.r.xrange(STREAM_KEY)
        return [self._parse(entry_id, fields) for entry_id, fields in raw]

    async def read_since(self, last_id: str = "0-0", block_ms: int = 5000) -> tuple[str, list[dict]]:
        result = await self.r.xread({STREAM_KEY: last_id}, block=block_ms)
        if not result:
            return last_id, []
        # result is [(stream_name, [(entry_id, fields), ...])]
        entries = result[0][1]
        messages = []
        new_last_id = last_id
        for entry_id, fields in entries:
            messages.append(self._parse(entry_id, fields))
            new_last_id = entry_id
        return new_last_id, messages

    async def read_meeting(self, meeting_id: str) -> list[dict]:
        all_msgs = await self.read_all()
        return [m for m in all_msgs if m["meeting_id"] == meeting_id]

    async def flush(self):
        await self.r.delete(STREAM_KEY)

    def _parse(self, entry_id, fields: dict) -> dict:
        # Redis returns bytes on some configs; decode if needed
        decoded = {}
        for k, v in fields.items():
            key = k.decode() if isinstance(k, bytes) else k
            val = v.decode() if isinstance(v, bytes) else v
            decoded[key] = val
        decoded["stream_id"] = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
        return decoded
