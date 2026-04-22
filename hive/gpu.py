import asyncio
from hive.config import MAX_CONCURRENT_INFERENCE


class GpuScheduler:
    """Inference slot manager using an asyncio semaphore.

    Since all nodes share the same Ollama model (loaded once), the real
    constraint is concurrent inference slots. We gate access with a semaphore
    whose limit matches OLLAMA_NUM_PARALLEL.
    """

    def __init__(self, semaphore: asyncio.Semaphore | None = None):
        self._semaphore = semaphore or asyncio.Semaphore(MAX_CONCURRENT_INFERENCE)

    async def __aenter__(self):
        await self._semaphore.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        self._semaphore.release()
        return False
