import asyncio
import logging
import sys

import redis.asyncio as redis_async
import ollama as ollama_sync

from hive.config import (
    MODEL_NAME,
    NUM_NODES,
    STREAM_KEY,
    REDIS_URL,
    MAX_CONCURRENT_INFERENCE,
)
from hive.stream import HiveStream
from hive.gpu import GpuScheduler
from hive.node import run_node
from observer import observe

logger = logging.getLogger(__name__)


def check_ollama():
    """Verify Ollama is running and the model is available."""
    try:
        models = ollama_sync.list()
    except Exception as e:
        print(f"ERROR: Cannot connect to Ollama. Is 'ollama serve' running?\n  {e}")
        sys.exit(1)

    model_names = [m.model for m in models.models]
    if not any(MODEL_NAME in name for name in model_names):
        print(f"ERROR: Model '{MODEL_NAME}' not found in Ollama.")
        print(f"  Available models: {model_names}")
        print(f"  Run: ollama pull qwen2.5:7b-instruct-q4_K_M")
        print(f"  Then: ollama create {MODEL_NAME} -f Modelfile")
        sys.exit(1)

    print(f"OK: Model '{MODEL_NAME}' found in Ollama")


async def check_redis(r: redis_async.Redis):
    """Verify Redis is running."""
    try:
        await r.ping()
        print("OK: Redis is running")
    except Exception as e:
        print(f"ERROR: Cannot connect to Redis at {REDIS_URL}\n  {e}")
        sys.exit(1)


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(message)s",
        handlers=[logging.StreamHandler()],
    )

    print("=" * 60)
    print("  HIVE MIND — Distributed Model Coordination System")
    print("=" * 60)
    print()

    # 1. Check Ollama
    check_ollama()

    # 2. Connect to Redis
    r = redis_async.from_url(REDIS_URL, decode_responses=False)
    await check_redis(r)

    # 3. Flush stream for a fresh start
    await r.delete(STREAM_KEY)
    print(f"OK: Stream '{STREAM_KEY}' flushed")

    # 4. Create shared resources
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_INFERENCE)
    stream = HiveStream(r)
    gpu = GpuScheduler(semaphore)

    print(f"\nLaunching {NUM_NODES} nodes + observer...")
    print(f"  Inference concurrency: {MAX_CONCURRENT_INFERENCE}")
    print(f"  Model: {MODEL_NAME}")
    print()

    # 5. Launch all tasks
    tasks = []
    for i in range(NUM_NODES):
        node_id = f"node-{i}"
        task = asyncio.create_task(run_node(node_id, stream, gpu), name=node_id)
        tasks.append(task)

    observer_task = asyncio.create_task(observe(r), name="observer")
    tasks.append(observer_task)

    # 6. Run until interrupted
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        pass
    except KeyboardInterrupt:
        pass
    finally:
        print("\nShutting down...")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await r.aclose()
        print("Hive Mind stopped.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nInterrupted.")
