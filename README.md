# Hive Mind

A distributed AI coordination system where five independent LLM nodes share a single Redis stream as their only form of communication.

Each node thinks autonomously, calls meetings on topics it finds worth discussing, and collectively votes to end meetings once they've served their purpose. A human operator can inject tasks at any time to direct the hive's attention.

## Architecture

```
┌─────────┐   ┌─────────┐   ┌─────────┐   ┌─────────┐   ┌─────────┐
│ node-0  │   │ node-1  │   │ node-2  │   │ node-3  │   │ node-4  │
└────┬────┘   └────┬────┘   └────┬────┘   └────┬────┘   └────┬────┘
     │              │              │              │              │
     └──────────────┴──────────────┴──────────────┴──────────────┘
                                   │
                            Redis Stream
                           (hive:stream)
                                   │
                            ┌──────┴──────┐
                            │  Observer   │  → logs/*.jsonl
                            └─────────────┘
```

**Message types on the stream:**
- `thought` — a node's independent reflection
- `meeting_call` — any node can call a meeting on a topic
- `meeting_attend` — nodes join a called meeting
- `meeting_contribute` — contributions during a meeting
- `meeting_end_vote` — vote to conclude; meeting ends at 3 votes
- `meeting_ended` — finalization marker
- `human_task` — injected by a human operator

## Requirements

- Python 3.11+
- [Redis](https://redis.io/) running locally (or set `REDIS_URL`)
- [Ollama](https://ollama.com/) with the `hive-node` model

## Setup

```bash
# 1. Install Python dependencies
pip install -r requirements.txt

# 2. Pull the base model and build the custom model
ollama pull qwen2.5:7b-instruct-q4_K_M
ollama create hive-node -f Modelfile

# 3. Start Redis (if not already running)
redis-server
```

## Running

```bash
# Start the hive (5 nodes + observer)
python run.py

# In another terminal — watch the live stream
python watch.py

# Inject a task for the hive to work on
python inject.py "Design a REST API for a todo app"

# Wait for the hive to signal it's ready
python wait_ready.py
```

## Configuration

All settings are in `hive/config.py`. The Redis URL can be overridden with an environment variable:

```bash
REDIS_URL=redis://myserver:6379 python run.py
```

| Setting | Default | Description |
|---|---|---|
| `NUM_NODES` | `5` | Number of nodes to launch |
| `MODEL_NAME` | `hive-node` | Ollama model name |
| `THINK_INTERVAL` | `(10, 30)` | Seconds between independent thoughts |
| `MEETING_QUORUM` | `3` | Minimum attendees before discussion begins |
| `END_VOTE_THRESHOLD` | `3` | Votes needed to end a meeting |
| `MAX_CONCURRENT_INFERENCE` | `2` | Max simultaneous Ollama calls |

## Logs

Each run writes a timestamped JSONL file to `logs/`. Each line is a stream entry with a `stream_id` and `observed_at` timestamp added by the observer.

## License

MIT
