import os

NUM_NODES = 5
MODEL_NAME = "hive-node"
STREAM_KEY = "hive:stream"
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")
MAX_HOT_MODELS = 2
THINK_INTERVAL = (10, 30)  # seconds between independent thoughts (randomized)
MEETING_TIMEOUT = 300       # max meeting duration before auto-end
MEETING_QUORUM = 3          # minimum attendees to proceed
END_VOTE_THRESHOLD = 3      # votes needed to end a meeting
MAX_CONCURRENT_INFERENCE = 2
