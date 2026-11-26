"""Redis keys for the fair miner queue (keep in sync with Backtest-Server app/core/miner_queue.py)."""

import os
import time

from ikiquant.Backtest.constants import REDIS_KEYS
from ikiquant.Backtest.utils import get_bt_dir
from ikiquant.common.utils import redis_cli

MINER_USER_QUEUE = "btapp:miner_user_queue:{}"
MINER_ACTIVE_USERS = "btapp:miner_active_users"
MINER_RR = "btapp:miner_rr"
MINER_DISPATCH_LOCK = "btapp:miner_dispatch_lock"
MINER_WORKER_CONFIG = "btapp:miner_worker_config"

MINER_WORKER_CPU_MAX = 16
MINER_WORKER_CPU_DEFAULT = 8
MAX_REQUEUES = 3


def miner_user_queue_key(user_id: str) -> str:
    return MINER_USER_QUEUE.format(user_id)


def clamp_miner_cpus(value) -> int:
    try:
        n = int(value)
    except (TypeError, ValueError):
        n = MINER_WORKER_CPU_DEFAULT
    host = os.cpu_count() or MINER_WORKER_CPU_MAX
    return max(1, min(MINER_WORKER_CPU_MAX, host, n))


def requeue_miner_child(user_id, job_id, reason, logger, worker_name):
    key = REDIS_KEYS["btapp_job"].format(job_id)
    n = int(redis_cli.hget(key, "requeued") or 0)
    bt_dir = get_bt_dir(job_id)
    if os.path.isdir(bt_dir):
        os.rename(bt_dir, f"{bt_dir}.interrupted-{int(time.time())}")
    if n >= MAX_REQUEUES:
        redis_cli.hset(
            key,
            mapping={
                "status": "ERROR",
                "completed_at": time.time(),
                "error_msg": f"interrupted {n + 1} times ({reason}); not re-queued",
            },
        )
        logger.error("Job %s interrupted (%s); max requeues", job_id, reason)
        return
    redis_cli.hdel(key, "buckets_completed", "buckets_total", "completed_at", "started_at", "worker")
    redis_cli.hset(key, mapping={"status": "QUEUED", "requeued": n + 1})
    qk = miner_user_queue_key(user_id)
    redis_cli.rpush(qk, job_id)
    redis_cli.sadd(MINER_ACTIVE_USERS, user_id)
    logger.warning("Re-queued %s on %s (%s)", job_id, qk, reason)