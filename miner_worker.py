"""Fair miner queue worker — one combo backtest at a time per process."""

import json
import os
import sys
import time
from threading import Thread

import pandas as pd

from ikiquant.Backtest import backtesting
from ikiquant.Backtest.backtesting import multi_backtest_from_config
from ikiquant.Backtest.constants import REDIS_KEYS
from ikiquant.common.constants import EventStatus
from ikiquant.common.utils import get_logger, heartbeat, redis_cli

from miner_queue_redis import (
    MINER_ACTIVE_USERS,
    MINER_DISPATCH_LOCK,
    MINER_RR,
    MINER_WORKER_CONFIG,
    MINER_WORKER_CPU_DEFAULT,
    clamp_miner_cpus,
    miner_user_queue_key,
    requeue_miner_child,
)

BT_TASK_TTL = 1 * 24 * 60 * 60
WORKER_SLOT = os.environ.get("MINER_WORKER_SLOT", "1")
WORKER_NAME = os.environ.get("BTAPP_WORKER_NAME", f"btapp_miner_worker_{WORKER_SLOT}")
DISPATCH_LOCK_TTL = 30
PENDING = {"QUEUED", "PENDING"}
RUNNING_STATES = {"STARTING", "RUNNING"}
MINER_WORKER_PREFIX = "btapp_miner_worker"


def _decode(value):
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8")
    return str(value)


def _parent_paused(miner_job_id: str | None) -> bool:
    if not miner_job_id:
        return False
    paused = redis_cli.hget(REDIS_KEYS["miner_job"].format(miner_job_id), "paused")
    return paused in ("1", "true", "True", b"1")


def _user_has_running_miner_job(user_id: str) -> bool:
    for key in redis_cli.scan_iter(REDIS_KEYS["btapp_job"].format("*"), count=500):
        h = redis_cli.hmget(key, "user_id", "status", "worker", "miner_job_id")
        if not h or _decode(h[0]) != user_id:
            continue
        if _decode(h[1]) not in RUNNING_STATES:
            continue
        worker = _decode(h[2]) or ""
        if worker.startswith(MINER_WORKER_PREFIX) and _decode(h[3]):
            return True
    return False


def _other_users_have_ready_jobs(exclude_user_id: str) -> bool:
    for uid in redis_cli.smembers(MINER_ACTIVE_USERS):
        uid = _decode(uid)
        if not uid or uid == exclude_user_id:
            continue
        if redis_cli.llen(miner_user_queue_key(uid)) <= 0:
            continue
        return True
    return False


def _pop_ready_for_user(user_id: str) -> str | None:
    qk = miner_user_queue_key(user_id)
    items = redis_cli.lrange(qk, 0, -1)
    if not items:
        redis_cli.srem(MINER_ACTIVE_USERS, user_id)
        return None
    for raw in reversed(items):
        job_id = _decode(raw)
        if not job_id:
            continue
        status = _decode(redis_cli.hget(REDIS_KEYS["btapp_job"].format(job_id), "status")) or ""
        if status.upper() == "CANCELLED":
            redis_cli.lrem(qk, 0, job_id)
            continue
        miner_job_id = _decode(redis_cli.hget(REDIS_KEYS["btapp_job"].format(job_id), "miner_job_id"))
        if _parent_paused(miner_job_id):
            continue
        redis_cli.lrem(qk, 0, job_id)
        if redis_cli.llen(qk) == 0:
            redis_cli.srem(MINER_ACTIVE_USERS, user_id)
        return job_id
    return None


def _fair_dispatch() -> tuple[str | None, str | None]:
    got = redis_cli.set(MINER_DISPATCH_LOCK, WORKER_NAME, nx=True, ex=DISPATCH_LOCK_TTL)
    if not got:
        return None, None
    try:
        users = sorted(_decode(u) for u in redis_cli.smembers(MINER_ACTIVE_USERS) if _decode(u))
        if not users:
            return None, None
        last = _decode(redis_cli.get(MINER_RR))
        start = 0
        if last and last in users:
            start = (users.index(last) + 1) % len(users)
        for i in range(len(users)):
            user_id = users[(start + i) % len(users)]
            if _user_has_running_miner_job(user_id) and _other_users_have_ready_jobs(user_id):
                continue
            job_id = _pop_ready_for_user(user_id)
            if job_id:
                redis_cli.set(MINER_RR, user_id)
                return job_id, user_id
        return None, None
    finally:
        redis_cli.delete(MINER_DISPATCH_LOCK)


def _apply_cpu_config():
    raw = redis_cli.hget(MINER_WORKER_CONFIG, f"cpus:{WORKER_SLOT}")
    cpus = clamp_miner_cpus(raw if raw is not None else MINER_WORKER_CPU_DEFAULT)
    backtesting.CPU_COUNT = cpus


def requeue_orphans(logger):
    for key in redis_cli.scan_iter(REDIS_KEYS["btapp_job"].format("*"), count=1000):
        h = redis_cli.hmget(key, "worker", "status", "user_id", "miner_job_id")
        if _decode(h[0]) != WORKER_NAME or _decode(h[3]) is None:
            continue
        if _decode(h[1]) not in RUNNING_STATES:
            continue
        job_id = key.split(":", 2)[2]
        user_id = _decode(h[2])
        if user_id:
            requeue_miner_child(user_id, job_id, "orphaned at miner worker startup", logger, WORKER_NAME)


def run_heartbeat():
    while True:
        heartbeat(WORKER_NAME)
        time.sleep(10)


def run_one(bt_uid, user_id, logger):
    job_key = REDIS_KEYS["btapp_job"].format(bt_uid)
    queue_key = miner_user_queue_key(user_id)
    if _decode(redis_cli.hget(job_key, "status")) == "CANCELLED":
        logger.info("Skipping cancelled job: %s", bt_uid)
        return
    try:
        redis_cli.hset(
            job_key,
            mapping={"status": EventStatus.STARTING, "worker": WORKER_NAME, "queue_key": queue_key},
        )
        job_details = redis_cli.hgetall(job_key)
        strat_params = json.loads(job_details["params"])
        strat_class = job_details["strat_class"]
        start_date = pd.to_datetime(job_details["start_date"], dayfirst=False).date()
        end_date = pd.to_datetime(job_details["end_date"], dayfirst=False).date()
        horizon = job_details["horizon"]
    except Exception as e:
        logger.error("Error fetching job details for %s: %s", bt_uid, e)
        redis_cli.hset(
            job_key,
            mapping={"status": "FAILED", "error_msg": f"Error fetching job details: {e}"},
        )
        return

    try:
        _apply_cpu_config()
        redis_cli.hset(job_key, mapping={"status": EventStatus.RUNNING, "started_at": time.time()})
        bt_res = multi_backtest_from_config(
            {"strat_class": strat_class, "params": strat_params, "horizon": horizon},
            bt_uid,
            start_date,
            end_date,
            overwrite=False,
            track_progress=True,
            save_meta_data=job_details.get("save_meta") == "1",
        )
        redis_cli.hset(
            job_key,
            mapping={
                "status": bt_res["status"],
                "failed_buckets": json.dumps([x.split("_")[-1] for x in bt_res["failed_bts"]]),
            },
        )
        logger.info("Miner combo completed for %s", bt_uid)
    except (KeyboardInterrupt, SystemExit) as e:
        requeue_miner_child(user_id, bt_uid, f"worker shutdown: {type(e).__name__}", logger, WORKER_NAME)
        logger.info("Shutting down miner worker")
        sys.exit(0)
    except Exception as e:
        redis_cli.hset(
            job_key,
            mapping={"status": EventStatus.ERROR, "error_msg": str(e), "completed_at": time.time()},
        )
        logger.exception("Miner combo failed for %s: %s", bt_uid, e)
    else:
        redis_cli.hset(job_key, mapping={"completed_at": time.time()})


if __name__ == "__main__":
    logger = get_logger(WORKER_NAME, date=False)
    logger.info("Starting miner worker %s (slot %s)", WORKER_NAME, WORKER_SLOT)
    Thread(target=run_heartbeat, daemon=True).start()
    try:
        requeue_orphans(logger)
    except Exception:
        logger.exception("Orphan scan failed")

    while True:
        try:
            bt_uid, user_id = _fair_dispatch()
        except KeyboardInterrupt:
            logger.info("Shutting down miner worker")
            sys.exit(0)
        if not bt_uid or not user_id:
            time.sleep(1)
            continue
        logger.info("Picked up miner job %s for user %s", bt_uid, user_id)
        run_one(bt_uid, user_id, logger)