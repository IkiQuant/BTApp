import os
import sys
import json
import time
import pandas as pd
from threading import Thread

from ikiquant.common.constants import EventStatus
from ikiquant.common.utils import get_logger, redis_cli, ping_tg, heartbeat
from ikiquant.Backtest.constants import REDIS_KEYS
from ikiquant.Backtest.backtesting import multi_backtest_from_config
from ikiquant.Backtest.utils import get_bt_dir

BT_TASK_TTL = 1 * 24 * 60 * 60  # time to expiry for tasks in seconds
# Research workers (btapp-worker-research@.service) set BTAPP_QUEUE=btapp:queue:research
# and their own BTAPP_WORKER_NAME; a comma list is popped in priority order.
QUEUES = [q.strip() for q in os.environ.get('BTAPP_QUEUE', REDIS_KEYS['btapp_queue']).split(',') if q.strip()]
WORKER_NAME = os.environ.get('BTAPP_WORKER_NAME', 'btapp_worker')
MAX_REQUEUES = 3  # a job interrupted more often than this is marked ERROR instead
# TODO: create common constants file


def requeue(bt_uid, queue_key, reason, logger):
    """Put an interrupted job back at the FRONT of its queue (brpop pops the right end) so a restart
    never strands it as RUNNING. Its partial output dir is moved aside so the re-run starts clean
    (multi_backtest refuses an existing dir). After MAX_REQUEUES the job is marked ERROR."""
    key = REDIS_KEYS['btapp_job'].format(bt_uid)
    n = int(redis_cli.hget(key, 'requeued') or 0)
    bt_dir = get_bt_dir(bt_uid)
    if os.path.isdir(bt_dir):
        os.rename(bt_dir, f"{bt_dir}.interrupted-{int(time.time())}")
    if n >= MAX_REQUEUES:
        redis_cli.hset(key, mapping={'status': EventStatus.ERROR, 'completed_at': time.time(),
                                     'error_msg': f"interrupted {n + 1} times ({reason}); not re-queued"})
        logger.error(f"Job {bt_uid} interrupted ({reason}); {n} requeues used, marked ERROR")
        return
    redis_cli.hdel(key, 'buckets_completed', 'buckets_total', 'completed_at', 'started_at', 'worker')
    redis_cli.hset(key, mapping={'status': 'QUEUED', 'requeued': n + 1})
    redis_cli.rpush(queue_key, bt_uid)
    logger.warning(f"Job {bt_uid} interrupted ({reason}); re-queued to front of {queue_key} ({n + 1}/{MAX_REQUEUES})")


def requeue_orphans(logger):
    """Startup: re-queue jobs this worker owned that are still STARTING/RUNNING, i.e. it was killed
    (SIGKILL after TimeoutStopSec, OOM, reboot) before it could re-queue them itself."""
    for key in redis_cli.scan_iter(REDIS_KEYS['btapp_job'].format('*'), count=1000):
        h = redis_cli.hmget(key, 'worker', 'status', 'queue_key')
        if h[0] == WORKER_NAME and h[1] in (EventStatus.STARTING, EventStatus.RUNNING, 'STARTING', 'RUNNING'):
            requeue(key.split(':', 2)[2], h[2] or QUEUES[0], 'orphaned at worker startup', logger)

def run_heartbeat():
    while True:
        heartbeat(WORKER_NAME)
        time.sleep(10)

if __name__ == '__main__':

    logger = get_logger(WORKER_NAME, date=False)
    logger.info(f'Starting btapp worker {WORKER_NAME} on queues {QUEUES}...')

    Thread(target=run_heartbeat, daemon=True).start()
    try:
        requeue_orphans(logger)
    except Exception:
        logger.exception("Orphan scan failed")

    while True:
        print(f"Waiting for backtest job...")
        try:
            next_job = redis_cli.brpop(QUEUES)
        except KeyboardInterrupt:
            logger.info("Shutting down btapp worker")
            sys.exit(0)

        queue_key, bt_uid = next_job[0], next_job[1]
        print(f"Running backtest job {bt_uid}...")
        logger.info(f"Picked up job: {bt_uid}")
        # Miner Stop/Delete marks queued children CANCELLED before removing them from the queue.
        if redis_cli.hget(REDIS_KEYS['btapp_job'].format(bt_uid), 'status') == 'CANCELLED':
            logger.info(f"Skipping cancelled job: {bt_uid}")
            continue
        try:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={'status': EventStatus.STARTING, 'worker': WORKER_NAME, 'queue_key': queue_key}
            )
            job_details = redis_cli.hgetall(REDIS_KEYS['btapp_job'].format(bt_uid))
            print(job_details)
            strat_params = json.loads(job_details['params'])
            strat_class = job_details['strat_class'] # "root.DualST.DualST" 
            start_date = pd.to_datetime(job_details['start_date'], dayfirst=False).date()
            end_date = pd.to_datetime(job_details['end_date'], dayfirst=False).date()
            horizon = job_details['horizon']
        except Exception as e:
            logger.error(f"Error fetching job details for BT {bt_uid}: {str(e)}")
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={
                    'status': 'FAILED',
                    'error_msg': f"Error fetching job details: {str(e)}"
                }
            )
            continue

        logger.info(f"BT job details: {bt_uid=} {strat_class=} {strat_params=} {start_date=} {end_date=} {horizon=}")
        try:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={'status': EventStatus.RUNNING, 'started_at': time.time()}
            )
            # Miner children live as long as their sweep; deleting the sweep starts their TTL.
            if not job_details.get('miner_job_id'):
                redis_cli.expire(REDIS_KEYS['btapp_job'].format(bt_uid), BT_TASK_TTL)
            bt_res = multi_backtest_from_config(
                {
                    'strat_class': strat_class,
                    'params': strat_params,
                    'horizon': horizon
                }, 
                bt_uid, start_date, end_date, overwrite=False, track_progress=True,
                save_meta_data=job_details.get('save_meta') == '1',  # SPAN margin series when asked
            )
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={
                    'status': bt_res['status'], 
                    'failed_buckets':json.dumps([x.split('_')[-1] for x in bt_res['failed_bts']])
                }
            )
            logger.info(f"Backtest completed for job {bt_uid}")
        except (KeyboardInterrupt, SystemExit) as e:
            # systemd stop/restart (KillSignal=SIGINT): hand the job back instead of leaving it RUNNING
            requeue(bt_uid, queue_key, f"worker shutdown: {type(e).__name__}", logger)
            logger.info("Shutting down btapp worker")
            sys.exit(0)
        except Exception as e:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={'status': EventStatus.ERROR, 'error_msg': str(e), 'completed_at': time.time()}
            )
            logger.exception(f"Backtest failed for job {bt_uid}: {str(e)}")
        else:
            redis_cli.hset(REDIS_KEYS['btapp_job'].format(bt_uid), mapping={'completed_at': time.time()})
