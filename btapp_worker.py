import sys
import json
import time
import pandas as pd
from threading import Thread

from ikiquant.common.constants import EventStatus
from ikiquant.common.utils import get_logger, redis_cli, ping_tg, heartbeat
from ikiquant.Backtest.constants import REDIS_KEYS
from ikiquant.Backtest.backtesting import multi_backtest_from_config

BT_TASK_TTL = 1 * 24 * 60 * 60  # time to expiry for tasks in seconds
# TODO: create common constants file

def run_heartbeat():
    while True:
        heartbeat("btapp_worker")
        time.sleep(10)

if __name__ == '__main__':

    logger = get_logger('btapp_worker', date=False)
    logger.info('Starting btapp worker...')

    Thread(target=run_heartbeat, daemon=True).start()

    while True:
        print(f"Waiting for backtest job...")
        try:
            next_job = redis_cli.brpop(REDIS_KEYS['btapp_queue'])
        except KeyboardInterrupt:
            logger.info("Shutting down btapp worker")
            sys.exit(0)

        bt_uid = next_job[1]
        print(f"Running backtest job {bt_uid}...")
        logger.info(f"Picked up job: {bt_uid}")
        try:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={'status': EventStatus.STARTING}
            )
            job_details = redis_cli.hgetall(REDIS_KEYS['btapp_job'].format(bt_uid))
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

        logger.info(f"BT job details: {bt_uid=} {strat_class=} {strat_params=} {start_date=} {end_date=} {horizon=}")
        try:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={'status': EventStatus.RUNNING, 'started_at': time.time()}
            )
            redis_cli.expire(REDIS_KEYS['btapp_job'].format(bt_uid), BT_TASK_TTL)
            bt_res = multi_backtest_from_config(
                {
                    'strat_class': strat_class,
                    'params': strat_params,
                    'horizon': horizon
                }, 
                bt_uid, start_date, end_date, overwrite=False, track_progress=True
            )
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={
                    'status': bt_res['status'], 
                    'failed_buckets':json.dumps([x.split('_')[-1] for x in bt_res['failed_bts']])
                }
            )
            logger.info(f"Backtest completed for job {bt_uid}")
        except Exception as e:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={ 'status': EventStatus.ERROR, 'error_msg': str(e) }
            )
            logger.exception(f"Backtest failed for job {bt_uid}: {str(e)}")
        finally:
            redis_cli.hset(
                REDIS_KEYS['btapp_job'].format(bt_uid),
                mapping={'completed_at': time.time()}
            )
