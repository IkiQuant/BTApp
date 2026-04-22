import time
import shutil
from pathlib import Path
from threading import Thread

from ikiquant.common.utils import get_logger, redis_cli, ping_tg, heartbeat
from ikiquant.Backtest.constants import REDIS_KEYS
from ikiquant.Backtest.utils import BT_BASE_DIR

BT_TASK_TTL = 1 * 24 * 60 * 60  # time to expiry for tasks in seconds
# TODO: create common constants file

BACKTEST_DIR = Path(BT_BASE_DIR)
CHECK_INTERVAL = 600  # 10 minutes

def should_delete(bt_uid: str) -> bool:
    job_key = REDIS_KEYS['btapp_job'].format(bt_uid)

    # If Redis key doesn't exist → delete
    if not redis_cli.exists(job_key):
        return True

    # If saved → never delete
    if redis_cli.hexists(job_key, "saved_name"):
        return False

    ttl = redis_cli.ttl(job_key)

    # TTL meanings:
    # -2 → key does not exist
    # -1 → no expiry (persisted)
    # >=0 → seconds remaining

    if ttl == -2:
        return True

    if ttl == -1:
        # No expiry and not saved → suspicious, but keep
        return False

    if ttl <= 0:
        return True

    return False

def cleanup_once():
    for folder in BACKTEST_DIR.iterdir():
        if not folder.is_dir():
            continue

        name = folder.name
        # Only touch btapp folders
        if not name.startswith("btapp_"):
            continue
        
        bt_uid = name
        
        try:
            if should_delete(bt_uid):
                logger.info(f"[CLEANUP] Deleting expired backtest: {bt_uid}")
                shutil.rmtree(folder, ignore_errors=True)

                # Optional: delete redis key if still there
                redis_cli.delete(
                    REDIS_KEYS['btapp_job'].format(bt_uid)
                )

        except Exception as e:
            logger.exception(f"[CLEANUP ERROR] {bt_uid}: {e}")

def run_heartbeat():
    while True:
        heartbeat("btapp_cleaner")
        time.sleep(10)

if __name__ == '__main__':

    logger = get_logger('btapp_cleaner', date=False)
    logger.info("Starting btapp cleaner daemon...")

    Thread(target=run_heartbeat, daemon=True).start()

    try:
        while True:
            cleanup_once()
            time.sleep(CHECK_INTERVAL)
    except KeyboardInterrupt:
        logger.info("Shutting down btapp cleaner daemon")
    except Exception as e:
        logger.exception(f"Error in btapp cleaner daemon: {str(e)}")