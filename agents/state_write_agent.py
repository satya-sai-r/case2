import asyncio
import json
import logging
import os
from pathlib import Path
import pandas as pd
from datetime import datetime

import nats
import psycopg
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [state_write] %(levelname)s %(message)s",
    handlers=[logging.FileHandler("logs/state_write.log"), logging.StreamHandler()],
)
log = logging.getLogger(__name__)

STATE_FILE = "data/system_state.json"
NATS_URL   = os.getenv("NATS_URL")
DSN        = os.getenv("POSTGRES_DSN")
OUTPUTS    = Path("outputs")

def update_json_state(txn_id, raw_body=None, received_at=None, mail_sent_at=None):
    txn_id = str(txn_id)
    if not os.path.exists(STATE_FILE): 
        log.error(f"State file missing: {STATE_FILE}")
        return
    with open(STATE_FILE, "r") as f:
        state = json.load(f)
    
    if txn_id in state:
        if raw_body is not None:
            state[txn_id]['reply_status'] = True
            state[txn_id]['reply_content'] = raw_body
        if received_at is not None:
            # Format: 2026-04-07T13:55:20
            try:
                dt = datetime.fromisoformat(received_at)
                state[txn_id]['replied_at'] = dt.replace(microsecond=0).isoformat()
            except:
                state[txn_id]['replied_at'] = received_at
        if mail_sent_at is not None:
            state[txn_id]['mail_status'] = True
            try:
                dt = datetime.fromisoformat(mail_sent_at)
                state[txn_id]['mail_sent_at'] = dt.replace(microsecond=0).isoformat()
            except:
                state[txn_id]['mail_sent_at'] = mail_sent_at
            
        temp_file = STATE_FILE + ".tmp"
        with open(temp_file, "w") as f:
            json.dump(state, f, indent=2)
        os.replace(temp_file, STATE_FILE)
        log.info(f"JSON state updated for Txn: {txn_id}")
    else:
        log.warning(f"Txn {txn_id} not found in JSON state during update")

async def update_db_sent(txn_id, sent_at, db):
    try:
        await db.execute("""
            UPDATE transactions 
            SET reminder_sent_at = %s, reminder_count = reminder_count + 1
            WHERE secondary_transaction_id = %s
        """, (sent_at, txn_id))
        await db.commit()
    except Exception as e:
        log.error(f"DB update sent error: {e}")

def append_to_excel(data: dict):
    try:
        dist_id = data.get("distributor_id", "Unknown")
        excel_path = OUTPUTS / f"{dist_id}_replies.xlsx"
        OUTPUTS.mkdir(exist_ok=True)

        new_row = {
            "retailer_id": data.get("retailer_id"),
            "distributor_id": dist_id,
            "transaction_id": data.get("transaction_id"),
            "sku_name": data.get("sku_name"),
            "transaction_date": data.get("transaction_date"),
            "original_net_value": data.get("net_value"),
            "reply_received_at": data.get("received_at"),
            "promised_date": data.get("date"),
            "promised_days": data.get("days"),
            "amount_confirmed": data.get("amount"),
            "raw_reply": data.get("raw_reply")
        }

        if excel_path.exists():
            try:
                df = pd.read_excel(excel_path)
                df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)
            except Exception as e:
                log.warning(f"Excel read error (possible corruption), starting fresh: {e}")
                df = pd.DataFrame([new_row])
        else:
            df = pd.DataFrame([new_row])
        
        df.to_excel(excel_path, index=False)
        log.info(f"Excel updated: {excel_path}")
    except Exception as e:
        log.error(f"Failed to append to Excel: {e}")

async def main():
    nc  = await nats.connect(NATS_URL)
    
    # Listen for parsed replies
    sub_parsed = await nc.subscribe("reply.parsed")
    # Listen for sent reminders
    sub_sent = await nc.subscribe("reminder.sent")
    
    log.info("State Write Agent (v2.2) running...")

    async with await psycopg.AsyncConnection.connect(DSN) as db:
        async def watch_parsed():
            async for msg in sub_parsed.messages:
                try:
                    data = json.loads(msg.data)
                    txn_id = data.get("transaction_id")
                    
                    # 1. Update JSON state (Crucial for Dashboard)
                    try:
                        update_json_state(
                            txn_id, 
                            raw_body=data.get("raw_reply"), 
                            received_at=data.get("received_at")
                        )
                    except Exception as e:
                        log.error(f"JSON State Update Error: {e}")

                    # 2. Update Excel (Secondary)
                    append_to_excel(data)
                    
                except Exception as e:
                    log.error(f"Global Parsed Watcher Error: {e}")

        async def watch_sent():
            async for msg in sub_sent.messages:
                try:
                    data = json.loads(msg.data)
                    txn_id = data.get("transaction_id")
                    sent_at = data.get("sent_at")
                    update_json_state(txn_id, mail_sent_at=sent_at)
                    await update_db_sent(txn_id, sent_at, db)
                except Exception as e:
                    log.error(f"State Sent Error: {e}")

        await asyncio.gather(watch_parsed(), watch_sent())

if __name__ == "__main__":
    import selectors
    loop_factory = lambda: asyncio.SelectorEventLoop(selectors.SelectSelector())
    asyncio.run(main(), loop_factory=loop_factory)
