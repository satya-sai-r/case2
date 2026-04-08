import asyncio
import json
import logging
import os
import re
import nats
import requests
import dateparser
from datetime import datetime, timedelta, UTC
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [reply_parser] %(levelname)s %(message)s",
    handlers=[logging.FileHandler("logs/reply_parser.log"), logging.StreamHandler()],
)
log = logging.getLogger(__name__)

NATS_URL     = os.getenv("NATS_URL")
DUCKLING_URL = os.getenv("DUCKLING_URL")
STATE_FILE   = "data/system_state.json"

def load_state():
    with open(STATE_FILE, "r") as f:
        return json.load(f)

def parse_reply(text: str) -> dict:
    res = {}
    # 1. Attempt Duckling
    try:
        resp = requests.post(f"{DUCKLING_URL}/parse", data={"locale": "en_IN", "text": text, "dims": '["time","duration","amount-of-money"]'}, timeout=5)
        entities = resp.json()
        for e in entities:
            if e['dim'] == 'time': 
                res['date'] = e['value']['value'][:10]
            if e['dim'] == 'duration':
                # Convert duration to days if possible
                val = e['value']
                if val.get('unit') == 'day':
                    res['days'] = val['value']
                elif 'normalized' in val:
                    res['days'] = round(val['normalized']['value'] / 86400)
            if e['dim'] == 'amount-of-money': 
                res['amount'] = e['value']['value']
    except:
        pass
    
    # 2. Fallback to dateparser if date/days not found
    if 'date' not in res and 'days' not in res:
        # Check for "in X days" manually as a simple fallback
        match = re.search(r"in\s+(\d+)\s+days?", text, re.IGNORECASE)
        if match:
            res['days'] = int(match.group(1))
        else:
            parsed_date = dateparser.parse(text, settings={'PREFER_DATES_FROM': 'future'})
            if parsed_date:
                res['date'] = parsed_date.strftime("%Y-%m-%d")
            
    return res

async def main():
    nc = await nats.connect(NATS_URL)
    sub = await nc.subscribe("reply.received")
    log.info("Reply Parser Agent running...")

    async for msg in sub.messages:
        try:
            payload = json.loads(msg.data)
            txn_id = payload['transaction_id']
            state = load_state()
            
            if txn_id in state:
                meta = state[txn_id]
                body = payload['body']
                received_at_str = payload['received_at']
                
                parsed = parse_reply(body)
                
                # Bi-directional calculation for date/days
                try:
                    received_dt = datetime.fromisoformat(received_at_str)
                    
                    # 1. If we have days but no date, calculate it from received_at
                    if 'days' in parsed and 'date' not in parsed:
                        promised_dt = received_dt + timedelta(days=int(parsed['days']))
                        parsed['date'] = promised_dt.strftime("%Y-%m-%d")
                    
                    # 2. If we have date but no days, calculate it relative to received_at
                    elif 'date' in parsed and 'days' not in parsed:
                        promised_dt = datetime.strptime(parsed['date'], "%Y-%m-%d")
                        # Match timezone-awareness of received_dt
                        if received_dt.tzinfo:
                            promised_dt = promised_dt.replace(tzinfo=received_dt.tzinfo)
                        delta = promised_dt - received_dt
                        parsed['days'] = delta.days
                except Exception as e:
                    log.error(f"Date/Days calculation error: {e}")

                result = {
                    "transaction_id": txn_id,
                    "retailer_id": meta.get('retailer_id'),
                    "distributor_id": meta.get('distributor_id'),
                    "sku_name": meta.get('sku_name'),
                    "transaction_date": meta.get('transaction_date'),
                    "net_value": meta.get('net_value'),
                    "raw_reply": body,
                    "received_at": received_at_str,
                    "date": parsed.get('date'),
                    "days": parsed.get('days'),
                    "amount": parsed.get('amount')
                }
                await nc.publish("reply.parsed", json.dumps(result).encode())
                log.info(f"PARSED: {txn_id} -> Date: {parsed.get('date')}, Days: {parsed.get('days')}")
        except Exception as e:
            log.error(f"Parser error: {e}")

if __name__ == "__main__":
    import selectors
    loop_factory = lambda: asyncio.SelectorEventLoop(selectors.SelectSelector())
    asyncio.run(main(), loop_factory=loop_factory)
