import asyncio
import json
import logging
import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from datetime import datetime, UTC

import nats
from dotenv import load_dotenv
from jinja2 import Environment, FileSystemLoader

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [email_dispatch] %(levelname)s %(message)s",
    handlers=[logging.FileHandler("logs/email_dispatch.log"), logging.StreamHandler()],
)
log = logging.getLogger(__name__)

STATE_FILE   = "data/system_state.json"
NATS_URL     = os.getenv("NATS_URL")
SMTP_HOST    = os.getenv("SMTP_HOST")
SMTP_PORT    = int(os.getenv("SMTP_PORT", "587"))
FROM_EMAIL   = os.getenv("FROM_EMAIL")
SMTP_PASS    = os.getenv("GMAIL_APP_PASSWORD")
RETAILER_MAP = json.loads(os.getenv("RETAILER_EMAIL_MAP", "{}"))
DEFAULT_RECIPIENT = os.getenv("DEFAULT_RECIPIENT", "spuvvala@gitam.in")

jinja = Environment(loader=FileSystemLoader("templates"))

def load_state():
    with open(STATE_FILE, "r") as f:
        return json.load(f)

async def handle_reminder(payload: dict, nc) -> None:
    txn_id = payload["secondary_transaction_id"]
    state = load_state()
    
    if txn_id not in state:
        log.warning(f"Txn {txn_id} not found in state file!")
        return

    data = state[txn_id]
    to_addr = RETAILER_MAP.get(data['retailer_id'], DEFAULT_RECIPIENT)
    
    result = {
        "txn_id": txn_id,
        "smtp_connected": False,
        "recipient_accepted": False,
        "log_updated": False,
        "error": None
    }
    
    try:
        server = smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10)
        result["smtp_connected"] = True
        
        if SMTP_HOST != "localhost":
            server.ehlo()
            server.starttls()
            server.ehlo()
            server.login(FROM_EMAIL, SMTP_PASS)
            
        template = jinja.get_template("reminder_email.html")
        html = template.render(
            retailer_id=data['retailer_id'],
            distributor_id=data['distributor_id'],
            transaction_date=data['transaction_date'],
            items=[{"sku_name": data.get("sku_name", "N/A"), "secondary_net_value": data['net_value']}],
            total_payable=data['net_value'],
            transaction_id=txn_id
        )
        
        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"Payment Reminder [{txn_id}]"
        msg["From"] = FROM_EMAIL
        msg["To"] = to_addr
        msg.attach(MIMEText(html, "html"))
        
        server.sendmail(FROM_EMAIL, to_addr, msg.as_string())
        result["recipient_accepted"] = True
        server.quit()
        
        log.info(f"SUCCESS: {txn_id} sent to {to_addr}")
        result["log_updated"] = True
        
    except Exception as e:
        result["error"] = str(e)
        log.error(f"Dispatch failed for {txn_id}: {e}")

    if result["smtp_connected"] and result["recipient_accepted"] and result["log_updated"]:
        await nc.publish("reminder.sent", json.dumps({
            "transaction_id": txn_id,
            "sent_at": datetime.now(UTC).isoformat()
        }).encode())
    else:
        log.error(f"Dispatch finalized with failure: {result}")

async def main():
    nc = await nats.connect(NATS_URL)
    sub = await nc.subscribe("reminder.due")
    log.info(f"Email Dispatch Agent running and subscribed to 'reminder.due'...")
    async for msg in sub.messages:
        log.info(f"Received NATS event: {msg.data.decode()}")
        await handle_reminder(json.loads(msg.data), nc)

if __name__ == "__main__":
    import selectors
    loop_factory = lambda: asyncio.SelectorEventLoop(selectors.SelectSelector())
    asyncio.run(main(), loop_factory=loop_factory)
