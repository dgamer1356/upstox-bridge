import os
import json
import asyncio
import datetime
import requests
import websockets

ACCESS_TOKEN = os.environ.get("ACCESS_TOKEN", "")
CONNECTED_CLIENTS = set()

INSTRUMENTS = {
    "NSE_INDEX|Nifty 50": "NIFTY",
    "NSE_INDEX|Nifty Bank": "BANKNIFTY",
    "NSE_INDEX|Nifty Fin Service": "FINNIFTY",
    "NSE_EQ|INE009A01021": "INFY",
    "NSE_EQ|INE154A01025": "ITC",
    "NSE_EQ|INE040A01034": "HDFCBANK",
    "NSE_EQ|INE467B01029": "TCS",
    "NSE_EQ|INE090A01021": "ICICIBANK",
}

def get_expiry_date(sym: str) -> str:
    today = datetime.date.today()
    if sym == "NIFTY":
        # Next Tuesday (Weekly)
        days_ahead = (1 - today.weekday() + 7) % 7
        return (today + datetime.timedelta(days=days_ahead)).strftime("%Y-%m-%d")
    else:
        # Last Tuesday of current month (Monthly)
        next_month = (today.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
        last_day = next_month - datetime.timedelta(days=1)
        offset = (last_day.weekday() - 1 + 7) % 7
        last_tue = last_day - datetime.timedelta(days=offset)
        if last_tue < today:
            next_m2 = (next_month.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
            last_day = next_m2 - datetime.timedelta(days=1)
            offset = (last_day.weekday() - 1 + 7) % 7
            last_tue = last_day - datetime.timedelta(days=offset)
        return last_tue.strftime("%Y-%m-%d")

def fetch_chain_sync(instrument_key: str, expiry: str):
    url = "https://api.upstox.com/v2/option/chain"
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {ACCESS_TOKEN}"
    }
    params = {"instrument_key": instrument_key, "expiry_date": expiry}
    resp = requests.get(url, headers=headers, params=params, timeout=5)
    if resp.status_code == 200:
        return resp.json().get("data", [])
        print(f"Upstox error {resp.status_code} for {instrument_key} ({expiry}): {resp.text}")
    return []

async def broadcast(message: str):
    if CONNECTED_CLIENTS:
        await asyncio.gather(
            *[client.send(message) for client in CONNECTED_CLIENTS],
            return_exceptions=True
        )

async def option_chain_loop():
    while True:
        if ACCESS_TOKEN and CONNECTED_CLIENTS:
            chain_payload = {}
            for key, sym in INSTRUMENTS.items():
                expiry = get_expiry_date(sym)
                rows = await asyncio.to_thread(fetch_chain_sync, key, expiry)
                strikes = {}
                for row in rows:
                    strike = row.get("strike_price")
                    ce_ltp = row.get("call_options", {}).get("market_data", {}).get("ltp")
                    pe_ltp = row.get("put_options", {}).get("market_data", {}).get("ltp")
                    if strike is not None:
                        strikes[str(int(strike))] = {"CE": ce_ltp, "PE": pe_ltp}
                if strikes:
                    chain_payload[sym] = strikes
            if chain_payload:
                await broadcast(json.dumps({"type": "option_chain", "data": chain_payload}))
        await asyncio.sleep(5)

async def handle_client(websocket):
    CONNECTED_CLIENTS.add(websocket)
    try:
        await websocket.wait_closed()
    finally:
        CONNECTED_CLIENTS.discard(websocket)

async def main():
    port = int(os.environ.get("PORT", 8765))
    asyncio.create_task(option_chain_loop())

    async with websockets.serve(handle_client, "0.0.0.0", port):
        print(f"Bridge running on port {port}")
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
