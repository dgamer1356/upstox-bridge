import asyncio
import json
import os
import threading
import upstox_client
import websockets

ACCESS_TOKEN = os.environ.get("ACCESS_TOKEN", "")
PORT = int(os.environ.get("PORT", 8765))

INSTRUMENTS = [
    "NSE_INDEX|Nifty 50",
    "NSE_INDEX|Nifty Bank",
    "NSE_INDEX|Nifty Fin Service",
    "NSE_EQ|INE009A01021",  # INFY
    "NSE_EQ|INE154A01025",  # ITC
    "NSE_EQ|INE040A01034",  # HDFCBANK
    "NSE_EQ|INE467B01029",  # TCS
    "NSE_EQ|INE090A01021",  # ICICIBANK
]

connected_clients = set()

async def ws_handler(websocket):
    connected_clients.add(websocket)
    try:
        await websocket.wait_closed()
    finally:
        connected_clients.remove(websocket)

def broadcast(payload):
    if not connected_clients:
        return
    msg = json.dumps(payload)
    for ws in list(connected_clients):
        asyncio.run_coroutine_threadsafe(ws.send(msg), loop)

def start_upstox_stream():
    if not ACCESS_TOKEN:
        print("ERROR: ACCESS_TOKEN environment variable not set.")
        return
    config = upstox_client.Configuration()
    config.access_token = ACCESS_TOKEN
    streamer = upstox_client.MarketDataStreamerV3(upstox_client.ApiClient(config))

    def on_open():
        print("Connected to Upstox Live Feed!")
        streamer.subscribe(INSTRUMENTS, "full")

    def on_message(message):
        broadcast(message)

    streamer.on("open", on_open)
    streamer.on("message", on_message)
    streamer.auto_reconnect(True, 5, 10)
    streamer.connect()

async def main():
    global loop
    loop = asyncio.get_running_loop()
    threading.Thread(target=start_upstox_stream, daemon=True).start()
    async with websockets.serve(ws_handler, "0.0.0.0", PORT):
        print(f"Cloud Bridge running on port {PORT}")
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
