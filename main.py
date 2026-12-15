import asyncio
import json
import time
import websockets

async def heartbeat(ws):
    while True:
        await asyncio.sleep(25)
        try:
            await ws.send("ping")
        except Exception:
            break


async def test():
    messages = []
    async with websockets.connect("wss://ws.bitget.com/v2/ws/public") as websocket:
        asyncio.create_task(heartbeat(websocket))
        await websocket.send(json.dumps(
            {
                "op": "subscribe",
                "args": [
                    {
                        "instType": "SPOT",
                        "channel": "ticker",
                        "instId": "BTCUSDT"
                    }
                ]
            }
        ))

        async for message in websocket:
            if message == "pong" or "subscribe" in message:
                continue
        
            messages.append((message, time.time_ns()))
        
            if len(messages) >= 1000:
                break

    with open("python.websocket.data", "w", encoding = "utf-8") as stream :
        for element in messages :
            stream.write(f"{element[0]} {element[1]}\n")


if __name__ == "__main__" :
    asyncio.run(test())
