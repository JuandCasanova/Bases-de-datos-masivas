import json
import asyncio
from fastapi import FastAPI, WebSocket
from kafka import KafkaConsumer

app = FastAPI()

consumer = KafkaConsumer(
    'ubicaciones',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()

    loop = asyncio.get_event_loop()

    def get_messages():
        for msg in consumer:
            return msg.value

    while True:
        data = await loop.run_in_executor(None, get_messages)
        await websocket.send_json(data)