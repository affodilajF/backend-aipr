# PAYLOADED
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import struct
import json
import base64
# import paho.mqtt.client as mqtt
# import asyncio

app = FastAPI()

# CORS supaya bisa diakses dari frontend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

viewers = set()
producer: WebSocket | None = None

# TESTING CTYPES 
# @app.websocket("/ws/stream")
# async def stream_receiver(websocket: WebSocket):
#     await websocket.accept()
#     print("📡 Axera Pi connected")
#     try:
#         while True:
#             # Terima JSON string dari client Axera Pi
#             data = await websocket.receive_text()
#             try:
#                 parsed = json.loads(data)
#                 print("Received:", parsed)  # Bisa diolah lebih lanjut
#                 # Broadcast ke semua viewer jika perlu
#                 # await manager.broadcast(data)
#             except json.JSONDecodeError as e:
#                 print("❌ Gagal decode JSON:", e)
#     except WebSocketDisconnect:
#         print("🛑 Axera Pi disconnected")

# VERSI SIMPLE TANPA METADATA

# @app.websocket("/ws/stream")
# async def stream_receiver(websocket: WebSocket):
#     global producer
#     await websocket.accept()
#     producer = websocket
#     print("📡 Axera Pi connected")

#     try:
#         while True:
#             # Terima payload bytes dari Axera Pi
#             payload = await websocket.receive_bytes()

#             b64 = base64.b64encode(payload).decode("utf-8")

#             # Buat object untuk dikirim ke viewer
#             frame_to_send = {
#                 "image": b64,
#                 # "metadata": metadata
#             }
#             text_payload = json.dumps(frame_to_send)

#             # Kirim ke semua viewer
#             for viewer in viewers.copy():
#                 try:
#                     await viewer.send_text(text_payload)
#                 except Exception:
#                     viewers.remove(viewer)

#     except WebSocketDisconnect:
#         print("🛑 Axera Pi disconnected")
#         producer = None

# from fastapi import File, UploadFile
# from fastapi.responses import JSONResponse
# import os
# import time
# import shutil
# UPLOAD_DIR = os.path.join(os.path.dirname(__file__), "uploads")
# os.makedirs(UPLOAD_DIR, exist_ok=True)
# @app.post("/api/upload")
# async def upload_file(file: UploadFile = File(...)):
#     try:
#         # Buat nama file unik pakai timestamp
#         filename = f"{int(time.time())}_{file.filename}"
#         file_path = os.path.join(UPLOAD_DIR, filename)

#         # Simpan file ke direktori
#         with open(file_path, "wb") as buffer:
#             shutil.copyfileobj(file.file, buffer)

#         return JSONResponse(
#             status_code=200,
#             content={"message": "File uploaded successfully", "path": file_path},
#         )

#     except Exception as e:
#         return JSONResponse(
#             status_code=500,
#             content={"error": f"Failed to upload file: {str(e)}"},
#         )

# INI YG KEPAKE --------------------

@app.websocket("/ws/stream")
async def stream_receiver(websocket: WebSocket):
    global producer
    await websocket.accept()
    producer = websocket
    print("📡 Axera Pi connected")

    try:
        while True:
            # Terima payload bytes dari Axera Pi
            payload = await websocket.receive_bytes()

            print(f"Received payload of size: {len(payload)} bytes")

            if len(payload) < 4:
                continue  # minimal ada header 4 bytes

            # Ambil panjang metadata (4 bytes unsigned int)
            metadata_len = struct.unpack(">I", payload[:4])[0]

            # Ambil metadata JSON
            metadata_bytes = payload[4:4+metadata_len]
            try:
                metadata = json.loads(metadata_bytes)
            except Exception as e:
                print(f"Gagal decode metadata: {e}")
                continue

            # Ambil sisa sebagai jpeg_data
            jpeg_data = payload[4+metadata_len:]

            # Encode image menjadi base64 untuk dikirim ke viewer
            b64 = base64.b64encode(jpeg_data).decode("utf-8")

            # Buat object untuk dikirim ke viewer
            frame_to_send = {
                "image": b64,
                "metadata": metadata
            }
            text_payload = json.dumps(frame_to_send)

            # Kirim ke semua viewer
            for viewer in viewers.copy():
                try:
                    await viewer.send_text(text_payload)
                except Exception:
                    viewers.remove(viewer)

    except WebSocketDisconnect:
        print("🛑 Axera Pi disconnected")
        producer = None

@app.websocket("/ws/view")
async def stream_viewer(websocket: WebSocket):
    await websocket.accept()
    print("👀 Viewer connected")
    viewers.add(websocket)
    try:
        while True:
            await websocket.receive_text()  # keep alive
    except WebSocketDisconnect:
        print("👋 Viewer disconnected")
        viewers.remove(websocket)



### MQTT RELAY
# clients = set()

# MQTT_BROKER = "127.0.0.1"
# MQTT_PORT = 1883
# MQTT_TOPIC = "axera/sync"

# # MQTT callback
# def on_message(client, userdata, msg):
#     payload = msg.payload.decode()
#     asyncio.run_coroutine_threadsafe(broadcast(payload), asyncio.get_event_loop())

# async def broadcast(message: str):
#     for ws in clients.copy():
#         try:
#             await ws.send_text(message)
#         except:
#             clients.remove(ws)

# # MQTT setup
# mqtt_client = mqtt.Client()
# mqtt_client.on_message = on_message
# mqtt_client.connect(MQTT_BROKER, MQTT_PORT)
# mqtt_client.subscribe(MQTT_TOPIC)
# mqtt_client.loop_start()

# # WebSocket endpoint
# @app.websocket("/ws/mqtt")
# async def websocket_endpoint(ws: WebSocket):
#     await ws.accept()
#     clients.add(ws)
#     try:
#         while True:
#             await ws.receive_text()  # keep connection alive
#     except:
#         clients.remove(ws)







# -----------------------------
# from fastapi import FastAPI, WebSocket, WebSocketDisconnect
# from fastapi.middleware.cors import CORSMiddleware
# import base64

# app = FastAPI()
# connected_clients = set()

# # CORS supaya bisa diakses dari frontend
# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=["*"],
#     allow_credentials=True,
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# viewers = set()
# producer: WebSocket | None = None

# @app.websocket("/ws/stream")
# async def stream_receiver(websocket: WebSocket):
#     global producer
#     await websocket.accept()
#     producer = websocket
#     print("📡 Axera Pi connected")

#     try:
#         while True:
#             data = await websocket.receive_bytes()
#             b64 = base64.b64encode(data).decode("utf-8")
#             for viewer in viewers.copy():
#                 try:
#                     await viewer.send_text(b64)
#                 except:
#                     viewers.remove(viewer)
#     except WebSocketDisconnect:
#         print("🛑 Axera Pi disconnected")
#         producer = None


# @app.websocket("/ws/view")
# async def stream_viewer(websocket: WebSocket):
#     await websocket.accept()
#     print("👀 Viewer connected")
#     viewers.add(websocket)
#     try:
#         while True:
#             await websocket.receive_text()  # keep alive
#     except WebSocketDisconnect:
#         print("👋 Viewer disconnected")
#         viewers.remove(websocket)

# -------------------------------

# from fastapi import FastAPI, WebSocket, WebSocketDisconnect
# from fastapi.middleware.cors import CORSMiddleware
# import json

# app = FastAPI()

# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=["*"],
#     allow_credentials=True,
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# viewers = set()
# producer: WebSocket | None = None

# @app.websocket("/ws/stream")
# async def stream_receiver(websocket: WebSocket):
#     global producer
#     await websocket.accept()
#     producer = websocket
#     print("📡 Axera Pi connected")

#     try:
#         while True:
#             text = await websocket.receive_text()
#             data = json.loads(text)
#             # image_b64 = base64.b64encode(data.get("image")).decode("utf-8")
#             image_b64 = data.get("image")

#             for viewer in viewers.copy():
#                 try:
#                     await viewer.send_text(image_b64)
#                 except:
#                     viewers.remove(viewer)
#     except WebSocketDisconnect:
#         print("🛑 Axera Pi disconnected")
#         producer = None


# @app.websocket("/ws/view")
# async def stream_viewer(websocket: WebSocket):
#     await websocket.accept()
#     print("👀 Viewer connected")
#     viewers.add(websocket)
#     try:
#         while True:
#             await websocket.receive_text()  # keep alive
#     except WebSocketDisconnect:
#         print("👋 Viewer disconnected")
#         viewers.remove(websocket)

