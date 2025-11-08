import os
import json
import time
import cv2
import redis
import numpy as np
import threading
import logging
from uuid import uuid4
from datetime import datetime
from flask import Flask, request, jsonify, render_template, send_file
from confluent_kafka import Producer, Consumer, KafkaError, KafkaException
from confluent_kafka.admin import AdminClient


def log(level, message):
    ts = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    print(f"[{ts}] [{level}] {message}")


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

DEFAULT_TILE_SIZE = 512

r = redis.from_url(REDIS_URL, decode_responses=True)
app = Flask(__name__)
logging.getLogger("werkzeug").setLevel(logging.ERROR)

producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "message.max.bytes": 10 * 1024 * 1024,
    }
)
consumer = Consumer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"master-result-consumer-{time.time()}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
        "fetch.message.max.bytes": 10 * 1024 * 1024,
        "max.partition.fetch.bytes": 10 * 1024 * 1024,
    }
)
consumer.subscribe(["results", "heartbeats"])
admin_client = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})


def encode_image_to_hex(img):
    ok, buf = cv2.imencode(".jpg", img, [int(cv2.IMWRITE_JPEG_QUALITY), 85])
    return buf.tobytes().hex() if ok else None


def decode_hex_to_image(hex_str):
    data = bytes.fromhex(hex_str)
    arr = np.frombuffer(data, np.uint8)
    return cv2.imdecode(arr, cv2.IMREAD_COLOR)


def publish_task(job_id, tile_id, coords, tile_hex, transform_data):
    msg = {
        "job_id": job_id,
        "tile_id": tile_id,
        "coords": coords,
        "tile_bytes_hex": tile_hex,
        "transform": transform_data,
    }

    try:
        producer.produce("tasks", json.dumps(msg).encode("utf-8"))
    except KafkaException as e:
        log("ERROR", f"Failed to publish tile {tile_id}: {e}")
        raise RuntimeError("Tile size too large for Kafka")


def check_broker_status():
    try:
        md = admin_client.list_topics(timeout=3)
        broker_id = next(iter(md.brokers.values())).id
        return {
            "status": "online",
            "topics": list(md.topics.keys()),
            "broker_id": broker_id,
        }
    except Exception as e:
        return {"status": "offline", "error": str(e)}


def split_image(img, tile_size=DEFAULT_TILE_SIZE):
    """Split image into non-overlapping tiles."""
    h, w = img.shape[:2]
    tiles = []

    for y in range(0, h, tile_size):
        for x in range(0, w, tile_size):
            tile = img[y : y + tile_size, x : x + tile_size]
            tile_id = f"{y}_{x}"
            coords = {"x": x, "y": y, "w": tile.shape[1], "h": tile.shape[0]}
            tiles.append((tile_id, coords, encode_image_to_hex(tile)))

    return tiles, h, w


def reconstruct_image(job_id):
    meta = r.hgetall(f"job:{job_id}")
    if not meta:
        log("WARNING", f"No metadata found for job {job_id}")
        return

    if meta.get("status") == "completed":
        log("INFO", f"Job {job_id[:8]}... already completed, skipping.")
        return

    total_tiles = int(meta.get("total_tiles", 0))
    received = r.hlen(f"job:{job_id}:tiles")

    if received < total_tiles:
        log("INFO", f"Reconstruct called early ({received}/{total_tiles})")
        return

    w, h = int(meta["width"]), int(meta["height"])
    canvas = np.zeros((h, w, 3), dtype=np.uint8)
    job_dir = f"./jobs/{job_id}"
    os.makedirs(job_dir, exist_ok=True)

    tiles = r.hgetall(f"job:{job_id}:tiles")
    processed = 0

    for tile_id, record_json in tiles.items():
        try:
            record = json.loads(record_json)
            path = record["path"]
            coords = record["coords"]
        except Exception as e:
            log("ERROR", f"Invalid tile record {tile_id}: {e}")
            continue

        if not os.path.exists(path):
            continue

        img = cv2.imread(path)
        if img is None:
            continue

        x, y = coords["x"], coords["y"]
        h_tile, w_tile = img.shape[:2]
        canvas[y : y + h_tile, x : x + w_tile] = img
        processed += 1

    out_path = os.path.join(job_dir, "result.jpg")
    cv2.imwrite(out_path, canvas)

    r.hset(
        f"job:{job_id}",
        mapping={
            "status": "completed",
            "result_path": out_path,
            "tiles_used": processed,
        },
    )

    log(
        "INFO",
        f"Reconstruction complete ({processed}/{total_tiles}) for {job_id[:8]}...",
    )


def consume_kafka():
    log("INFO", "Master node listening for results and heartbeats...")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue

        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                log("ERROR", f"Kafka error: {msg.error()}")
            continue

        try:
            payload = json.loads(msg.value().decode("utf-8"))
        except json.JSONDecodeError as e:
            log("ERROR", f"Invalid Kafka message: {e}")
            continue

        if msg.topic() == "results":
            handle_result_message(payload)
        elif msg.topic() == "heartbeats":
            handle_heartbeat_message(payload)


def handle_result_message(payload):
    job_id = payload.get("job_id")
    tile_id = payload.get("tile_id")
    coords = payload.get("coords")

    if not job_id or not tile_id:
        log("ERROR", "Invalid result message: missing job_id or tile_id")
        return

    job_status = r.hget(f"job:{job_id}", "status")
    if job_status == "completed":
        return

    if r.hexists(f"job:{job_id}:tiles", tile_id):
        return

    img = decode_hex_to_image(payload["tile_bytes_hex"])
    if img is None:
        log("ERROR", f"Failed to decode image for tile {tile_id}")
        return

    job_dir = f"./jobs/{job_id}"
    os.makedirs(job_dir, exist_ok=True)
    tile_path = os.path.join(job_dir, f"{tile_id}.jpg")
    cv2.imwrite(tile_path, img)

    record = {"path": tile_path, "coords": coords}
    r.hsetnx(f"job:{job_id}:tiles", tile_id, json.dumps(record))

    tiles_done = r.hlen(f"job:{job_id}:tiles")
    total = int(r.hget(f"job:{job_id}", "total_tiles") or 0)
    r.hset(f"job:{job_id}", "completed", tiles_done)

    log("INFO", f"Tile {tile_id} processed ({tiles_done}/{total})")

    if tiles_done >= total:
        reconstruct_image(job_id)


def handle_heartbeat_message(payload):
    worker = payload.get("worker_id")
    if not worker:
        return
    r.hset("workers", worker, json.dumps(payload))
    r.setex(f"worker_alive:{worker}", 10, "1")
    log("DEBUG", f"Heartbeat from {worker}")


@app.route("/")
def dashboard():
    return render_template("dashboard.html")


@app.route("/upload", methods=["POST"])
def upload():
    log("INFO", f"Upload received from {request.remote_addr}")

    if "file" not in request.files:
        return jsonify({"error": "No file uploaded"}), 400

    file = request.files["file"]
    transform = request.form.get("transform", "grayscale")
    transform_params = request.form.get("transform_params", "{}")

    try:
        transform_params = json.loads(transform_params)
    except json.JSONDecodeError:
        transform_params = {}

    img = cv2.imdecode(np.frombuffer(file.read(), np.uint8), cv2.IMREAD_COLOR)
    if img is None:
        return jsonify({"error": "Invalid image"}), 400

    h, w = img.shape[:2]
    try:
        req_tile_size = int(request.form.get("tile_size", DEFAULT_TILE_SIZE))
        tile_size = max(256, min(req_tile_size, min(h, w)))
    except ValueError:
        tile_size = DEFAULT_TILE_SIZE

    job_id = str(uuid4())
    job_dir = f"./jobs/{job_id}"
    os.makedirs(job_dir, exist_ok=True)

    original_path = os.path.join(job_dir, "original.jpg")
    cv2.imwrite(original_path, img)

    tiles, h, w = split_image(img, tile_size)
    total = len(tiles)
    log("INFO", f"Created job {job_id[:8]}... ({total} tiles, {w}x{h}px)")

    r.hset(
        f"job:{job_id}",
        mapping={
            "status": "processing",
            "total_tiles": total,
            "completed": 0,
            "height": h,
            "width": w,
            "transform": transform,
            "tile_size": tile_size,
            "original_path": original_path,
        },
    )

    for tile_id, coords, tile_hex in tiles:
        try:
            publish_task(
                job_id,
                tile_id,
                coords,
                tile_hex,
                {"name": transform, "params": transform_params},
            )
        except RuntimeError as e:
            log("ERROR", f"Failed to publish tile {tile_id}: {e}")
            return jsonify({"error": str(e)}), 400

    return jsonify(
        {
            "job_id": job_id,
            "total_tiles": total,
            "tile_size": tile_size,
        }
    )


@app.route("/status/<job_id>")
def status(job_id):
    meta = r.hgetall(f"job:{job_id}")
    tiles_done = r.hlen(f"job:{job_id}:tiles")

    workers_data = r.hgetall("workers")
    active_workers = {
        wid: json.loads(data)
        for wid, data in workers_data.items()
        if r.exists(f"worker_alive:{wid}")
    }

    broker = check_broker_status()
    return jsonify(
        {
            "job": meta,
            "tiles_completed": tiles_done,
            "workers": active_workers,
            "broker": broker,
        }
    )


@app.route("/original/<job_id>")
def original(job_id):
    path = r.hget(f"job:{job_id}", "original_path")
    if not path or not os.path.exists(path):
        return jsonify({"error": "Original image not found"}), 404
    return send_file(path, mimetype="image/jpeg")


@app.route("/result/<job_id>")
def result(job_id):
    path = r.hget(f"job:{job_id}", "result_path")
    if not path or not os.path.exists(path):
        return jsonify({"error": "Result not ready"}), 404
    return send_file(path, mimetype="image/jpeg")


@app.route("/workers")
def workers():
    workers_data = r.hgetall("workers")
    active_workers = {
        wid: json.loads(data)
        for wid, data in workers_data.items()
        if r.exists(f"worker_alive:{wid}")
    }
    return jsonify({"workers": active_workers})


@app.route("/broker_status")
def broker_status():
    """Endpoint to check Kafka broker status"""
    return jsonify(check_broker_status())


if __name__ == "__main__":
    threading.Thread(target=consume_kafka, daemon=True).start()
    log("INFO", "Master running at http://localhost:5000")
    app.run(host="0.0.0.0", port=5000)
