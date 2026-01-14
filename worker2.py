import os
import json
import time
import cv2
import numpy as np
from datetime import datetime
from confluent_kafka import Producer, Consumer, KafkaError


def log(level, message, worker_id):
    ts = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    print(f"[{ts}] [{level}] [{worker_id}] {message}")


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
WORKER_ID = os.getenv("WORKER_ID", "worker-2")
HEARTBEAT_INTERVAL = 5

producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "message.max.bytes": 10 * 1024 * 1024,
    }
)
consumer = Consumer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "image-workers",
        "auto.offset.reset": "latest",
        "fetch.message.max.bytes": 10 * 1024 * 1024,
        "max.partition.fetch.bytes": 10 * 1024 * 1024,
    }
)
consumer.subscribe(["tasks"])

log("INFO", f"Connected to Kafka at {KAFKA_BOOTSTRAP}", WORKER_ID)
log("INFO", "Ready and waiting for tasks...", WORKER_ID)


def encode_image_to_hex(img):
    ok, buf = cv2.imencode(".jpg", img, [int(cv2.IMWRITE_JPEG_QUALITY), 85])
    if not ok:
        raise ValueError("Image encoding failed")
    return buf.tobytes().hex()


def decode_hex_to_image(hex_str):
    data = bytes.fromhex(hex_str)
    arr = np.frombuffer(data, np.uint8)
    return cv2.imdecode(arr, cv2.IMREAD_COLOR)


def process_tile(image, transform="grayscale", params=None):
    params = params or {}

    try:
        if transform == "grayscale":
            return cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)

        elif transform == "blur":
            k = max(1, int(params.get("kernel", 11)))
            if k % 2 == 0:
                k += 1
            return cv2.GaussianBlur(image, (k, k), 0)

        elif transform == "edge":
            low = int(params.get("low", 100))
            high = int(params.get("high", 200))
            return cv2.Canny(image, low, high)

        elif transform == "sharpen":
            s = float(params.get("strength", 1.0))
            kernel = np.array([[-1, -1, -1], [-1, 8 + s, -1], [-1, -1, -1]])
            return cv2.filter2D(image, -1, kernel)

        elif transform == "emboss":
            i = float(params.get("intensity", 1.0))
            kernel = np.array([[-2, -i, 0], [-i, 1, i], [0, i, 2]])
            gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
            embossed = cv2.filter2D(gray, -1, kernel)
            return cv2.normalize(embossed, None, 0, 255, cv2.NORM_MINMAX)

        elif transform == "sepia":
            s = float(params.get("strength", 1.0))
            kernel = np.array(
                [
                    [0.272 * s, 0.534 * s, 0.131 * s],
                    [0.349 * s, 0.686 * s, 0.168 * s],
                    [0.393 * s, 0.769 * s, 0.189 * s],
                ]
            )
            return cv2.transform(image, kernel)

        elif transform == "cartoonify":
            block = int(params.get("blockSize", 9))
            smooth = int(params.get("smooth", 300))
            gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
            gray = cv2.medianBlur(gray, 5)
            edges = cv2.adaptiveThreshold(
                gray, 255, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY, block, 9
            )
            color = cv2.bilateralFilter(image, 9, smooth, smooth)
            return cv2.bitwise_and(color, color, mask=edges)

        elif transform == "vintage":
            strength = float(params.get("strength", 1.0))
            kernel = (
                np.array(
                    [
                        [0.393, 0.769, 0.189],
                        [0.349, 0.686, 0.168],
                        [0.272, 0.534, 0.131],
                    ]
                )
                * strength
            )
            vintage = cv2.transform(image, kernel)
            vintage = np.clip(vintage, 0, 255).astype(np.uint8)

            rows, cols = vintage.shape[:2]
            x_kernel = cv2.getGaussianKernel(cols, cols / 2)
            y_kernel = cv2.getGaussianKernel(rows, rows / 2)
            mask = y_kernel * x_kernel.T
            mask /= mask.max()
            return (vintage * mask[:, :, np.newaxis]).astype(np.uint8)

        elif transform == "sketch":
            gray = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
            inv = cv2.bitwise_not(gray)
            blur = cv2.GaussianBlur(inv, (21, 21), 0)
            return cv2.divide(gray, cv2.bitwise_not(blur), scale=256.0)

        elif transform == "brightness":
            factor = float(params.get("factor", 1.3))
            hsv = cv2.cvtColor(image, cv2.COLOR_BGR2HSV).astype(np.float64)
            hsv[:, :, 2] = np.clip(hsv[:, :, 2] * factor, 0, 255)
            return cv2.cvtColor(np.uint8(hsv), cv2.COLOR_HSV2BGR)

        elif transform == "contrast":
            clip_limit = float(params.get("clipLimit", 3.0))
            lab = cv2.cvtColor(image, cv2.COLOR_BGR2LAB)
            l, a, b = cv2.split(lab)
            clahe = cv2.createCLAHE(clipLimit=clip_limit, tileGridSize=(8, 8))
            cl = clahe.apply(l)
            enhanced = cv2.merge((cl, a, b))
            return cv2.cvtColor(enhanced, cv2.COLOR_LAB2BGR)

        elif transform == "posterize":
            levels = int(params.get("levels", 8))
            indices = np.arange(0, 256)
            divider = np.linspace(0, 255, levels + 1)[1:]
            quantiz = np.linspace(0, 255, levels + 1).astype(np.int32)
            color_levels = np.clip(np.digitize(indices, divider), 0, levels)
            palette = quantiz[color_levels]
            return palette[image].astype(np.uint8)
        elif transform == "invert":
            return cv2.bitwise_not(image)

        else:
            return cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)

    except Exception as e:
        raise RuntimeError(f"Failed to apply transform '{transform}': {e}") from e


def send_result(job_id, tile_id, coords, processed_img):
    result_msg = {
        "job_id": job_id,
        "tile_id": tile_id,
        "coords": coords,
        "tile_bytes_hex": encode_image_to_hex(processed_img),
    }
    producer.produce("results", json.dumps(result_msg).encode("utf-8"))
    producer.flush()
    consumer.commit(asynchronous=False)


def send_heartbeat():
    msg = {"worker_id": WORKER_ID, "status": "active", "ts": int(time.time())}
    try:
        producer.produce("heartbeats", json.dumps(msg).encode("utf-8"))
        producer.flush()
        log("DEBUG", "Heartbeat sent.", WORKER_ID)
    except BufferError:
        log("WARN", "Kafka queue full, dropped heartbeat.", WORKER_ID)
    except Exception as e:
        log("ERROR", f"Failed to send heartbeat: {e}", WORKER_ID)


last_heartbeat = 0

while True:
    msg = consumer.poll(1.0)
    now = time.time()

    if now - last_heartbeat >= HEARTBEAT_INTERVAL:
        send_heartbeat()
        last_heartbeat = now

    if msg is None:
        continue

    if msg.error():
        if msg.error().code() != KafkaError._PARTITION_EOF:
            log("ERROR", f"Kafka error: {msg.error()}", WORKER_ID)
        continue

    try:
        payload = json.loads(msg.value().decode("utf-8"))

        job_id = payload["job_id"]
        tile_id = payload["tile_id"]
        coords = payload["coords"]
        tile_hex = payload["tile_bytes_hex"]

        transform_data = payload.get("transform", {})
        transform = transform_data.get("name", "grayscale")
        params = transform_data.get("params", {})

        log(
            "INFO",
            f"Processing tile {tile_id} for job {job_id[:8]} "
            f"({coords['w']}x{coords['h']}, transform={transform})",
            WORKER_ID,
        )

        img = decode_hex_to_image(tile_hex)
        processed = process_tile(img, transform=transform, params=params)

        if processed.ndim == 2:
            processed = cv2.cvtColor(processed, cv2.COLOR_GRAY2BGR)

        send_result(job_id, tile_id, coords, processed)
        log("INFO", f"Tile {tile_id} processed and sent successfully.", WORKER_ID)

    except Exception as e:
        log("ERROR", f"Error processing message: {e}", WORKER_ID)
        import traceback

        traceback.print_exc()
