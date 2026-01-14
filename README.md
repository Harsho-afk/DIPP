# Distributed Image Processing System

A scalable distributed system for processing large images using Apache Kafka for task distribution and Redis for state management. The system splits images into tiles, processes them in parallel across multiple workers, and reconstructs the final result.

## Architecture Overview

The system consists of three main components:

**Master Node** - Flask web application that handles image uploads, splits images into tiles, publishes tasks to Kafka, collects results, and reconstructs the final image.

**Worker Nodes** - Standalone processes that consume tasks from Kafka, apply image transformations, and publish results back to the master.

**Message Broker** - Apache Kafka handles task distribution and result collection with three topics: tasks, results, and heartbeats.

**State Store** - Redis stores job metadata, tile information, and worker heartbeat data.

## Features

- Distributed image processing with horizontal scalability
- Support for 13 different image transformations
- Real-time progress tracking and worker monitoring
- Configurable tile sizes for optimal performance
- Automatic job reconstruction when all tiles are processed
- Web-based dashboard for uploads and monitoring
- Worker heartbeat mechanism for health monitoring

## Supported Transformations

- Grayscale - Convert to black and white
- Blur - Gaussian blur with adjustable kernel
- Edge Detection - Canny edge detection
- Sharpen - Detail enhancement
- Emboss - 3D relief texture
- Sepia - Vintage tone effect
- Invert - Negative color effect
- Cartoonify - Stylized cartoon look
- Vintage - Old photo effect with vignette
- Sketch - Pencil drawing simulation
- Brightness - HSV-based brightness adjustment
- Contrast - CLAHE local contrast enhancement
- Posterize - Color quantization

## Prerequisites

- Docker (for Kafka broker)
- Python 3.8 or higher
- Redis server

## Installation

Clone the repository and install Python dependencies:

```bash
pip install -r requirements.txt
```

## Setup and Running

### 1. Start Redis

Ensure Redis is running on localhost:6379 or set the REDIS_URL environment variable:

```bash
redis-server
```

### 2. Start Kafka Broker

Run the provided script to launch a Kafka broker in Docker:

```bash
chmod +x broker.sh
./broker.sh
```

This will start a Kafka broker on localhost:9092 and create the required topics.

**Custom Host and Port**

You can specify a custom advertised host and port:

```bash
./broker.sh <hostname> <port>
```

Examples:

```bash
# Start on localhost with custom port
./broker.sh localhost 9093

# Start on specific IP address
./broker.sh 192.168.1.100 9092

# Start on hostname
./broker.sh kafka.example.com 9092
```

The advertised host should be accessible from all workers and the master node. If running in a distributed environment, use the IP address or hostname that other nodes can reach.

### 3. Start Master Node

Run the master server:

```bash
python master.py
```

The dashboard will be available at http://localhost:5000

If using a custom Kafka configuration:

```bash
KAFKA_BOOTSTRAP=192.168.1.100:9092 python master.py
```

### 4. Start Worker Nodes

Launch one or more workers in separate terminals:

```bash
python worker1.py
```

```bash
python worker2.py
```

Additional workers can be started by setting the WORKER_ID environment variable:

```bash
WORKER_ID=worker-3 python worker1.py
```

For remote Kafka brokers:

```bash
KAFKA_BOOTSTRAP=192.168.1.100:9092 WORKER_ID=worker-3 python worker1.py
```

## Usage

1. Open the dashboard at http://localhost:5000
2. Upload an image using the file selector
3. Choose a transformation and adjust parameters if available
4. Set the tile size (256-2048 pixels, default 512)
5. Click "Process Image" to start the job
6. Monitor progress in real-time as workers process tiles
7. Download the result when processing is complete

## Configuration

Environment variables:

- `KAFKA_BOOTSTRAP` - Kafka broker address (default: localhost:9092)
- `REDIS_URL` - Redis connection URL (default: redis://localhost:6379/0)
- `WORKER_ID` - Unique identifier for worker nodes (default: worker-1 or worker-2)

Tile size limits:

- Minimum: 256 pixels
- Maximum: Image dimension or 2048 pixels, whichever is smaller
- Default: 512 pixels

## File Structure

```
.
├── broker.sh              # Kafka broker setup script
├── master.py              # Master node Flask application
├── worker1.py             # Worker node implementation
├── worker2.py             # Worker node implementation (identical to worker1)
├── requirements.txt       # Python dependencies
├── templates/
│   └── dashboard.html     # Web interface
├── static/
│   └── script.js          # Frontend JavaScript
└── jobs/                  # Auto-created directory for job data
```

## How It Works

1. **Image Upload** - User uploads an image through the web interface
2. **Tile Splitting** - Master divides the image into tiles based on the configured size
3. **Task Publishing** - Each tile is encoded and published to the Kafka "tasks" topic
4. **Worker Processing** - Workers consume tasks, apply transformations, and publish results
5. **Result Collection** - Master receives processed tiles via the "results" topic
6. **Reconstruction** - When all tiles are received, master reconstructs the final image
7. **Download** - User can view and download the processed result

## Performance Considerations

- Larger tile sizes reduce overhead but may limit parallelization
- Smaller tile sizes increase parallelization but add overhead
- Message size limit is 10MB per tile
- Workers commit offsets after successfully processing each tile
- Redis stores all job metadata and tile paths for reconstruction

## Monitoring

The dashboard provides real-time monitoring of:

- Kafka broker status
- Number of active workers
- Job processing status and progress
- Individual worker heartbeats and activity
- Tile completion count
