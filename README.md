# V8 Observer: High-Performance Log Ingestion System

An experimental Node.js microservice designed to handle massive data streams (100k+ records) without saturating the Event Loop, featuring real-time monitoring of the V8 Runtime performance.

## System Architecture

The project addresses high-traffic data ingestion challenges by moving from naive data handling to an engineering approach based on:

- Stream Ingestion & Async Generators: Backpressure management to maintain a constant memory footprint (RAM) even under heavy load.
- Batch Processing: Optimized PostgreSQL writes by grouping logs into massive transactions to reduce I/O overhead.
- Real-time Monitoring: Native integration with Prometheus and Grafana to observe Garbage Collector behavior and Event Loop lag.

## Tech Stack

- Runtime: Node.js (V8 Engine optimization)
- Database: PostgreSQL 15 (with B-Tree indexing)
- Infrastructure: Docker & Docker Compose
- Observability: Prometheus + Grafana

## Key Findings and Solutions

- Event Loop Lag: Analyzed how heavy synchronous cycles block I/O and migrated the logic toward asynchronous pipelines.
- Memory Management: Monitored heap_used_bytes to visualize Garbage Collector "Mark-and-Sweep" cycles, optimizing object creation to prevent memory spikes.
- Database Performance: Implemented batching (5000 records at a time), reducing write times by 90% compared to single inserts.

## API Endpoints

- GET /stress: Starts a memory stress test.
- GET /stream-stress: Executes a stress test using asynchronous pipelines for data management.
- GET /db-stress: Simulates massive log ingestion into the PostgreSQL database using batching.
- GET /metrics: Exposes metrics in Prometheus format.

## Getting Started

1. Clone the repository.
2. Run the infrastructure using Docker Compose:
   ```bash
   docker-compose up -d
   ```
3. The server will be available at: http://localhost:3000
4. Metrics are available at: http://localhost:3000/metrics
