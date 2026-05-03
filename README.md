# Live Location Tracker (Kafka + Socket.IO)

A real-time live location tracking system where users can share their current location and see other users moving on a map. Built using Node.js, Express, Socket.IO, and Apache Kafka.

## Features
- Real-time location sharing via WebSockets.
- Event-driven architecture utilizing Kafka for high throughput.
- Premium glassmorphism UI with custom SVG map pins.
- Smart deduplication and invalid data filtering.
- Automatic disconnection handling and marker cleanup.

## Technologies Used
- **Backend:** Node.js, Express, Socket.IO, KafkaJS
- **Frontend:** HTML/CSS/Vanilla JS, Leaflet.js
- **Infrastructure:** Docker (Local Kafka) or Upstash (Cloud Managed Kafka)

## Local Development

1. **Install Dependencies**
   ```bash
   pnpm install
   ```

2. **Start Local Kafka Cluster**
   Ensure Docker is running, then spin up the broker:
   ```bash
   docker compose up -d
   ```

3. **Initialize Kafka Topics**
   ```bash
   npm run setup:kafka
   ```

4. **Run the Database Processor Worker**
   (Simulates consuming events to write location history to a database)
   ```bash
   npm run start:worker
   ```

5. **Start the Main Server**
   ```bash
   npm start
   ```

The application will be running at [http://localhost:8000](http://localhost:8000).
