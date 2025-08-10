# WebRTC Conference with HLS Streaming

A real-time video streaming platform built with WebRTC and MediaSoup, featuring a Next.js frontend and Node.js backend with HLS streaming capabilities.

## Overview

This platform enables real-time video conferencing and streaming using cutting-edge WebRTC technology. It features a modern Next.js frontend and a robust Node.js backend with MediaSoup for WebRTC signaling and routing.

## Key Features

- **Real-time Video Streaming**: Low-latency, high-quality video streaming using WebRTC
- **MediaSoup Integration**: (SFU) for efficient multi-party video calls
- **HLS Support**: HTTP Live Streaming for broader device compatibility
- **Dual Streaming Modes**:
  - **Stream Mode**: Broadcast your camera/microphone to others
  - **Watch Mode**: View streams from other participants
- **Socket.io Communication**: Real-time bidirectional event-based communication
- **TypeScript Support**: Full TypeScript support for a better development experience

## Getting Started

### Prerequisites

- Node.js
- Web browser with WebRTC support (Chrome, Firefox, Safari, Edge)

### Running the Backend Server

```bash
npm install
npm start
```
The backend will be available at http://localhost:4000 with the following pages:

### Running the Frontend

```bash
npm install
npm run dev
```

The frontend will be available at http://localhost:3000 with the following pages:
- Main Page: http://localhost:3000
- Stream Page: http://localhost:3000/stream
- Watch Page: http://localhost:3000/watch

## How to Use

### For Streamers:
1. Navigate to the **Stream** page
2. Enter your username
3. Allow camera/microphone permissions
4. Click "Start Streaming" to begin broadcasting
5. Share your stream with viewers

### For Viewers:
1. Navigate to the **Watch** page
2. Browse available live streams