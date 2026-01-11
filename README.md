# ComfyUI Proxy

A load-balancing proxy for ComfyUI implemented in Go.

## Features
- **Load Balancing**: Distribute requests across multiple ComfyUI instances.
- **Sticky Sessions**: Pins clients to specific backends using `client_id` (via Query, JSON Body, or Multipart Form).
- **WebSocket Support**: Full bidirectional proxying for real-time updates.
- **History Broadcast**: Polling all instances for job history when no sticky session is present.

## Usage
1. Copy `config.json.example` to `config.json` and update the backends.
2. Run: `go run main.go`
