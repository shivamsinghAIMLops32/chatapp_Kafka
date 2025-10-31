# Chat Kafka Backend

Real-time chat application using Kafka, Socket.IO, and Express.

## 🚀 Quick Start

### Option 1: Automated Setup (Recommended)

```bash
# Install dependencies
bun install

# Setup and start everything (Windows)
scripts\setup.bat

# Then in a new terminal:
bun run dev
```

### Option 2: Manual Setup

```bash
# 1. Install dependencies
bun install

# 2. Start Kafka
bun run kafka:start

# 3. Wait 30 seconds for Kafka to initialize
timeout /t 30

# 4. Check Kafka status
bun run kafka:logs

# 5. Start the application
bun run dev
```

## 📋 Prerequisites

- **Bun** runtime installed
- **Docker Desktop** running
- **Windows 10/11** (for .bat scripts)

## 🔧 Available Scripts

### Application

- `bun run dev` - Start development server with auto-reload
- `bun run health` - Check application health status

### Kafka Management

- `bun run kafka:start` - Start Kafka container
- `bun run kafka:stop` - Stop Kafka container
- `bun run kafka:restart` - Restart Kafka (clean state)
- `bun run kafka:logs` - View Kafka logs
- `bun run kafka:status` - Check if Kafka is running

### Setup Scripts

- `scripts\setup.bat` - Complete setup automation (Windows)
- `scripts\check-kafka.bat` - Verify Kafka status (Windows)

## 🧪 Testing

### 1. Check Health

```bash
curl http://localhost:3000/api/health
```

Expected response:

```json
{
  "status": "healthy",
  "services": {
    "producer": { "connected": true, "connecting": false },
    "consumer": { "connected": true, "running": true }
  },
  "timestamp": "2025-10-31T..."
}
```

### 2. Send Test Message via HTTP

```bash
curl -X POST http://localhost:3000/api/send \
  -H "Content-Type: application/json" \
  -d "{\"groupId\":\"room-1\",\"sender\":\"user-123\",\"text\":\"Hello World\"}"
```

### 3. Test with Socket.IO Client

Create a test HTML file:

```html
<!DOCTYPE html>
<html>
  <head>
    <title>Chat Test</title>
    <script src="https://cdn.socket.io/4.5.4/socket.io.min.js"></script>
  </head>
  <body>
    <h1>Chat Test Client</h1>
    <div id="status">Connecting...</div>
    <div id="messages"></div>

    <input id="messageInput" type="text" placeholder="Type a message..." />
    <button onclick="sendMessage()">Send</button>

    <script>
      const socket = io("http://localhost:3000");
      const groupId = "room-1";
      const senderId = "user-" + Math.random().toString(36).substr(2, 9);

      socket.on("connect", () => {
        document.getElementById("status").textContent = "Connected!";
        socket.emit("joinGroup", groupId);
      });

      socket.on("newMessage", (data) => {
        const div = document.getElementById("messages");
        div.innerHTML += `<p><strong>${data.sender}:</strong> ${data.text}</p>`;
      });

      socket.on("systemMessage", (msg) => {
        const div = document.getElementById("messages");
        div.innerHTML += `<p><em>${msg}</em></p>`;
      });

      function sendMessage() {
        const input = document.getElementById("messageInput");
        const message = input.value;
        if (message) {
          socket.emit("sendMessage", {
            groupId: groupId,
            message: message,
            senderId: senderId,
          });
          input.value = "";
        }
      }
    </script>
  </body>
</html>
```

## 🐛 Troubleshooting

### Error: "Connection error" or "BrokerPool Closed connection"

**Cause**: Kafka is not running or not ready

**Solution**:

```bash
# 1. Check if Docker Desktop is running
docker ps

# 2. Restart Kafka
bun run kafka:restart

# 3. Wait 30 seconds
timeout /t 30

# 4. Check Kafka logs
bun run kafka:logs

# Look for: "Kafka Server started"

# 5. Verify port 9092
netstat -an | findstr "9092"

# 6. Try the application again
bun run dev
```

### Kafka container keeps restarting

```bash
# View detailed logs
docker logs broker -f

# Check for port conflicts
netstat -an | findstr "9092"

# If port 9092 is in use, kill the process or change Kafka port
```

### Application starts but health check fails

```bash
# Check health endpoint
curl http://localhost:3000/api/health

# If services show disconnected, check Kafka
docker logs broker --tail 100

# Restart both Kafka and application
bun run kafka:restart
# Wait 30 seconds
bun run dev
```

### "Cannot find module" errors

```bash
# Reinstall dependencies
rm -rf node_modules
bun install
```

## 📁 Project Structure
