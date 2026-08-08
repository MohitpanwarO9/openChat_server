const express = require("express");
const cors = require("cors");
const http = require("http");
const { Server } = require("socket.io");

const PORT = process.env.PORT || 4000;
// Comma-separated list of allowed frontend origins, e.g. "https://my-app.vercel.app"
const ALLOWED_ORIGINS = process.env.CLIENT_ORIGIN
  ? process.env.CLIENT_ORIGIN.split(",").map((o) => o.trim())
  : "*";

const app = express();
app.use(cors({ origin: ALLOWED_ORIGINS }));
app.get("/", (_req, res) => {
  res.send("Signal server is running.");
});
app.get("/health", (_req, res) => {
  res.json({ status: "ok", online: io.engine.clientsCount });
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: ALLOWED_ORIGINS, methods: ["GET", "POST"] },
});

// FIFO queue of socket ids waiting for a stranger
let waitingQueue = [];
// socketId -> partnerSocketId, for currently paired users
const partners = new Map();

function removeFromQueue(socketId) {
  waitingQueue = waitingQueue.filter((id) => id !== socketId);
}

function broadcastOnlineCount() {
  io.emit("online-count", io.engine.clientsCount);
}

function disconnectPair(socketId, { notifyPartner = true } = {}) {
  const partnerId = partners.get(socketId);
  if (!partnerId) return;

  partners.delete(socketId);
  partners.delete(partnerId);

  if (notifyPartner) {
    const partnerSocket = io.sockets.sockets.get(partnerId);
    if (partnerSocket) {
      partnerSocket.emit("partner-left");
    }
  }
}

io.on("connection", (socket) => {
  broadcastOnlineCount();

  socket.on("find", () => {
    // Already paired or already waiting: ignore duplicate requests
    if (partners.has(socket.id) || waitingQueue.includes(socket.id)) return;

    if (waitingQueue.length > 0) {
      const partnerId = waitingQueue.shift();
      const partnerSocket = io.sockets.sockets.get(partnerId);

      // Guard against stale/disconnected sockets sitting in the queue
      if (!partnerSocket) {
        socket.emit("find"); // retry pairing for this socket
        waitingQueue.push(socket.id);
        return;
      }

      partners.set(socket.id, partnerId);
      partners.set(partnerId, socket.id);

      socket.emit("matched");
      partnerSocket.emit("matched");
    } else {
      waitingQueue.push(socket.id);
    }
  });

  socket.on("message", (text) => {
    const partnerId = partners.get(socket.id);
    if (!partnerId || typeof text !== "string") return;
    const trimmed = text.slice(0, 2000); // basic length guard
    io.to(partnerId).emit("message", trimmed);
  });

  socket.on("typing", (isTyping) => {
    const partnerId = partners.get(socket.id);
    if (!partnerId) return;
    io.to(partnerId).emit("typing", Boolean(isTyping));
  });

  socket.on("skip", () => {
    disconnectPair(socket.id);
    removeFromQueue(socket.id);
  });

  socket.on("leave", () => {
    disconnectPair(socket.id);
    removeFromQueue(socket.id);
  });

  socket.on("disconnect", () => {
    disconnectPair(socket.id);
    removeFromQueue(socket.id);
    broadcastOnlineCount();
  });
});

server.listen(PORT, () => {
  console.log(`Signal server listening on port ${PORT}`);
});
