import type { Socket, Server } from "socket.io";
import { sendMessage } from "../kafka/producer";

export default function socketHandler(io: Server) {
  io.on("connection", (socket: Socket) => {
    console.log(`[Socket.IO] ✓ Client connected: ${socket.id}`);

    socket.on("joinGroup", (groupId: string) => {
      socket.join(groupId);
      console.log(`[Socket.IO] ${socket.id} joined group: ${groupId}`);
      socket
        .to(groupId)
        .emit("systemMessage", `User ${socket.id} has joined the group.`);
    });

    socket.on("leaveGroup", (groupId: string) => {
      socket.leave(groupId);
      console.log(`[Socket.IO] ${socket.id} left group: ${groupId}`);
      socket
        .to(groupId)
        .emit("systemMessage", `User ${socket.id} has left the group.`);
    });

    socket.on(
      "sendMessage",
      async (data: { groupId: string; message: string; senderId: string }) => {
        try {
          const { groupId, message, senderId } = data;
          console.log(
            `[Socket.IO] Message from ${senderId} to ${groupId}: ${message}`
          );

          await sendMessage("chat-messages", {
            groupId,
            sender: senderId,
            text: message,
          });
        } catch (error) {
          console.error("[Socket.IO] Error sending message:", error);
          socket.emit("error", {
            message: "Failed to send message",
            error: error instanceof Error ? error.message : "Unknown error",
          });
        }
      }
    );

    socket.on("disconnect", () => {
      console.log(`[Socket.IO] ✗ Client disconnected: ${socket.id}`);
    });

    socket.on("error", (error) => {
      console.error(`[Socket.IO] Socket error for ${socket.id}:`, error);
    });
  });
}
