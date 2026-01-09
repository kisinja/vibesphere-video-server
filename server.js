const { createServer } = require("http");
const { Server } = require("socket.io");

const server = createServer();

const io = new Server(server, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"],
    },
});

// One waiting user at a time
let waitingSocket = null;

// Active matches: socketId -> peerId
const activeMatches = new Map();

io.on("connection", (socket) => {
    console.log("🔌 Connected:", socket.id);

    socket.on("join-queue", () => {
        console.log("📥 join-queue:", socket.id);

        // If user is already in a match, ignore
        if (activeMatches.has(socket.id)) return;

        if (waitingSocket && waitingSocket !== socket.id) {
            const peer = waitingSocket;
            waitingSocket = null;

            // Register match
            activeMatches.set(socket.id, peer);
            activeMatches.set(peer, socket.id);

            console.log("🤝 Matched:", peer, "<->", socket.id);

            // First user initiates
            io.to(peer).emit("start-call", {
                peerId: socket.id,
                initiator: true,
            });

            // Second user waits
            socket.emit("start-call", {
                peerId: peer,
                initiator: false,
            });
        } else {
            waitingSocket = socket.id;
            console.log("⏳ Waiting:", socket.id);
        }
    });

    socket.on("signal", ({ to, data }) => {
        if (!io.sockets.sockets.has(to)) return;

        io.to(to).emit("signal", {
            from: socket.id,
            data,
        });
    });

    socket.on("skip", () => {
        console.log("⏭️ Skip:", socket.id);

        const peer = activeMatches.get(socket.id);

        // End current match
        if (peer) {
            activeMatches.delete(peer);
            activeMatches.delete(socket.id);

            io.to(peer).emit("user-left");
        }

        // Rejoin queue cleanly
        if (waitingSocket === socket.id) {
            waitingSocket = null;
        }

        waitingSocket = socket.id;
    });

    socket.on("disconnect", () => {
        console.log("❌ Disconnected:", socket.id);

        const peer = activeMatches.get(socket.id);

        if (peer) {
            activeMatches.delete(peer);
            activeMatches.delete(socket.id);

            io.to(peer).emit("user-left");
        }

        if (waitingSocket === socket.id) {
            waitingSocket = null;
        }
    });
});

const PORT = process.env.PORT || 3001;

server.listen(PORT, () => {
    console.log(`🚀 Video socket server running on port ${PORT}`);
});
