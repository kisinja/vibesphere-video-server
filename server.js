const dotenv = require("dotenv");
dotenv.config();

const { createServer } = require("http");
const { Server } = require("socket.io");

const server = createServer();

const io = new Server(server, {
    cors: {
        origin: process.env.ALLOWED_ORIGINS ? process.env.ALLOWED_ORIGINS.split(",") : [],
        methods: ["GET", "POST"],
    }
});

let waitingSocket = null;

io.on("connection", (socket) => {
    console.log("🔌 Connected: ", socket.id);

    socket.on("join_queue", () => {
        console.log("📥 join-queue:", socket.id);

        // Already waiting → ignore
        if (waitingSocket === socket.id) return;

        if (waitingSocket) {
            const peer = waitingSocket;
            waitingSocket = null;

            console.log("🤝 Matched:", peer, "<->", socket.id);

            // Tell FIRST user to initiate
            io.to(peer).emit("start_call", {
                peerId: socket.id,
                initiator: true,
            });

            // Tell SECOND user to wait
            socket.emit("start_call", {
                peerId: peer,
                initiator: false,
            });
        } else {
            waitingSocket = socket.id;
            console.log("⏳ Waiting:", socket.id);
        }
    });

    socket.on("signal", ({ to, data }) => {
        io.to(to).emit("signal", {
            from: socket.id,
            data,
        });
    });

    socket.on('skip', () => {
        console.log("⏭️ Skip:", socket.id);

        // Put user back in queue
        if (waitingSocket !== socket.id) {
            waitingSocket = socket.id;
        }
    });

    socket.on("disconnect", () => {
        console.log("❌ Disconnected:", socket.id);

        if (waitingSocket === socket.id) {
            waitingSocket = null;
        }

        // Notify peer if needed
        socket.broadcast.emit("user-left", socket.id);
    });
});

const PORT = process.env.PORT || 3001;

server.listen(PORT, () => {
    console.log(`🚀 Video socket server running on port ${PORT}`);
});