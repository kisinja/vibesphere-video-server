const { createServer } = require("http");
const { Server } = require("socket.io");

const server = createServer();

const io = new Server(server, {
    cors: {
        origin: "*", // tighten later
        methods: ["GET", "POST"],
    },
});

/**
 * 🔹 One waiting user at a time
 */
let waitingSocket = null;

/**
 * 🔹 Active matches: socketId -> peerSocketId
 */
const activeMatches = new Map();

/**
 * 🔹 Temporary in-memory user profiles: socketId -> profile
 */
const userProfiles = new Map();

io.on("connection", (socket) => {
    console.log("🔌 Connected:", socket.id);

    /**
     * 📥 Join queue
     */
    socket.on("join-queue", ({ profile }) => {
        console.log("📥 join-queue:", socket.id);

        if (!profile) {
            console.warn("⚠️ join-queue without profile:", socket.id);
            return;
        }

        // Store profile
        userProfiles.set(socket.id, profile);

        // If already matched, ignore
        if (activeMatches.has(socket.id)) return;

        // Match if someone is waiting
        if (waitingSocket && waitingSocket !== socket.id) {
            const peer = waitingSocket;
            waitingSocket = null;

            // Register match
            activeMatches.set(socket.id, peer);
            activeMatches.set(peer, socket.id);

            console.log("🤝 Matched:", peer, "<->", socket.id);

            const peerProfile = userProfiles.get(peer);
            const myProfile = userProfiles.get(socket.id);

            // First user initiates
            io.to(peer).emit("start-call", {
                peerId: socket.id,
                initiator: true,
                peerProfile: myProfile,
            });

            // Second user waits
            socket.emit("start-call", {
                peerId: peer,
                initiator: false,
                peerProfile: peerProfile,
            });
        } else {
            waitingSocket = socket.id;
            console.log("⏳ Waiting:", socket.id);
        }
    });

    /**
     * 🔄 WebRTC signaling relay
     */
    socket.on("signal", ({ to, data }) => {
        if (!io.sockets.sockets.has(to)) return;

        io.to(to).emit("signal", {
            from: socket.id,
            data,
        });
    });

    /**
     * ⏭️ Skip current match
     */
    socket.on("skip", () => {
        console.log("⏭️ Skip:", socket.id);

        const peer = activeMatches.get(socket.id);

        // End active match (if any)
        if (peer) {
            activeMatches.delete(peer);
            activeMatches.delete(socket.id);

            io.to(peer).emit("user-left");
        }

        // Clear waiting slot if it was this socket
        if (waitingSocket === socket.id) {
            waitingSocket = null;
        }

        // Rejoin queue cleanly
        waitingSocket = socket.id;
    });

    /**
     * ❌ Disconnect cleanup
     */
    socket.on("disconnect", () => {
        console.log("❌ Disconnected:", socket.id);

        const peer = activeMatches.get(socket.id);

        // End active match
        if (peer) {
            activeMatches.delete(peer);
            activeMatches.delete(socket.id);

            io.to(peer).emit("user-left");
        }

        // Clear waiting slot
        if (waitingSocket === socket.id) {
            waitingSocket = null;
        }

        // Remove profile
        userProfiles.delete(socket.id);
    });
});

const PORT = process.env.PORT || 3001;

server.listen(PORT, () => {
    console.log(`🚀 Video socket server running on port ${PORT}`);
});
