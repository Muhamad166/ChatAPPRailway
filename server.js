import express from "express";
import http from "http";
import { WebSocketServer } from "ws";
import mongoose from "mongoose";
import multer from "multer";
import path from "path";
import fs from "fs";

const MONGO_URL = process.env.MONGO_URL || "mongodb://127.0.0.1:27017/chat_app";
const PORT = process.env.PORT || 3000;

await mongoose.connect(MONGO_URL);

// ====== نماذج MongoDB ======
const userSchema = new mongoose.Schema({
    name: String,
    last_active: { type: Date, default: Date.now }
});

const conversationSchema = new mongoose.Schema({
    users: [String], // [user1_id, user2_id]
    updated_at: { type: Date, default: Date.now }
});

const messageSchema = new mongoose.Schema({
    conversation_id: mongoose.Schema.Types.ObjectId,
    from: String,
    to: String,
    type: { type: String, enum: ["text", "voice"], default: "text" },
    text: String,
    audio_url: String,
    created_at: { type: Date, default: Date.now }
});

const User = mongoose.model("User", userSchema);
const Conversation = mongoose.model("Conversation", conversationSchema);
const Message = mongoose.model("Message", messageSchema);

// ====== Express + ملفات الصوت ======
const app = express();
app.use(express.json());

const uploadDir = path.join(process.cwd(), "uploads");
if (!fs.existsSync(uploadDir)) fs.mkdirSync(uploadDir);

const storage = multer.diskStorage({
    destination: (req, file, cb) => cb(null, uploadDir),
                                   filename: (req, file, cb) => {
                                       const name = Date.now() + "-" + Math.random().toString(36).slice(2) + path.extname(file.originalname || ".ogg");
                                       cb(null, name);
                                   }
});
const upload = multer({ storage });

app.use("/audio", express.static(uploadDir));

// رفع ملف صوت من Godot
app.post("/upload_audio", upload.single("audio"), (req, res) => {
    const url = `/audio/${req.file.filename}`;
    res.json({ url });
});

// جلب رسائل محادثة بين شخصين
app.get("/messages", async (req, res) => {
    const { user1, user2 } = req.query;
    if (!user1 || !user2) return res.status(400).json({ error: "user1 and user2 required" });

    let conv = await Conversation.findOne({ users: { $all: [user1, user2] } });
    if (!conv) return res.json([]);

    const msgs = await Message.find({ conversation_id: conv._id }).sort({ created_at: 1 });
    res.json(msgs);
});

// ====== WebSocket ======
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const clients = new Map(); // ws -> { user_id, name }

wss.on("connection", (ws) => {
    ws.on("message", async (msg) => {
        let data;
        try {
            data = JSON.parse(msg.toString());
        } catch {
            return;
        }

        switch (data.type) {
            case "join": {
                const name = data.name || "Guest";
                let user = await User.findOne({ name });
                if (!user) user = await User.create({ name });
                user.last_active = new Date();
                await user.save();

                clients.set(ws, { user_id: user._id.toString(), name: user.name });

                ws.send(JSON.stringify({ type: "welcome", id: user._id.toString(), name: user.name }));

                const allUsers = await User.find({});
                broadcastUsers();
                break;
            }

            case "message": {
                const client = clients.get(ws);
                if (!client) return;
                const from = client.user_id;
                const to = data.to;
                const text = data.text || "";

                let conv = await Conversation.findOne({ users: { $all: [from, to] } });
                if (!conv) conv = await Conversation.create({ users: [from, to] });

                const msgDoc = await Message.create({
                    conversation_id: conv._id,
                    from,
                    to,
                    type: "text",
                    text
                });

                conv.updated_at = new Date();
                await conv.save();

                sendToUser(from, {
                    type: "message",
                    from,
                    from_name: client.name,
                    to,
                    text
                });
                sendToUser(to, {
                    type: "message",
                    from,
                    from_name: client.name,
                    to,
                    text
                });
                break;
            }

            case "voice": {
                const client = clients.get(ws);
                if (!client) return;
                const from = client.user_id;
                const to = data.to;
                const audio_url = data.audio_url; // Godot يرسل رابط ملف الصوت بعد الرفع

                let conv = await Conversation.findOne({ users: { $all: [from, to] } });
                if (!conv) conv = await Conversation.create({ users: [from, to] });

                await Message.create({
                    conversation_id: conv._id,
                    from,
                    to,
                    type: "voice",
                    audio_url
                });

                conv.updated_at = new Date();
                await conv.save();

                sendToUser(from, {
                    type: "voice",
                    from,
                    from_name: client.name,
                    to,
                    audio_url
                });
                sendToUser(to, {
                    type: "voice",
                    from,
                    from_name: client.name,
                    to,
                    audio_url
                });
                break;
            }
        }
    });

    ws.on("close", () => {
        clients.delete(ws);
    });
});

async function broadcastUsers() {
    const allUsers = await User.find({});
    const payload = JSON.stringify({
        type: "users",
        users: allUsers.map((u) => ({ id: u._id.toString(), name: u.name }))
    });
    for (const ws of clients.keys()) {
        ws.send(payload);
    }
}

function sendToUser(user_id, obj) {
    const msg = JSON.stringify(obj);
    for (const [ws, info] of clients.entries()) {
        if (info.user_id === user_id) {
            ws.send(msg);
        }
    }
}

// حذف المستخدمين والرسائل الأقدم من أسبوع (تربطها بـ Cron Job خارجي)
export async function cleanupOldData() {
    const weekAgo = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000);
    const oldUsers = await User.find({ last_active: { $lt: weekAgo } });
    for (const u of oldUsers) {
        const convs = await Conversation.find({ users: u._id.toString() });
        const convIds = convs.map((c) => c._id);
        await Message.deleteMany({ conversation_id: { $in: convIds } });
        await Conversation.deleteMany({ _id: { $in: convIds } });
        await User.deleteOne({ _id: u._id });
    }
}

server.listen(PORT, () => {
    console.log("Server listening on", PORT);
});
