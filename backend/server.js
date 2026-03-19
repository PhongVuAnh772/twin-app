import { WebSocketServer } from "ws";
import Redis from "ioredis";
import { createClient } from "@supabase/supabase-js";

// ==============================
// CONFIG
// ==============================

const PORT = 8080;

const redis = new Redis("redis://127.0.0.1:6379");

const supabase = createClient(
    "https://YOUR_PROJECT.supabase.co",
    "YOUR_SERVICE_ROLE_KEY"
);

// ==============================
// MEMORY STORE
// ==============================

const clients = new Map();
const locationQueue = [];

// ==============================
// WEBSOCKET SERVER
// ==============================

const wss = new WebSocketServer({ port: PORT });

console.log("WebSocket running on port", PORT);

wss.on("connection", (ws) => {

    let userId = null;

    ws.on("message", async (message) => {

        try {

            const data = JSON.parse(message);

            // ==========================
            // AUTH
            // ==========================

            if (data.type === "auth") {

                userId = data.userId;

                clients.set(userId, ws);

                await redis.set(
                    `online:${userId}`,
                    "1",
                    "EX",
                    120
                );

                console.log("User connected:", userId);

            }

            // ==========================
            // LOCATION UPDATE
            // ==========================

            if (data.type === "location") {

                if (!userId) return;

                await updateLocation(userId, data);

            }

            // ==========================
            // GET FRIEND LOCATIONS
            // ==========================

            if (data.type === "getFriends") {

                const locations = await getFriendLocations(userId);

                ws.send(JSON.stringify({
                    type: "friends_location",
                    locations
                }));

            }

        } catch (e) {
            console.error("message error", e);
        }

    });

    ws.on("close", () => {

        if (userId) {

            clients.delete(userId);

            redis.del(`online:${userId}`);

            console.log("User disconnected:", userId);

        }

    });

});

// ==============================
// UPDATE LOCATION
// ==============================

async function updateLocation(userId, data) {

    const location = {
        lat: data.lat,
        lng: data.lng,
        mode: data.mode,
        ts: Date.now()
    };

    // Save realtime location in Redis
    await redis.set(
        `location:${userId}`,
        JSON.stringify(location),
        "EX",
        120
    );

    // Queue DB save
    locationQueue.push({
        userId,
        lat: data.lat,
        lng: data.lng,
        mode: data.mode
    });

    // Broadcast to friends
    const friends = await getFriends(userId);

    for (const friendId of friends) {

        const socket = clients.get(friendId);

        if (socket) {

            socket.send(JSON.stringify({
                type: "friend_location",
                userId,
                location
            }));

        }

    }

}

// ==============================
// GET FRIEND LIST
// ==============================

async function getFriends(userId) {

    const cache = await redis.get(`friends:${userId}`);

    if (cache) {
        return JSON.parse(cache);
    }

    const { data, error } = await supabase
        .from("relationships")
        .select("user1_id,user2_id")
        .or(`user1_id.eq.${userId},user2_id.eq.${userId}`)
        .eq("status", "accepted");

    if (error) {
        console.error(error);
        return [];
    }

    const friends = data.map((r) =>
        r.user1_id === userId ? r.user2_id : r.user1_id
    );

    await redis.set(
        `friends:${userId}`,
        JSON.stringify(friends),
        "EX",
        3600
    );

    return friends;

}

// ==============================
// GET FRIEND LOCATIONS
// ==============================

async function getFriendLocations(userId) {

    const friends = await getFriends(userId);

    const locations = [];

    for (const friendId of friends) {

        const loc = await redis.get(`location:${friendId}`);

        if (loc) {

            locations.push({
                userId: friendId,
                location: JSON.parse(loc)
            });

        }

    }

    return locations;

}

// ==============================
// BATCH SAVE TO SUPABASE
// ==============================

setInterval(async () => {

    if (locationQueue.length === 0) return;

    const batch = locationQueue.splice(0, 100);

    const rows = batch.map((l) => ({
        user_id: l.userId,
        lat: l.lat,
        lng: l.lng,
        mode: l.mode,
        last_updated: new Date()
    }));

    const { error } = await supabase
        .from("user_locations")
        .upsert(rows, {
            onConflict: "user_id"
        });

    if (error) {
        console.error("Supabase save error:", error);
    }

}, 5000);

// ==============================
// CLEAN OFFLINE USERS
// ==============================

setInterval(async () => {

    const keys = await redis.keys("online:*");

    for (const key of keys) {

        const userId = key.split(":")[1];

        const exists = clients.has(userId);

        if (!exists) {
            await redis.del(key);
        }

    }

}, 60000);