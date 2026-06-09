const express = require("express");
const http = require("http");
const socketIo = require("socket.io");
const mysql = require("mysql"); // Use mysql2 instead of mysql
const path = require("path");
const dotenv = require("dotenv");
const admin = require('firebase-admin');

dotenv.config({ path: path.resolve(__dirname, "../.env") });

// Initialize Firebase Admin SDK
const serviceAccount = require(path.resolve(__dirname, '../storage/app/firebase_credentials.json'));

admin.initializeApp({
  credential: admin.credential.cert(serviceAccount)
});


// Create a new express application
const app = express();
const server = http.createServer(app);
const io = socketIo(server);

// MySQL connection pool
const db = mysql.createPool({
    host: process.env.DB_HOST,
    user: process.env.DB_USERNAME,
    password: process.env.DB_PASSWORD,
    database: process.env.DB_DATABASE,
});

// Log connection pool status
db.getConnection((err, connection) => {
    if (err) {
        console.error("Database connection error:", err);
        return;
    }
    console.log("Connected to MySQL database");
    connection.release(); // Release the connection back to the pool
});

io.on("connection", (socket) => {
    console.log("A user connected:", socket.id);

    socket.on("disconnect", () => {
        console.log("User disconnected:", socket.id);
    });

    socket.on("send_message", (data) => {
        const { senderId, receiverId, message } = data;

        // Insert message into MySQL
        const query =
            "INSERT INTO chats (sender_id, receiver_id, message, created_at, updated_at) VALUES (?, ?, ?, NOW(), NOW())";
        db.query(query, [senderId, receiverId, message], (err, result) => {
            if (err) {
                console.error("Failed to insert message:", err);
                return;
            }
            console.log("Message inserted:", result.insertId);

            // Emit the message to the receiver
            io.to(receiverId).emit("receive_message", {
                senderId,
                message,
                timestamp: new Date(),
            });

               // Send push notification to the receiver
               const messagePayload = {
                notification: {
                    title: 'New Message',
                    body: message,
                },
                token: receiverToken
            };

            admin.messaging().send(messagePayload)
                .then((response) => {
                    console.log('Successfully sent message:', response);
                })
                .catch((error) => {
                    console.error('Error sending message:', error);
                });
          });
    });

    socket.on("fetch_message", (data) => {
        const { senderId, receiverId } = data;

        // Fetch messages from MySQL
        const query =
            "SELECT * FROM chats WHERE (sender_id = ? AND receiver_id = ?) OR (sender_id = ? AND receiver_id = ?)";
        db.query(
            query,
            [senderId, receiverId, receiverId, senderId],
            (err, results) => {
                if (err) {
                    console.error("Failed to fetch chat messages:", err);
                    return;
                }
                console.log("Fetched messages:", results);

                // Emit the fetched messages to the sender
                io.to(senderId).emit("fetchChatMessage", {
                    messages: results,
                });

                // Mark messages as read
            const updateQuery = 'UPDATE chats SET is_read = TRUE WHERE receiver_id = ? AND sender_id = ? AND is_read = FALSE';
            db.query(updateQuery, [senderId, receiverId], (err, updateResult) => {
                if (err) {
                    console.error('Failed to update messages as read:', err);
                } else {
                    console.log('Messages marked as read:', updateResult.affectedRows);
                }
            });

            }
        );
    });
    socket.on("fetch_notification", (data) => {
        const { userId } = data;
        // Fetch the count of messages from MySQL
        const query = "SELECT COUNT(id) AS messageCount FROM notifications WHERE user_id = ?";
        db.query(query, [userId], (err, results) => {
            if (err) {
                console.error("Failed to fetch notification:", err);
                return;
            }
            const messageCount = results[0].messageCount;
            console.log("Fetched messages count:", messageCount);
            // Emit the fetched message count to the sender
            io.to(userId).emit("getNotification", {
                messageCount: messageCount,
            });
        });
    });

    socket.on("join", (userId) => {
        socket.join(userId);
        console.log("User joined room:", userId);
    });
});

server.listen(3002, () => {
    console.log("Server is listening on port 3002");
});
