const express = require("express");
const router = express.Router();
const Slot = require("../models/Slots");
const Receipt = require("../models/Receipts");

// รอ ack สำหรับแต่ละ gateId
const pendingAcks = {}; // key: gateId, value: { resolve, timeout }

module.exports = (mqttClient) => {
  // Subscribe topic ack แบบ wildcard เพื่อจับทุก gate
  mqttClient.subscribe("gate/ack/#", (err) => {
    if (err) console.error("Failed to subscribe gate/ack/#:", err);
  });

  mqttClient.on("message", (topic, payload) => {
    const msg = payload.toString().trim();
    console.log(`📩 MQTT [${topic}]: ${msg}`);

    // topic = "gate/ack/gate4" → gateId = gate4
    if (topic.startsWith("gate/ack/")) {
      const gateId = topic.split("/")[2];

      if (pendingAcks[gateId]) {
        pendingAcks[gateId].resolve(msg);
        clearTimeout(pendingAcks[gateId].timeout);
        delete pendingAcks[gateId];
        console.log(`✅ ACK resolved for gate ${gateId}`);
      }
    }
  });

  // POST /gate/mqtt : ส่ง command OPEN/CLOSE ตาม gateId
  router.post("/", async (req, res) => {
    const { command, gateId } = req.body;
    if (!command || !gateId) return res.status(400).json({ error: "Missing command or gateId" });

    try {
      mqttClient.publish(`gate/cmd/${gateId}`, command.toUpperCase());
      console.log(`📤 Sent command ${command} to gate ${gateId}`);

      const ackPromise = new Promise((resolve, reject) => {
        const timeout = setTimeout(() => {
          delete pendingAcks[gateId];
          reject(new Error(`Timeout waiting for ESP32 ACK of gate ${gateId}`));
        }, 10000);

        pendingAcks[gateId] = { resolve, timeout };
      });

      const ack = await ackPromise;
      return res.json({ success: true, ack });
    } catch (err) {
      console.error(err);
      return res.status(500).json({ error: err.message || "Failed to send command" });
    }
  });

  // POST /gate/stop/:slotId -> ปิดไม้กั้นเฉพาะ slot
  router.post("/stop/:slotId", async (req, res) => {
    const { slotId } = req.params;

    try {
      const slot = await Slot.findById(slotId);
      if (!slot) return res.status(404).json({ error: "Slot not found" });
      if (!slot.renter) return res.status(400).json({ error: "Slot is not rented" });

      // คำนวณเวลา / สร้าง receipt
      const stoppedAt = new Date();
      const rentedAt = slot.rentedAt;
      const diffMs = stoppedAt.getTime() - rentedAt.getTime();
      const minutes = Math.floor(diffMs / 1000 / 60);

      const receipt = new Receipt({
        username: slot.renter,
        slot: slot.name,
        rentedAt,
        stoppedAt,
        minutes,
        cost: minutes,
      });
      await receipt.save();

      // Update slot
      slot.available = true;
      slot.renter = null;
      slot.rentedAt = null;
      await slot.save();

      // ปิดไม้กั้นตาม gateId
      const gateId = slot.gateId;
      mqttClient.publish(`gate/cmd/${gateId}`, "CLOSE");
      console.log(`📤 Sent CLOSE command to gate ${gateId}`);

      return res.json({ success: true, message: "Rent stopped and gate closed", receipt });
    } catch (err) {
      console.error(err);
      return res.status(500).json({ error: "Failed to stop rent" });
    }
  });

  // GET /gate/status/:gateId -> คืนสถานะปัจจุบันของไม้กั้น
router.get("/status/:gateId", async (req, res) => {
  const { gateId } = req.params;

  try {
    // หา slot ที่ใช้ gateId นี้
    const slot = await Slot.findOne({ gateId: gateId, renter: { $ne: null } });
    if (!slot) {
      return res.json({ status: "CLOSED" }); // ไม่มีใครใช้ → ปิด
    } else {
      return res.json({ status: "OPENED" }); // มี slot กำลังถูกใช้ → เปิด
    }
  } catch (err) {
    console.error(err);
    return res.status(500).json({ status: "UNKNOWN" });
  }
});

  return router;
};
