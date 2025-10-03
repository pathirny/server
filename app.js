import express from "express";
import { EventHubConsumerClient } from "@azure/event-hubs";

import { createClient } from '@supabase/supabase-js'
const supabaseUrl = process.env.SUPABASE_URL
const supabaseKey = process.env.SUPABASE_KEY
const supabase = createClient(supabaseUrl, supabaseKey)

const app = express();
const PORT = process.env.PORT || 3000;

const connectionString = process.env.CONNECTION_STRING;

// Store connected SSE clients
const clients = new Set();

// Create ONE Event Hub consumer that runs continuously
const consumerGroup = "$Default";
const client = new EventHubConsumerClient(consumerGroup, connectionString);

console.log("🔌 Starting Event Hub consumer...");

const subscription = client.subscribe(
  {
    processEvents: async (events, context) => {
      console.log(`📦 Received ${events.length} events from partition ${context.partitionId}`);
      
      for (const event of events) {
        const telemetryData = {
          deviceId: event.systemProperties?.["iothub-connection-device-id"],
          timestamp: event.enqueuedTimeUtc,
          data: event.body,
        };

        const { data, error } = await supabase
            .from('device_data')
            .insert([
                { device_id: telemetryData.deviceId, timestamp: telemetryData.timestamp },
                ])
            .select()
        if(data){
            console.log("DATA FOR SUPABASE: ", data)
        } else{
            console.log("ERROR: ", error)
        }

        console.log("📥 TELEMETRY RECEIVED:", telemetryData);
        console.log("deviceId: ", telemetryData.deviceId)
        console.log("timestamp: ", telemetryData.timestamp)
        console.log("Data1: ", telemetryData.data.values)

        // Broadcast to ALL connected clients
        const message = `data: ${JSON.stringify(telemetryData)}\n\n`;
        clients.forEach(clientRes => {
          try {
            clientRes.write(message);
          } catch (err) {
            console.error("Failed to send to client:", err);
            clients.delete(clientRes);
          }
        });
      }
    },
    processError: async (err, context) => {
      console.error("❌ Event Hub error:", err);
    },
  },
  {
    startPosition: { enqueuedOn: new Date() }
  }
);

console.log("✅ Event Hub consumer started!");

// SSE endpoint - just adds clients to the set
app.get("/", (req, res) => {
  console.log(`✅ Client connected (${clients.size + 1} total)`);

  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("Access-Control-Allow-Origin", "*");

  // Add this client to the broadcast list
  clients.add(res);

  // Remove client on disconnect
  req.on("close", () => {
    clients.delete(res);
    console.log(`❌ Client disconnected (${clients.size} remaining)`);
  });
});

app.listen(PORT, () => {
  console.log(`🚀 Server listening on http://localhost:${PORT}`);
});

// Graceful shutdown
process.on("SIGINT", async () => {
  console.log("\n🛑 Shutting down...");
  await subscription.close();
  await client.close();
  process.exit(0);
});

