import express from "express";
import { Kafka } from "kafkajs";
import pkg from "pg";

const { Pool } = pkg;
const app = express();
app.use(express.json());

const db = new Pool({
  host: "localhost",
  user: "postgres",
  password: "x!",
  database: "postgres",
  port: 5432,
});

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "order-group" });
const producer = kafka.producer();

await db.query(`
CREATE TABLE IF NOT EXISTS orders(
  id SERIAL PRIMARY KEY,
  product_id INT NOT NULL,
  status TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT NOW()
);
`);

async function runService() {
  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({
    topics: ["product-events", "order-events"],
    fromBeginning: true,
  });

  console.log("📥 Order-Service dinliyor ve stok hatalarını takibe hazır...");

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());
      console.log(`📩 [${topic}] EVENT GELDİ:`, data);

      if (data.event === "PRODUCT_CREATED") {
        const productId = data.data.id;
        await db.query("INSERT INTO orders(product_id, status) VALUES($1,$2)", [
          productId,
          "CREATED",
        ]);

        await producer.send({
          topic: "order-events",
          messages: [
            {
              value: JSON.stringify({
                event: "ORDER_PLACED",
                data: { productId, quantity: 1 },
              }),
            },
          ],
        });
        console.log(
          `📤 Sipariş fırlatıldı, stok kontrolü bekleniyor... (ID: ${productId})`,
        );
      }

      if (data.event === "ORDER_FAILED") {
        const productId = data.data.productId;
        await db.query(
          "UPDATE orders SET status = $1 WHERE product_id = $2 AND status = $3",
          ["CANCELLED", productId, "CREATED"],
        );
        console.log(
          `⚠️ STOK YOK: Ürün ${productId} için sipariş İPTAL EDİLDİ.`,
        );
      }

      if (data.event === "PRODUCT_DELETED") {
        const productId = data.data.productId || data.data.id;
        await db.query("DELETE FROM orders WHERE product_id=$1", [productId]);
      }
    },
  });
}

runService().catch(console.error);

app.get("/orders", async (req, res) => {
  const r = await db.query("SELECT * FROM orders ORDER BY id DESC");
  res.json(r.rows);
});
app.post("/order/cancel", async (req, res) => {
  const { orderId, productId, quantity } = req.body;

  try {
  const result = await db.query(
  "UPDATE orders SET status = $1 WHERE id = $2 RETURNING *",
  ["CANCELLED", orderId]
);

    if (result.rowCount === 0) {
      return res.status(404).json({ error: "Sipariş bulunamadı" });
    }

    await producer.send({
      topic: "order-events",
      messages: [
        {
          value: JSON.stringify({
            event: "REPLENISH_STOCK",
            data: { productId, quantity },
          }),
        },
      ],
    });

    console.log(`♻️ Sipariş ${orderId} iptal edildi. Stok iade mesajı gönderildi.`);
    res.json({ message: "Sipariş iptal edildi, stok iadesi başlatıldı.", order: result.rows[0] });

  } catch (err) {
    console.error("İptal hatası:", err.message);
    res.status(500).json({ error: err.message });
  }
});

app.listen(3002, () => {
  console.log("🟢 Order Service 3002 aktif");
});
