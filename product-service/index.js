import express from 'express';
import pkg from 'pg';
import { Kafka } from 'kafkajs';

const { Pool } = pkg;
const app = express();
app.use(express.json());

// ---------- DB BAĞLANTISI ----------
const db = new Pool({
  host: 'localhost',
  user: 'postgres',
  password: 'Karabuk1471!',
  database: 'postgres',
  port: 5432
});

let lastOrder = null;

// ---------- KAFKA AYARLARI ----------
const kafka = new Kafka({
  clientId: 'product-service',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'product-group' });

// ---------- DB ŞEMA HAZIRLIĞI ----------
async function initDB() {
  const client = await db.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS categories(id SERIAL PRIMARY KEY, name TEXT UNIQUE);
      CREATE TABLE IF NOT EXISTS products(id SERIAL PRIMARY KEY, name TEXT, category_id INT REFERENCES categories(id));
      CREATE TABLE IF NOT EXISTS stocks(id SERIAL PRIMARY KEY, product_id INT UNIQUE REFERENCES products(id), quantity INT CHECK (quantity >= 0));
    `);
  } finally {
    client.release();
  }
}

// ---------- YARDIMCI: KAFKA'YA MESAJ GÖNDER ----------
async function emitEvent(topic, event, data) {
  try {
    await producer.send({
      topic,
      messages: [{ value: JSON.stringify({ event, data }) }]
    });
  } catch (err) {
    console.error(`❌ Kafka Gönderim Hatası (${event}):`, err.message);
  }
}

// ---------- KAFKA CONSUMER (Düzeltilen Ana Mantık) ----------
async function runConsumer() {
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: 'order-events', fromBeginning: true });

  console.log('👂 Product-Service dinlemede...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const payload = JSON.parse(message.value.toString());
      const { productId, quantity, orderId } = payload.data || {};
      
      const client = await db.connect();

      try {
        await client.query('BEGIN');

        // --- SENARYO 1: SİPARİŞ GELDİ ---
        if (payload.event === 'ORDER_PLACED') {
          const updateRes = await client.query(
            `UPDATE stocks SET quantity = quantity - $1 
            WHERE product_id = $2 AND quantity >= $1 
            RETURNING quantity`,
            [quantity, productId]
          );

          if (updateRes.rowCount > 0) {
            const newQuantity = updateRes.rows[0].quantity;
            console.log(`✅ Stok düşüldü. Yeni Kalan: ${newQuantity}`);
            lastOrder = { productId, quantity, orderId }; 
            
          } else {
            console.log(`❌ STOK YETERSİZ! Ürün: ${productId}`);
            await emitEvent('order-events', 'ORDER_FAILED', { productId, orderId, reason: 'OUT_OF_STOCK' });
          }
        }
        // --- SENARYO 2: STOK İADE ---
        else if (payload.event === 'REPLENISH_STOCK') {
          const updateRes = await client.query(
            'UPDATE stocks SET quantity = quantity + $1 WHERE product_id = $2 RETURNING quantity',
            [quantity, productId]
          );
          if (updateRes.rows[0]) {
            console.log(`♻️ Stok iade edildi. Yeni: ${updateRes.rows[0].quantity}`);
            await emitEvent('product-events', 'STOCK_UPDATED', { productId, newQuantity: updateRes.rows[0].quantity });
          }
        }
        // --- SENARYO 3: YENİ ÜRÜN ---
        else if (payload.event === 'CREATE_PRODUCT') {
          const { name, category_id, stock } = payload.data;
          const productRes = await client.query(
            'INSERT INTO products(name, category_id) VALUES($1, $2) RETURNING id, name',
            [name, category_id]
          );
          const newProduct = productRes.rows[0];
          await client.query('INSERT INTO stocks(product_id, quantity) VALUES($1, $2)', [newProduct.id, stock]);
          
          await emitEvent('product-events', 'PRODUCT_CREATED', { ...newProduct, stock });
        }

        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK');
        console.error("❌ Mesaj işleme hatası:", err.message);
      } finally {
        client.release();
      }
    }
  });
}

// ---------- EXPRESS API ----------
(async () => {
  try {
    await initDB();
    await runConsumer();

    // Ürün Oluşturma API
    app.post('/product/create', async (req, res) => {
      const { name, category_id, stock } = req.body;
      const client = await db.connect();
      try {
        await client.query('BEGIN');
        const product = await client.query(
          'INSERT INTO products(name, category_id) VALUES($1,$2) RETURNING *',
          [name, category_id]
        );
        const productId = product.rows[0].id;
        await client.query('INSERT INTO stocks(product_id, quantity) VALUES($1,$2)', [productId, stock]);
        
        await emitEvent('product-events', 'PRODUCT_CREATED', { ...product.rows[0], stock });
        await client.query('COMMIT');
        res.json(product.rows[0]);
      } catch (err) {
        await client.query('ROLLBACK');
        res.status(500).json({ error: err.message });
      } finally {
        client.release();
      }
    });

    // Stok Görüntüleme API
    app.get('/stock/:productId', async (req, res) => {
      try {
        const r = await db.query('SELECT quantity FROM stocks WHERE product_id = $1', [req.params.productId]);
        res.json(r.rows[0] || { error: "Stok bulunamadı" });
      } catch (err) {
        res.status(500).json({ error: err.message });
      }
    });

    // TEST İÇİN: Replenish (İade) Tetikleyici
    app.post('/test/replenish', async (req, res) => {
  if (!lastOrder) {
    return res.status(404).json({ message: "İade edilecek son bir sipariş bulunamadı!" });
  }

  const { productId, quantity } = lastOrder;
  const client = await db.connect();

  try {
    // 1. Kafka'ya iade mesajını fırlat (Consumer bunu yakalayıp DB'yi güncelleyecek)
    await emitEvent('order-events', 'REPLENISH_STOCK', { productId, quantity });

    // 2. GÜNCEL STOK BİLGİSİNİ ALMAK İÇİN SORGULA
    // Not: Kafka asenkron olduğu için DB henüz güncellenmemiş olabilir, 
    // bu sorgu mevcut (iade öncesi) stoğu getirir.
    const currentStockRes = await client.query(
      'SELECT quantity FROM stocks WHERE product_id = $1', 
      [productId]
    );
    const currentStock = currentStockRes.rows[0]?.quantity || 0;

    lastOrder = null; // Hafızayı temizle

    res.json({ 
      message: "İade mesajı Kafka'ya gönderildi.",
      islemYapilanUrunId: productId,
      iadeMiktari: quantity,
      anlikStokDurumu: currentStock,
    });

  } catch (err) {
    res.status(500).json({ error: err.message });
  } finally {
    client.release();
  }
});
    // Postman'den "ORDER_PLACED" event'ini simüle etmek için API
    app.post('/product', async (req, res) => {
  const { productId, quantity, orderId } = req.body;

  try {
    // Kafka'ya mesajı gönderiyoruz
    await emitEvent('order-events', 'ORDER_PLACED', { 
      productId, 
      quantity, 
      orderId 
    });

    console.log(`📣 Test Tetiklendi: ORDER_PLACED (Ürün: ${productId}, Adet: ${quantity})`);

    res.json({ 
      message: "Event Kafka'ya gönderildi. Stok güncellemesini konsoldan takip edebilirsin.",
      sentData: { productId, quantity, orderId } 
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

    app.listen(3001, () => console.log('🚀 Product Service 3001 portunda hazır.'));
  } catch (err) {
    console.error("❌ Servis başlatılamadı:", err.message);
  }
})();