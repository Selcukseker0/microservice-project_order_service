import express from 'express';
import pkg from 'pg';
import { Kafka } from 'kafkajs';
import { createClient } from 'redis';

let redisClient;
async function initRedis() {
  redisClient = createClient();
  redisClient.on('error', (err) => console.log('Redis Hatası:', err));
  await redisClient.connect();
  return redisClient;
}

const { Pool } = pkg;
const app = express();
  app.use(express.json());

const db = new Pool({
  host: 'localhost',
  user: 'postgres',
  password: 'x!',
  database: 'postgres',
  port: 5432
});

const kafka = new Kafka({
  clientId: 'product-service',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'product-group' });
async function initDB() {
  const client = await db.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS categories(
        id SERIAL PRIMARY KEY, 
        name TEXT UNIQUE NOT NULL
      );
      
      -- Ürünler tablosu (stok yok, sadece bilgi)
      CREATE TABLE IF NOT EXISTS products(
        id SERIAL PRIMARY KEY,
        name TEXT NOT NULL,
        category_id INT REFERENCES categories(id) ON DELETE SET NULL
      );
      
      -- Stok tablosu (ürün başına tek kayıt)
      CREATE TABLE IF NOT EXISTS stocks(
        id SERIAL PRIMARY KEY,
        product_id INT UNIQUE NOT NULL REFERENCES products(id) ON DELETE CASCADE,
        quantity INT NOT NULL CHECK (quantity >= 0),
        created_at TIMESTAMP DEFAULT NOW(),
        updated_at TIMESTAMP DEFAULT NOW()
      );
    `);
  } finally {
    client.release();
  }
}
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
async function runConsumer() {
  await consumer.subscribe({ topic: 'order-events', fromBeginning: true });

  console.log('👂 Product-Service dinlemede...');
  await consumer.run({
    eachMessage: async ({ message }) => {
      console.log('📨 HAM MESAJ:', message.value.toString());
      
      const payload = JSON.parse(message.value.toString());
      
      console.log('📦 PARSE EDİLMİŞ PAYLOAD:', payload);
      console.log('📌 EVENT TİPİ:', payload.event);
      console.log('📌 DATA:', payload.data);
      
      const { productId, quantity } = payload.data || {};
      
      console.log('🔍 productId:', productId);
      console.log('🔍 quantity:', quantity);

      const client = await db.connect();

      try {
        await client.query('BEGIN');


        if (payload.event === 'ORDER_PLACED') {
          console.log('🟢 ORDER_PLACED EVENTİ ALINDI');
          
          
const productCheck = await client.query(
  'SELECT * FROM products WHERE id = $1',  
  [productId]
);
console.log('📋 Ürün kontrol:', productCheck.rows);

const orderRes = await client.query(
  `INSERT INTO orders(product_id, status) VALUES ($1, $2) RETURNING id`,  
  [productId, 'CREATED']
);
console.log('📋 Sipariş oluşturuldu:', orderRes.rows[0]);

          const generatedOrderId = orderRes.rows[0].id;  

          console.log(`🔧 Stok düşülüyor: ${quantity} adet, ürün: ${productId}`);
          
          const updateRes = await client.query(
            `UPDATE stocks SET quantity = quantity - $1 
              WHERE product_id = $2 AND quantity >= $1 
              RETURNING quantity`,
            [quantity, productId]
          );
          
          
          if (updateRes.rowCount === 0) {
            console.log('⚠️ Stok yetersiz veya ürün bulunamadı');
            
          
            const stockCheck = await client.query(
              'SELECT quantity FROM stocks WHERE product_id = $1',
              [productId]
            );
            
            await emitEvent('order-events', 'ORDER_FAILED', { 
              productId, 
              quantity, 
              reason: 'OUT_OF_STOCK',
              orderId: generatedOrderId 
            });
            throw new Error('Stok yetersiz');
          }

        }
      
else if (payload.event === 'REPLENISH_STOCK') {
  console.log('🟢 REPLENISH_STOCK EVENTİ ALINDI');
  
  const updateRes = await client.query(
    `UPDATE stocks SET quantity = quantity + $1 
      WHERE product_id = $2 
      RETURNING quantity`,
    [quantity, productId]
  );
  
  if (updateRes.rowCount > 0) {
    console.log(`✅ Stok iade edildi. Yeni stok: ${updateRes.rows[0].quantity}`);
  } else {
    console.log('⚠️ Ürün bulunamadı!');
  }
}
      } catch (err) {
        await client.query('ROLLBACK');
        console.error("❌ Mesaj işleme hatası:", err.message);
      } finally {
        client.release();
      }
    }
  });
}

(async () => {
  try {
    await initDB();
    await runConsumer();
app.post('/product/create', async (req, res) => {
  const { name, category_id, stock_quantity, price } = req.body;
  if (!name || !price) {
    return res.status(400).json({ error: "Ürün adı ve fiyatı zorunludur!" });
  }
  const client = await db.connect();
  try {
    await client.query('BEGIN');

    const productRes = await client.query(
      `INSERT INTO products(name, category_id)
        VALUES($1, $2) RETURNING id`, 
      [name, category_id]
    );
    const newId = productRes.rows[0].id;

    await client.query(
      `INSERT INTO stocks(product_id, quantity) VALUES($1, $2)`,
      [newId, stock_quantity || 0]
    );

    await redisClient.hSet(`product:${newId}`, {
      'price': price.toString(),
      'last_update': new Date().toISOString()
    });

    await client.query('COMMIT');

    res.json({
      product_id: newId,
      name,
      category_id,
      stock: stock_quantity || 0,
      price,
      status: "Başarıyla oluşturuldu"
    });

  } catch (err) {
    await client.query('ROLLBACK');
    console.error("Hata detayı:", err.message);
    res.status(500).json({ error: err.message });
  } finally {
    client.release();
  }
});

app.get('/inventory', async (req, res) => {
  try {
    const result = await db.query(`
     SELECT * FROM products;
    `);

    res.json({
      count: result.rows.length,
      inventory: result.rows
    });
  } catch (err) {
    console.error("❌ Envanter çekme hatası:", err.message);
    res.status(500).json({ error: err.message });
  }
});

app.post('/test/replenish', async (req, res) => {
  const { productId, quantity } = req.body;

  if (!productId || !quantity) {
    return res.status(400).json({ error: "productId ve quantity zorunlu!" });
  }

  const client = await db.connect();

  try {
    const stockCheck = await client.query(
      'SELECT * FROM stocks WHERE product_id = $1',
      [productId]
    );

    if (stockCheck.rows.length === 0) {
      return res.status(404).json({ error: "Bu ürün için stok kaydı bulunamadı!" });
    }

    await emitEvent('order-events', 'REPLENISH_STOCK', { 
      productId, 
      quantity 
    });

    const currentStockRes = await client.query(
      'SELECT quantity FROM stocks WHERE product_id = $1', 
      [productId]
    );
    
    const currentStock = currentStockRes.rows[0].quantity;

    res.json({ 
      message: "İade mesajı Kafka'ya gönderildi.",
      islemYapilanUrunId: productId,
      iadeMiktari: quantity,
      anlikStokDurumu: currentStock,
    });

  } catch (err) {
    console.error("İade hatası:", err.message);
    res.status(500).json({ error: err.message });
  } finally {
    client.release();
  }
});
app.post('/product', async (req, res) => {
  const { productId, quantity, orderId } = req.body;

  try {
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
app.put('/product/price/update', async (req, res) => {
  const { productId, newPrice } = req.body;
  try {
    await redisClient.hSet(`product:${productId}`, 'price', newPrice.toString());
    
    await emitEvent('product-events', 'PRICE_UPDATED', { productId, newPrice });

    console.log(`💰 Ürün ${productId} fiyatı ${newPrice} olarak güncellendi.`);
    
    res.json({ 
      message: "Success.", 
      productId, 
      newPrice 
    });
  } catch (err) {
    console.error("Redis Güncelleme Hatası:", err.message);
    res.status(500).json({ error: "Fiyat güncellenirken hata oluştu." });
  }
});

app.get('/product/:id/price', async (req, res) => {
  const productId = req.params.id;

  try {
    const priceData = await redisClient.hGet(`product:${productId}`, 'price');

    if (!priceData) {
      return res.status(404).json({ error: "Ürüne ait fiyat bilgisi bulunamadı!" });
    }

    res.json({
      productId,
      price: priceData,
    });
  } catch (err) {
    res.status(500).json({ error: "Fiyat bilgisi alınırken hata oluştu." });
  }
});

    app.listen(3001, () => console.log('🚀 Product Service 3001 portunda hazır.'));
  } catch (err) {
    console.error("❌ Servis başlatılamadı:", err.message);
  }
})();