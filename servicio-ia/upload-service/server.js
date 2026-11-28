const express = require('express');
const multer = require('multer');
const Minio = require('minio');
const amqp = require('amqplib');
const { Pool } = require('pg');
const jwt = require('jsonwebtoken');
const cors = require('cors');
const { v4: uuidv4 } = require('uuid');

const app = express();
app.use(cors());
app.use(express.json());

const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 50 * 1024 * 1024 } // Máximo 50 MB
});

const pool = new Pool({
  host: 'postgres',
  user: process.env.POSTGRES_USER,
  password: process.env.POSTGRES_PASSWORD,
  database: process.env.POSTGRES_DB,
  port: 5432
});

const minioClient = new Minio.Client({
  endPoint: 'minio',
  port: 9000,
  useSSL: false,
  accessKey: process.env.MINIO_ROOT_USER,
  secretKey: process.env.MINIO_ROOT_PASSWORD
});

let rabbitChannel;
const QUEUE_ANALYZE = 'video.analyze';
const DLQ_ANALYZE = 'video.analyze.dlq';

async function initInfrastructure() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS evaluaciones (
      id UUID PRIMARY KEY,
      email VARCHAR(255) NOT NULL,
      video_object VARCHAR(255) NOT NULL,
      estado VARCHAR(50) NOT NULL,
      resultado JSONB,
      creado_en TIMESTAMP DEFAULT NOW()
    );
  `);

  const bucket = process.env.MINIO_BUCKET;
  const exists = await minioClient.bucketExists(bucket);
  if (!exists) {
    await minioClient.makeBucket(bucket, 'us-east-1');
  }

  const rabbitUrl = `amqp://${process.env.RABBITMQ_USER}:${process.env.RABBITMQ_PASS}@rabbitmq:5672`;
  const conn = await amqp.connect(rabbitUrl);
  rabbitChannel = await conn.createChannel();
  await rabbitChannel.assertQueue(DLQ_ANALYZE, { durable: true });
  await rabbitChannel.assertQueue(QUEUE_ANALYZE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': DLQ_ANALYZE
    }
  });
  console.log('Infraestructura conectada: Postgres, MinIO y RabbitMQ listos.');
}

function verifyToken(req, res, next) {
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1];
  if (!token) return res.status(401).json({ error: 'Token JWT requerido' });

  jwt.verify(token, process.env.JWT_SECRET, (err, user) => {
    if (err) return res.status(403).json({ error: 'Token JWT inválido' });
    req.user = user;
    next();
  });
}

app.post('/auth/token', (req, res) => {
  const { email } = req.body;
  if (!email) return res.status(400).json({ error: 'Correo requerido' });
  const token = jwt.sign({ email }, process.env.JWT_SECRET, { expiresIn: '1h' });
  res.json({ token });
});

app.post('/videos/upload', verifyToken, upload.single('video'), async (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'No se recibió archivo de video' });
    if (!req.file.mimetype.startsWith('video/')) {
      return res.status(400).json({ error: 'Formato inválido. Solo se permiten videos.' });
    }

    const videoId = uuidv4();
    const ext = req.file.mimetype.includes('mp4') ? 'mp4' : 'webm';
    const objectName = `${videoId}.${ext}`;
    const bucket = process.env.MINIO_BUCKET;
    const userEmail = req.user.email;

    await minioClient.putObject(bucket, objectName, req.file.buffer, req.file.size, {
      'Content-Type': req.file.mimetype
    });

    // Patrón Claim Check: URL prefirmada válida por 10 minutos
    const presignedUrl = await minioClient.presignedGetObject(bucket, objectName, 600);

    await pool.query(
      'INSERT INTO evaluaciones (id, email, video_object, estado) VALUES ($1, $2, $3, $4)',
      [videoId, userEmail, objectName, 'PENDIENTE']
    );

    const payload = JSON.stringify({
      video_id: videoId,
      user_email: userEmail,
      object_name: objectName,
      presigned_url: presignedUrl
    });
    rabbitChannel.sendToQueue(QUEUE_ANALYZE, Buffer.from(payload), { persistent: true });

    res.status(202).json({
      mensaje: 'Video recibido correctamente. Recibirás el análisis en tu correo.',
      video_id: videoId,
      estado: 'PENDIENTE'
    });
  } catch (err) {
    console.error('Error en upload:', err);
    res.status(500).json({ error: 'Error interno al procesar la subida' });
  }
});

app.get('/videos/:id', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT id, email, estado, resultado FROM evaluaciones WHERE id = $1',
      [req.params.id]
    );
    if (result.rows.length === 0) return res.status(404).json({ error: 'No encontrado' });
    res.json(result.rows[0]);
  } catch (err) {
    res.status(500).json({ error: 'Error consultando estado' });
  }
});

initInfrastructure()
  .then(() => app.listen(3000, () => console.log('Upload Service escuchando en puerto 3000')))
  .catch(err => {
    console.error('Fallo inicializando infraestructura:', err);
    process.exit(1);
  });