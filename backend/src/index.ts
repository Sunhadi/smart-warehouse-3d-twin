import express from 'express';
import cors from 'cors';
import http from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import { Sequelize, DataTypes } from 'sequelize';
import Redis from 'ioredis';

const app = express();
app.use(cors());
app.use(express.json());

const PORT = Number(process.env.PORT || 3000);
const sequelize = new Sequelize(
  process.env.DB_NAME || 'smart_warehouse',
  process.env.DB_USER || 'wmsuser',
  process.env.DB_PASSWORD || 'wmspassword',
  {
    host: process.env.DB_HOST || 'localhost',
    dialect: 'mariadb',
    logging: false,
  }
);

const Rack = sequelize.define('Rack', {
  code: { type: DataTypes.STRING, unique: true },
  gridX: DataTypes.INTEGER,
  gridZ: DataTypes.INTEGER,
  turnover: DataTypes.STRING,
  stock: DataTypes.INTEGER,
  status: { type: DataTypes.STRING, defaultValue: 'AT_HOME' },
});

const Order = sequelize.define('Order', {
  orderCode: { type: DataTypes.STRING, unique: true },
  rackCode: DataTypes.STRING,
  qty: DataTypes.INTEGER,
  station: DataTypes.STRING,
  status: { type: DataTypes.STRING, defaultValue: 'QUEUED' },
});

const redisPub = new Redis(process.env.REDIS_URL || 'redis://localhost:6379');
const redisSub = new Redis(process.env.REDIS_URL || 'redis://localhost:6379');

const amrFleet = [
  { id: 'AMR-01', x: 7, z: 16, state: 'IDLE', battery: 98, task: null as string | null },
  { id: 'AMR-02', x: 9, z: 16, state: 'IDLE', battery: 96, task: null as string | null },
  { id: 'AMR-03', x: 11, z: 16, state: 'IDLE', battery: 95, task: null as string | null },
  { id: 'AMR-04', x: 13, z: 16, state: 'IDLE', battery: 99, task: null as string | null },
];

const andonState = {
  oee: 94.2,
  availability: 98.5,
  performance: 96.1,
  quality: 99.6,
  alerts: [] as Array<{ id: string; zone: string; message: string; severity: string; createdAt: string }>,
};

async function seedDatabase() {
  await sequelize.sync();
  if ((await Rack.count()) === 0) {
    const cols = [6, 8, 10, 12, 14, 16];
    const rows = [4, 7, 10];
    let idx = 1;
    for (const z of rows) {
      for (const x of cols) {
        await Rack.create({
          code: `RACK-${String(idx).padStart(2, '0')}`,
          gridX: x,
          gridZ: z,
          turnover: x >= 12 ? 'FAST' : 'SLOW',
          stock: 20 + ((idx * 7) % 25),
        });
        idx++;
      }
    }
  }
}

app.get('/api/state', async (_req, res) => {
  const racks = await Rack.findAll({ order: [['code', 'ASC']] });
  const orders = await Order.findAll({ order: [['createdAt', 'DESC']], limit: 20 });
  res.json({ racks, orders, amrs: amrFleet, andon: andonState });
});

app.post('/api/inbound', async (req, res) => {
  const { turnover = 'FAST', qty = 15 } = req.body;
  const rack: any = await Rack.findOne({ where: { turnover }, order: [['stock', 'ASC']] });
  if (rack) {
    rack.stock += Number(qty);
    await rack.save();
  }
  res.json({ message: 'Inbound RFID verified & slotted', rack });
});

app.post('/api/orders', async (req, res) => {
  const { qty = 2, station = 'G2P-01' } = req.body;
  const rack: any = await Rack.findOne({ order: [['stock', 'DESC']] });
  const order = await Order.create({
    orderCode: `ORD-${Math.floor(10000 + Math.random() * 90000)}`,
    rackCode: rack ? rack.code : 'RACK-01',
    qty,
    station,
    status: 'DISPATCHED',
  });
  if (rack && rack.stock >= qty) {
    rack.stock -= qty;
    await rack.save();
  }
  res.json(order);
});

app.post('/api/andon/trigger', (req, res) => {
  const alert = {
    id: `ALT-${Date.now()}`,
    zone: req.body.zone || 'CONVEYOR_OUTBOUND',
    message: req.body.message || 'Sensor blockage detected at diverter gate',
    severity: req.body.severity || 'WARNING',
    createdAt: new Date().toISOString(),
  };
  andonState.alerts.unshift(alert);
  andonState.availability = Math.max(85, +(andonState.availability - 1.8).toFixed(1));
  res.json(alert);
});

app.post('/api/andon/:id/resolve', (req, res) => {
  andonState.alerts = andonState.alerts.filter((a) => a.id !== req.params.id);
  andonState.availability = 98.5;
  res.json({ resolved: true });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

redisSub.subscribe('warehouse:tick');
redisSub.on('message', (_ch, msg) => {
  wss.clients.forEach((c) => {
    if (c.readyState === WebSocket.OPEN) c.send(msg);
  });
});

setInterval(async () => {
  const racks = await Rack.findAll({ order: [['code', 'ASC']] });
  const payload = JSON.stringify({
    timestamp: Date.now(),
    amrs: amrFleet,
    racks,
    andon: andonState,
  });
  await redisPub.publish('warehouse:tick', payload);
}, 250);

seedDatabase().then(() => {
  server.listen(PORT, () => console.log(`NEXUS WMS API running on port ${PORT}`));
});
