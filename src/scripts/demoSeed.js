import { loadConfig } from '../config/env.js';
import { createPool } from '../db/pool.js';
import { createProducer } from '../queue/producer.js';

const DEMO_PARTICIPANTS = [
  { name: 'Aarav Sharma', email: 'aarav.sharma@example.test' },
  { name: 'Ananya Verma', email: 'ananya.verma@example.test' },
  { name: 'Rohan Kulkarni', email: 'rohan.kulkarni@example.test' },
  { name: 'Priya Nair', email: 'priya.nair@example.test' },
  { name: 'Vikram Patel', email: 'vikram.patel@example.test' },
  { name: 'Meera Iyer', email: 'meera.iyer@example.test' },
  { name: 'Kabir Mehta', email: 'kabir.mehta@example.test' },
  { name: 'Sneha Joshi', email: 'sneha.joshi@example.test' },
  { name: 'Aditya Rao', email: 'aditya.rao@example.test' },
  { name: 'Neha Deshmukh', email: 'neha.deshmukh@example.test' },
  { name: 'Siddharth Gupta', email: 'siddharth.gupta@example.test' },
  { name: 'Kavya Menon', email: 'kavya.menon@example.test' },
  { name: 'Arjun Malhotra', email: 'arjun.malhotra@example.test' },
  { name: 'Divya Krishnan', email: 'divya.krishnan@example.test' },
  { name: 'Ishaan Bhat', email: 'ishaan.bhat@example.test' },
  { name: 'Tanvi Saxena', email: 'tanvi.saxena@example.test' },
  { name: 'Nikhil Chawla', email: 'nikhil.chawla@example.test' },
  { name: 'Pooja Reddy', email: 'pooja.reddy@example.test' },
  { name: 'Karan Kapoor', email: 'karan.kapoor@example.test' },
  { name: 'Riya Chatterjee', email: 'riya.chatterjee@example.test' },
  { name: 'Devansh Tiwari', email: 'devansh.tiwari@example.test' },
  { name: 'Shruti Banerjee', email: 'shruti.banerjee@example.test' },
  { name: 'Manav Sinha', email: 'manav.sinha@example.test' },
  { name: 'Aditi Mukherjee', email: 'aditi.mukherjee@example.test' },
  { name: 'Pranav Hegde', email: 'pranav.hegde@example.test' },
  { name: 'Nandini Pillai', email: 'nandini.pillai@example.test' },
  { name: 'Harsh Vardhan', email: 'harsh.vardhan@example.test' },
  { name: 'Simran Kaur', email: 'simran.kaur@example.test' },
  { name: 'Yash Agrawal', email: 'yash.agrawal@example.test' },
  { name: 'Bhavna Chauhan', email: 'bhavna.chauhan@example.test' },
  { name: 'José Álvarez-Muñoz', email: 'jose.alvarez@example.test' },
  { name: 'Zoë García', email: 'zoe.garcia@example.test' },
  { name: 'François Lefèvre', email: 'francois.lefevre@example.test' },
  { name: 'Clara Lindqvist', email: 'clara.lindqvist@example.test' },
  { name: 'Mateo Fernández', email: 'mateo.fernandez@example.test' },
  { name: 'Soren Lindholm', email: 'soren.lindholm@example.test' },
  { name: 'Elena Popova', email: 'elena.popova@example.test' },
  { name: 'Liam OConnor', email: 'liam.oconnor@example.test' },
  { name: 'Maya Lin', email: 'maya.lin@example.test' },
  { name: 'आरव शर्मा', email: 'unrenderable.devanagari@example.test' },
];

async function run() {
  if (process.env.NODE_ENV === 'production') {
    console.error('demo:seed refuses to run when NODE_ENV=production');
    process.exit(1);
  }

  const config = loadConfig();
  const pool = createPool(config.databaseUrl);
  const producer = createProducer({
    pool,
    redisUrl: config.redisUrl,
    prefix: config.queuePrefix,
  });

  try {
    const {
      rows: [event],
    } = await pool.query(
      `INSERT INTO events (name, event_date)
       VALUES ($1, $2)
       RETURNING id`,
      ['Demo Annual Tech Fest 2026', '2026-12-10']
    );

    const names = DEMO_PARTICIPANTS.map((p) => p.name);
    const emails = DEMO_PARTICIPANTS.map((p) => p.email);

    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status)
       SELECT $1, u.name, u.email, 'pending'
       FROM unnest($2::text[], $3::text[]) AS u(name, email)`,
      [event.id, names, emails]
    );

    const result = await producer.enqueuePending(event.id);
    console.log(
      `Seeded demo event id=${event.id} (${DEMO_PARTICIPANTS.length} participants, enqueued=${result.enqueued}, enqueue_failed=${result.enqueue_failed})`
    );
  } finally {
    await producer.close();
    await pool.end();
  }
}

run().catch((err) => {
  console.error('demo:seed failed:', err);
  process.exit(1);
});
