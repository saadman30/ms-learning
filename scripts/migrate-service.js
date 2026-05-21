const { Client } = require('pg');
const fs = require('fs');
const path = require('path');

const sqlDir =
  process.env.SQL_DIR ||
  path.join(__dirname, '..', 'services', 'order-service', 'sql');

const config = {
  host: process.env.DATABASE_HOST || 'localhost',
  port: parseInt(process.env.DATABASE_PORT || '5432', 10),
  user: process.env.DATABASE_USER || 'postgres',
  password: process.env.DATABASE_PASSWORD || 'postgres',
  database: process.env.DATABASE_NAME || 'order_db',
};

async function run() {
  const client = new Client(config);
  await client.connect();

  const files = fs
    .readdirSync(sqlDir)
    .filter((f) => f.endsWith('.sql'))
    .sort();

  for (const file of files) {
    const sql = fs.readFileSync(path.join(sqlDir, file), 'utf8');
    console.log(`[${config.database}] Running ${file}...`);
    await client.query(sql);
  }

  await client.end();
  console.log(`[${config.database}] Migration complete.`);
}

run().catch((err) => {
  console.error('Migration failed:', err);
  process.exit(1);
});
