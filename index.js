const express = require('express');
const client = require('prom-client')
const { Pool } = require('pg');
const { pipline } = require('stream/promises');

const app = express();



const pool = new Pool({
  connectionString: "postgres://user:password@db:5432/observer_logs"
});

app.get('/db-stress', async (req, res) => {
  console.log(" Starting db stress ...")
  const maxLogs = 100000;
  const batchSize = 5000;

  async function* logGenerator() {
    for (let i = 0; i < maxLogs; i++) {
      yield { id: 1, msg: "Test log", ts: new Date() };
    }
  }

  try {
    await pipeline(
      logGenerator,
      async function (source) {
        let batch = [];
        for await (const log of source) {
          batch.push(log);

          if (batch.length >= batchSize) {
            await saveBatchToDb(batch);
            console.log(`Batch from ${batchSize} saved, tot: ${log.id}`);
            batch = []
          }
        }
        if (batch.length > 0) await saveBatchToDb(batch);
      }
    );

    res.send("Done");
  } catch (e) {
    console.error("error db:", e);
    res.status(500).send("Saving error");
  }
});

async function saveBatchToDb(logs) {
  const values = logs.map((l, i) => `($${i * 3 + 1}, $${i * 3 + 2}, $${i * 3 + 3})`).join(",");
  const flatValues = logs.flatMap(l => [l.id, l.msg, l.ts]);

  const query = `INSERT INTO logs (log_id, message, created_at) VALUES ${values}`;
  await pool.query(query, flatValues);
}





const collectDefaultMetrics = client.collectDefaultMetrics;
collectDefaultMetrics({ register: client.register })

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', client.register.contentType);
  res.end(await client.register.metrics());
})

let logCounter = 0;

app.get('/stress', (req, res) => {
  console.log("Starting stress test ...")

  for (let i = 0; i < 100000; i++) {
    const dummyLog = {
      id: i,
      timestamp: Date.now(),
      message: "Finite error for stress test",
      metadata: new Array(100).fill("data"),
      v8_is_cool: true,
    };
    setImmediate(() => {
      if (logCounter % 100000 === 0) {
        console.log(`Processati ${logCounter} log...`)
      }
    })
  }
  res.send("Stress test started, go to http://localhost:3000 to check it out");
})

const { pipeline } = require('stream/promises'); // Versione moderna con Promise

app.get('/stream-stress', async (req, res) => {
  console.log("🚀 Avvio Stream Stress Test (Versione Pipeline)...");
  const maxLogs = 100000;

  // 1. Generatore: produce dati uno alla volta senza saturare la RAM
  async function* logGenerator() {
    for (let i = 0; i < maxLogs; i++) {
      yield {
        id: i,
        timestamp: Date.now(),
        payload: "Dato di test per monitoraggio V8"
      };
    }
  }

  // 2. Processore: consuma i dati
  const processor = async function* (source) {
    for await (const chunk of source) {
      if (chunk.id % 10000 === 0) {
        console.log(`📥 Processato log numero: ${chunk.id}`);
      }
      // Qui simuli un micro-ritardo o il lavoro del DB
      yield chunk;
    }
  };

  try {
    // pipeline collega il generatore al processore
    // "devnull" o un semplice ciclo finale consuma lo stream
    await pipeline(
      logGenerator,
      processor,
      async function (source) {
        for await (const _ of source) {
          // Consumiamo i dati per far muovere la pipeline
        }
      }
    );

    console.log("🟢 SUCCESS: 100.000 log processati!");
    if (!res.headersSent) res.send("Stress test completato con successo!");
  } catch (err) {
    console.error("🔴 Errore nella pipeline:", err);
    if (!res.headersSent) res.status(500).send("Errore nel test");
  }
});


app.listen(3000, () => {
  console.log('Server online and running 👍')
})
