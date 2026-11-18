// Teste focalizado de instrumentação contra um Redis real: prova que a
// identidade da mensagem sobrevive ao caminho de recuperação do Redis Streams
// (XAUTOCLAIM) e que processamento repetido é detectado.
//
// NÃO é um cenário do experimento e NÃO produz resultado para a monografia.
//
// Executar com um Redis acessível (instância descartável serve):
//   redis-server --port 6399 --save '' --appendonly no --daemonize yes
//   node --test tests/duplicacao-streams.test.js
//
// Sem Redis acessível, os testes são pulados em vez de falhar.

import test from 'node:test';
import assert from 'node:assert/strict';
import { createClient } from 'redis';
import { Ledger, buildMessageId } from '../src/common/dedup.js';

const URL = process.env.TCC_TEST_REDIS_URL ?? 'redis://127.0.0.1:6399';
const MIN_IDLE_MS = 1000; // mesmo valor usado por recoverPendingMessages()

async function tryConnect() {
  try {
    // reconnectStrategy: false é essencial — sem isso o cliente tenta reconectar
    // indefinidamente e o teste trava em vez de ser pulado quando não há Redis.
    const client = createClient({
      url: URL,
      socket: { connectTimeout: 800, reconnectStrategy: false },
    });
    client.on('error', () => {});
    await client.connect();
    return client;
  } catch {
    return null;
  }
}

// Lê um lote como o worker faz, sem confirmar nada.
async function readBatch(client, stream, group, consumer) {
  const res = await client.xReadGroup(group, consumer, [{ key: stream, id: '>' }], { COUNT: 10, BLOCK: 100 });
  if (!res) return [];
  return res.flatMap(({ messages }) => messages);
}

async function setup(client, stream, group) {
  await client.del(stream);
  try {
    await client.xGroupCreate(stream, group, '$', { MKSTREAM: true });
  } catch (err) {
    if (!err.message.includes('BUSYGROUP')) throw err;
  }
}

test('identidade sobrevive ao XAUTOCLAIM e repetição real é detectada', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const stream = 'tcc:test:dup';
  const group = 'test-dup-group';
  await setup(client, stream, group);

  const mid = buildMessageId('rTEST', 'producer-1', 1);
  await client.xAdd(stream, '*', { payload: JSON.stringify({ mid, seq: 1, timestamp: 0, p: '' }) });

  const grupo = new Ledger(`grupo:${group}`);

  // worker-1 lê e REGISTRA o processamento, mas não confirma (sem XACK).
  const lote = await readBatch(client, stream, group, 'worker-1');
  assert.equal(lote.length, 1);
  const midLido = JSON.parse(lote[0].message.payload).mid;
  assert.equal(midLido, mid, 'mid chega íntegro ao consumidor');
  assert.equal(grupo.record(midLido), true, 'primeiro processamento');

  // A entrada fica pendente no PEL do grupo.
  const pendentes = await client.xPending(stream, group);
  assert.equal(pendentes.pending, 1);

  await new Promise((r) => setTimeout(r, MIN_IDLE_MS + 150));

  // worker-2 reclama via XAUTOCLAIM e processa de novo.
  const { messages } = await client.xAutoClaim(stream, group, 'worker-2', MIN_IDLE_MS, '0-0', { COUNT: 100 });
  const reclamadas = messages.filter(Boolean);
  assert.equal(reclamadas.length, 1, 'XAUTOCLAIM reatribuiu a entrada abandonada');

  const midReclamado = JSON.parse(reclamadas[0].message.payload).mid;
  assert.equal(midReclamado, mid, 'o mid é o mesmo depois do XAUTOCLAIM — a identidade sobrevive à recuperação');
  assert.equal(grupo.record(midReclamado), false, 'segundo processamento do mesmo ID → repetição');

  assert.equal(grupo.unique, 1);
  assert.equal(grupo.repeats, 1);
  assert.equal(grupo.events, 2);

  await client.xAck(stream, group, reclamadas[0].id);
  await client.del(stream);
  await client.quit();
});

test('caminho normal do C5: abandono antes do processamento não vira repetição', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const stream = 'tcc:test:c5';
  const group = 'test-c5-group';
  await setup(client, stream, group);

  const mid = buildMessageId('rTEST', 'producer-1', 2);
  await client.xAdd(stream, '*', { payload: JSON.stringify({ mid, seq: 2, timestamp: 0, p: '' }) });

  const grupo = new Ledger(`grupo:${group}`);
  const abandonadas = new Ledger(`abandonadas:${group}`);

  // worker-1 recebe o lote e cai ANTES de processar: nada entra no ledger do
  // grupo, só no diagnóstico — exatamente o que runFailingWorker() faz.
  const lote = await readBatch(client, stream, group, 'worker-1');
  assert.equal(lote.length, 1);
  abandonadas.record(JSON.parse(lote[0].message.payload).mid);

  await new Promise((r) => setTimeout(r, MIN_IDLE_MS + 150));

  const { messages } = await client.xAutoClaim(stream, group, 'worker-2', MIN_IDLE_MS, '0-0', { COUNT: 100 });
  const reclamadas = messages.filter(Boolean);
  assert.equal(reclamadas.length, 1);

  // Recuperação é o PRIMEIRO processamento deste mid.
  assert.equal(grupo.record(JSON.parse(reclamadas[0].message.payload).mid), true);

  assert.equal(grupo.repeats, 0, 'reentrega após abandono não é processamento repetido');
  assert.equal(grupo.unique, 1);
  assert.equal(abandonadas.events, 1, 'o abandono fica registrado como diagnóstico');

  await client.xAck(stream, group, reclamadas[0].id);
  await client.del(stream);
  await client.quit();
});
