// Testes focalizados da instrumentação de tempo em fila (Etapa 2).
// Sem dependências novas: runner embutido do Node (node --test).
//
// Os testes de integração usam um Redis descartável e são PULADOS quando ele
// não está acessível, em vez de falhar:
//   redis-server --port 6399 --save '' --appendonly no --daemonize yes
//   node --test tests/queue-time.test.js

import { performance } from 'node:perf_hooks';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createClient } from 'redis';

import {
  entryIdToMs,
  computeQueueTimeSeconds,
  QueueTimeAccumulator,
  createQueueMetrics,
  recordInitialQueueTime,
  recordRecoveryQueueTime,
  measureRedisClockOffset,
} from '../src/common/queue-time.js';
import {
  queueTimeInitial,
  queueTimeToRecovery,
  queueTimeNegativeSamples,
  messageLatency,
  messagesRedelivered,
} from '../src/common/metrics.js';
import { Ledger, buildMessageId } from '../src/common/dedup.js';
import { publish } from '../src/pubsub/publisher.js';
import { subscribe } from '../src/pubsub/subscriber.js';

const URL = process.env.TCC_TEST_REDIS_URL ?? 'redis://127.0.0.1:6399';
const MIN_IDLE_MS = 1000; // mesmo valor usado por recoverPendingMessages()

async function tryConnect() {
  try {
    const client = createClient({ url: URL, socket: { connectTimeout: 800, reconnectStrategy: false } });
    client.on('error', () => {});
    await client.connect();
    return client;
  } catch {
    return null;
  }
}

// Lê o valor de uma série específica do registry, tolerante a counter/histograma.
async function serieValor(metric, metricName, labels) {
  const data = await metric.get();
  const entry = data.values.find((v) => {
    const nome = v.metricName ?? data.name;
    return nome === metricName && Object.entries(labels).every(([k, val]) => v.labels[k] === val);
  });
  return entry ? entry.value : 0;
}

async function seriesDoModelo(metric, model) {
  const data = await metric.get();
  return data.values.filter((v) => v.labels.model === model);
}

async function setupStream(client, stream, group) {
  await client.del(stream);
  try {
    await client.xGroupCreate(stream, group, '$', { MKSTREAM: true });
  } catch (err) {
    if (!err.message.includes('BUSYGROUP')) throw err;
  }
}

async function lerLote(client, stream, group, consumer) {
  const res = await client.xReadGroup(group, consumer, [{ key: stream, id: '>' }], { COUNT: 10, BLOCK: 100 });
  return res ? res.flatMap(({ messages }) => messages) : [];
}

// ---------------------------------------------------------------------
// Unidades puras
// ---------------------------------------------------------------------

test('entryIdToMs extrai o instante de inserção do ID do stream', () => {
  assert.equal(entryIdToMs('1794976050222-0'), 1794976050222);
  assert.equal(entryIdToMs('1794976050222-7'), 1794976050222);
  assert.equal(entryIdToMs('1794976050222'), 1794976050222);
  // Entradas que não são ID de stream nunca viram número silenciosamente.
  assert.equal(entryIdToMs('abc-0'), null);
  assert.equal(entryIdToMs(''), null);
  assert.equal(entryIdToMs(undefined), null);
  assert.equal(entryIdToMs(12345), null);
});

test('computeQueueTimeSeconds classifica amostra válida, negativa e ID ilegível', () => {
  const ok = computeQueueTimeSeconds('1000000000000-0', 1000000000007);
  assert.equal(ok.ok, true);
  assert.equal(ok.seconds, 0.007);

  const neg = computeQueueTimeSeconds('1000000000010-0', 1000000000000);
  assert.equal(neg.ok, false);
  assert.equal(neg.reason, 'negativo');
  assert.equal(neg.seconds, -0.01, 'o valor negativo é preservado para diagnóstico');

  const ruim = computeQueueTimeSeconds('nao-e-id', 1000000000000);
  assert.equal(ruim.ok, false);
  assert.equal(ruim.reason, 'id-invalido');
  assert.equal(ruim.seconds, null);
});

test('acumulador agrega contagem, média, mínimo e máximo por corrida', () => {
  const acc = new QueueTimeAccumulator('teste');
  acc.observe(0.002);
  acc.observe(0.004);
  acc.observe(0.006);

  const s = acc.summary();
  assert.equal(s.count, 3);
  assert.equal(s.meanSeconds, 0.004);
  assert.equal(s.minSeconds, 0.002);
  assert.equal(s.maxSeconds, 0.006);
  assert.equal(s.negatives, 0);
});

test('TESTE 5: amostra negativa nunca entra no histograma e nunca passa silenciosa', async () => {
  const scenario = 'ut-negativa';
  const antesCount = await serieValor(queueTimeInitial, 'tcc_queue_time_seconds_count', { model: 'p2p', scenario });
  const antesNeg = await serieValor(queueTimeNegativeSamples, 'tcc_queue_time_negative_samples_total', { model: 'p2p', scenario });

  const qm = createQueueMetrics(scenario);
  // Relógio do Redis adiantado 10ms em relação ao do host → diferença negativa.
  const aceitou = recordInitialQueueTime(qm, '1000000000010-0', 1000000000000);

  assert.equal(aceitou, false, 'a função precisa sinalizar que a amostra foi recusada');

  const depoisCount = await serieValor(queueTimeInitial, 'tcc_queue_time_seconds_count', { model: 'p2p', scenario });
  const depoisNeg = await serieValor(queueTimeNegativeSamples, 'tcc_queue_time_negative_samples_total', { model: 'p2p', scenario });

  assert.equal(depoisCount, antesCount, 'o histograma NÃO pode registrar a amostra negativa');
  assert.equal(depoisNeg, antesNeg + 1, 'a amostra negativa precisa ser contada no contador dedicado');
  assert.equal(qm.initial.negatives, 1);
  assert.equal(qm.initial.worstNegativeSeconds, -0.01, 'o pior caso fica visível no resumo da corrida');
  assert.equal(qm.initial.count, 0);
});

test('TESTE 7 (estrutural): o módulo rotula sempre p2p — nenhuma série pubsub é criada', async () => {
  const qm = createQueueMetrics('ut-rotulo');
  recordInitialQueueTime(qm, '1000000000000-0', 1000000000005);
  recordRecoveryQueueTime(qm, '1000000000000-0', 1000000020000);

  assert.equal((await seriesDoModelo(queueTimeInitial, 'pubsub')).length, 0);
  assert.equal((await seriesDoModelo(queueTimeToRecovery, 'pubsub')).length, 0);
  assert.equal((await seriesDoModelo(queueTimeNegativeSamples, 'pubsub')).length, 0);
  // E as séries p2p correspondentes existem, provando que a asserção acima não
  // é trivialmente verdadeira por nada ter sido observado.
  assert.ok((await seriesDoModelo(queueTimeInitial, 'p2p')).length > 0);
});

// ---------------------------------------------------------------------
// Integração com Redis real
// ---------------------------------------------------------------------

test('TESTE 1: tempo em fila não é a latência ponta a ponta', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const stream = 'tcc:test:qt-distincao';
  const group = 'g-distincao';
  await setupStream(client, stream, group);

  // Produtor que demorou 5s ENTRE montar a mensagem e conseguir inserir:
  // o timestamp do payload fica 5s no passado, mas a inserção é agora.
  const timestampAntigo = performance.now() - 5000;
  const mid = buildMessageId('rTEST', 'producer-1', 1);
  const id = await client.xAdd(stream, '*', {
    payload: JSON.stringify({ mid, seq: 1, timestamp: timestampAntigo, p: '' }),
  });

  const lote = await lerLote(client, stream, group, 'worker-1');
  assert.equal(lote.length, 1);

  const processingStartMs = Date.now();
  const data = JSON.parse(lote[0].message.payload);

  const latenciaSegundos = (performance.now() - data.timestamp) / 1000;
  const fila = computeQueueTimeSeconds(lote[0].id, processingStartMs);

  assert.ok(latenciaSegundos > 4.5, `latência ponta a ponta reflete o envio antigo (${latenciaSegundos}s)`);
  assert.equal(fila.ok, true);
  assert.ok(
    fila.seconds < 1,
    `tempo em fila mede só a espera no stream, não herda o timestamp do produtor (${fila.seconds}s)`,
  );
  assert.ok(
    latenciaSegundos - fila.seconds > 4,
    'as duas medidas precisam divergir — se coincidissem, o tempo em fila estaria apenas replicando a latência',
  );

  await client.xAck(stream, group, id);
  await client.del(stream);
  await client.quit();
});

test('TESTES 2 e 3: recuperação vai só para o histograma de recuperação, sem reobservar a espera inicial', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const scenario = 'it-recuperacao';
  const stream = 'tcc:test:qt-recuperacao';
  const group = 'g-recuperacao';
  await setupStream(client, stream, group);

  const qm = createQueueMetrics(scenario);
  const ledger = new Ledger(`grupo:${group}`);

  const mid = buildMessageId('rTEST', 'producer-1', 2);
  await client.xAdd(stream, '*', { payload: JSON.stringify({ mid, seq: 2, timestamp: performance.now(), p: '' }) });

  // worker-1 recebe o lote e cai ANTES de processar (caminho do C5):
  // nada entra no ledger do grupo e nada é observado como espera inicial.
  const lote = await lerLote(client, stream, group, 'worker-1');
  assert.equal(lote.length, 1);

  assert.equal(qm.initial.count, 0, 'abandono antes do processamento não gera amostra de espera inicial');

  await new Promise((r) => setTimeout(r, MIN_IDLE_MS + 150));

  // XAUTOCLAIM reclama e processa pela primeira vez.
  const { messages } = await client.xAutoClaim(stream, group, 'worker-2', MIN_IDLE_MS, '0-0', { COUNT: 100 });
  const reclamadas = messages.filter(Boolean);
  assert.equal(reclamadas.length, 1);

  const processingStartMs = Date.now();
  const dataRec = JSON.parse(reclamadas[0].message.payload);
  const primeiroProcessamento = ledger.record(dataRec.mid);
  assert.equal(primeiroProcessamento, true, 'é o primeiro processamento deste mid');

  recordRecoveryQueueTime(qm, reclamadas[0].id, processingStartMs);

  // TESTE 3: a recuperação foi registrada, e no histograma próprio.
  assert.equal(qm.recovery.count, 1, 'a recuperação precisa ser registrada');
  assert.ok(qm.recovery.minSeconds >= 1, `o tempo até recuperação inclui a janela de espera (${qm.recovery.minSeconds}s)`);

  // TESTE 2: mesmo sendo primeiro processamento, NÃO entrou na espera inicial.
  assert.equal(
    qm.initial.count, 0,
    'o caminho de recuperação nunca alimenta o histograma de espera inicial — as distribuições não se misturam',
  );

  const recCount = await serieValor(queueTimeToRecovery, 'tcc_queue_time_to_recovery_seconds_count', { model: 'p2p', scenario });
  const iniCount = await serieValor(queueTimeInitial, 'tcc_queue_time_seconds_count', { model: 'p2p', scenario });
  assert.equal(recCount, 1);
  assert.equal(iniCount, 0);

  await client.xAck(stream, group, reclamadas[0].id);
  await client.del(stream);
  await client.quit();
});

test('TESTE 2 (complemento): reprocessamento do mesmo mid não gera segunda amostra de espera inicial', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const scenario = 'it-reprocessamento';
  const stream = 'tcc:test:qt-reproc';
  const group = 'g-reproc';
  await setupStream(client, stream, group);

  const qm = createQueueMetrics(scenario);
  const ledger = new Ledger(`grupo:${group}`);

  const mid = buildMessageId('rTEST', 'producer-1', 3);
  await client.xAdd(stream, '*', { payload: JSON.stringify({ mid, seq: 3, timestamp: performance.now(), p: '' }) });

  // Primeiro processamento: registra espera inicial.
  const lote = await lerLote(client, stream, group, 'worker-1');
  const primeiro = ledger.record(JSON.parse(lote[0].message.payload).mid);
  assert.equal(primeiro, true);
  recordInitialQueueTime(qm, lote[0].id, Date.now());
  assert.equal(qm.initial.count, 1);

  // Segundo processamento do MESMO mid (worker-1 não deu XACK, worker-2 reclama).
  await new Promise((r) => setTimeout(r, MIN_IDLE_MS + 150));
  const { messages } = await client.xAutoClaim(stream, group, 'worker-2', MIN_IDLE_MS, '0-0', { COUNT: 100 });
  const reclamadas = messages.filter(Boolean);
  assert.equal(reclamadas.length, 1);

  const repetido = ledger.record(JSON.parse(reclamadas[0].message.payload).mid);
  assert.equal(repetido, false, 'o ledger da Etapa 1 identifica a repetição');

  // A espera inicial só é registrada quando firstProcessing é true — como aqui
  // é false, o chamador não chama recordInitialQueueTime. O contador permanece 1.
  if (repetido) recordInitialQueueTime(qm, reclamadas[0].id, Date.now());

  assert.equal(qm.initial.count, 1, 'a primeira observação não pode ser contada de novo');

  await client.xAck(stream, group, reclamadas[0].id);
  await client.del(stream);
  await client.quit();
});

test('TESTE 4: múltiplos workers do mesmo grupo compartilham o acumulador sem contar em dobro', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const scenario = 'it-multiworker';
  const stream = 'tcc:test:qt-multi';
  const group = 'g-multi';
  await setupStream(client, stream, group);

  const total = 12;
  for (let i = 0; i < total; i++) {
    await client.xAdd(stream, '*', {
      payload: JSON.stringify({ mid: buildMessageId('rTEST', 'producer-1', i), seq: i, timestamp: performance.now(), p: '' }),
    });
  }

  // Estruturas compartilhadas entre os workers, como em runP2P().
  const qm = createQueueMetrics(scenario);
  const ledger = new Ledger(`grupo:${group}`);

  async function worker(nome) {
    let processadas = 0;
    while (ledger.unique < total) {
      const lote = await lerLote(client, stream, group, nome);
      if (lote.length === 0) break;
      for (const { id, message } of lote) {
        const processingStartMs = Date.now();
        const data = JSON.parse(message.payload);
        const primeiro = ledger.record(data.mid);
        if (primeiro) recordInitialQueueTime(qm, id, processingStartMs);
        await client.xAck(stream, group, id);
        processadas++;
      }
    }
    return processadas;
  }

  const [a, b, c] = await Promise.all([worker('worker-1'), worker('worker-2'), worker('worker-3')]);

  assert.equal(a + b + c, total, 'as 12 mensagens foram distribuídas entre os três workers');
  assert.equal(ledger.unique, total);
  assert.equal(ledger.repeats, 0);
  assert.equal(qm.initial.count, total, 'uma amostra de espera inicial por mensagem, nem mais nem menos');
  assert.equal(qm.initial.negatives, 0);
  assert.ok(qm.initial.meanSeconds >= 0);

  const pend = await client.xPending(stream, group);
  assert.equal(pend.pending, 0, 'o fluxo de ACK continua intacto com múltiplos workers');

  await client.del(stream);
  await client.quit();
});

test('TESTE 6: entrega, ACK e reentrega seguem inalterados com a instrumentação ativa', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const scenario = 'it-ack-intacto';
  const stream = 'tcc:test:qt-ack';
  const group = 'g-ack';
  await setupStream(client, stream, group);

  const qm = createQueueMetrics(scenario);
  const ledger = new Ledger(`grupo:${group}`);

  const mid = buildMessageId('rTEST', 'producer-1', 9);
  const idOriginal = await client.xAdd(stream, '*', {
    payload: JSON.stringify({ mid, seq: 9, timestamp: performance.now(), p: '' }),
  });

  // Entrega normal: lê, processa, confirma.
  const lote = await lerLote(client, stream, group, 'worker-1');
  assert.equal(lote.length, 1);
  assert.equal(lote[0].id, idOriginal, 'o ID da entrada chega íntegro ao consumidor');
  recordInitialQueueTime(qm, lote[0].id, Date.now());
  // Deliberadamente NÃO confirma, para exercitar a reentrega.

  let pend = await client.xPending(stream, group);
  assert.equal(pend.pending, 1, 'sem XACK a entrada fica pendente, como antes da instrumentação');

  await new Promise((r) => setTimeout(r, MIN_IDLE_MS + 150));

  const redelivAntes = await serieValor(messagesRedelivered, 'tcc_messages_redelivered_total', { model: 'p2p', scenario });
  const { messages } = await client.xAutoClaim(stream, group, 'worker-2', MIN_IDLE_MS, '0-0', { COUNT: 100 });
  const reclamadas = messages.filter(Boolean);
  assert.equal(reclamadas.length, 1, 'a reentrega via XAUTOCLAIM continua funcionando');
  assert.equal(reclamadas[0].id, idOriginal, 'o ID sobrevive à reentrega');

  messagesRedelivered.inc({ model: 'p2p', scenario });
  recordRecoveryQueueTime(qm, reclamadas[0].id, Date.now());
  await client.xAck(stream, group, reclamadas[0].id);

  const redelivDepois = await serieValor(messagesRedelivered, 'tcc_messages_redelivered_total', { model: 'p2p', scenario });
  assert.equal(redelivDepois, redelivAntes + 1, 'o contador histórico de reentrega mantém seu significado');

  pend = await client.xPending(stream, group);
  assert.equal(pend.pending, 0, 'após o XACK não resta pendência');

  await client.del(stream);
  await client.quit();
});

test('TESTE 7: um fluxo Pub/Sub real não cria nenhuma série de tempo em fila', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const scenario = 'it-pubsub-sem-fila';
  const canal = 'tcc:test:qt-pubsub';

  const { done, unsubscribe } = await subscribe(client, canal, 3, { scenario, timeoutMs: 3000 });
  await publish(client, canal, 3, { rate: 100, scenario, runId: 'rTEST', emitterId: 'publisher-1' });
  await done;
  await unsubscribe();

  // O Pub/Sub registrou latência ponta a ponta (métrica que ele tem).
  const latCount = await serieValor(messageLatency, 'tcc_message_latency_seconds_count', { model: 'pubsub', scenario });
  assert.equal(latCount, 3, 'o fluxo Pub/Sub realmente rodou');

  // Mas nenhuma série de fila persistente, em nenhum dos três instrumentos.
  assert.equal((await seriesDoModelo(queueTimeInitial, 'pubsub')).length, 0);
  assert.equal((await seriesDoModelo(queueTimeToRecovery, 'pubsub')).length, 0);
  assert.equal((await seriesDoModelo(queueTimeNegativeSamples, 'pubsub')).length, 0);

  await client.quit();
});

test('calibração de relógio devolve offset com incerteza, sem assumir sincronia', async (t) => {
  const client = await tryConnect();
  if (!client) return t.skip(`Redis indisponível em ${URL}`);

  const clock = await measureRedisClockOffset(client, 5);

  assert.ok(Number.isFinite(clock.offsetMs), 'o offset é um número medido, não uma suposição');
  assert.ok(clock.uncertaintyMs >= 0, 'a incerteza acompanha o offset');
  assert.equal(clock.uncertaintyMs, clock.roundTripMs / 2, 'a incerteza é metade do round-trip da melhor amostra');
  assert.equal(clock.samples, 5);

  await client.quit();
});
