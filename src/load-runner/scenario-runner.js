import { readFileSync } from 'node:fs';
import { performance } from 'node:perf_hooks';
import { connect, getClient } from '../common/redis.js';
import { startMetricsServer, messageLatency, messagesReceived, messagesRedelivered, messagesSent, messagesLost, messagesDuplicate, messagesDeliveredUnprocessed, messagesUnreconciled } from '../common/metrics.js';
import { Ledger, buildRunId, reconcileP2P, reconcilePubSub } from '../common/dedup.js';
import { GlobalPacer, usaOrquestracaoDeVolume, resolveCadence, formatCadence } from './pacer.js';
import {
  createQueueMetrics,
  measureRedisClockOffset,
  recordInitialQueueTime,
  recordRecoveryQueueTime,
  formatClockCalibration,
  hostNowMs,
} from '../common/queue-time.js';
import {
  DEFAULT_BURST_CONCURRENCY,
  EmissionMarks,
  ReceptionMarks,
  FASE,
  RUN_STATUS,
  accountEmission,
  aggregateReception,
  computeDrain,
  sleep,
  summarizeEmission,
  summarizeReception,
  waitForPubSubCompletion,
  waitForStreamsCompletion,
} from './burst.js';
import {
  ConnectionDiagnostics,
  countChannelSubscribers,
  createConnectionHandle,
  setLegSupervisor,
  setRunDiagnostics,
  trackedDuplicate,
} from '../common/connection.js';
import { DEFAULT_LEG_DEADLINE_MS, LegSupervisor, encerrarCliente } from './leg.js';
import { produce } from '../p2p/producer.js';
import { setupGroup, consume } from '../p2p/consumer.js';
import { publish } from '../pubsub/publisher.js';
import { subscribe } from '../pubsub/subscriber.js';

// Divides `total` into `n` integer parts, distributing the remainder across the first parts.
function splitLoad(total, n) {
  const base = Math.floor(total / n);
  const remainder = total % n;
  return Array.from({ length: n }, (_, i) => base + (i < remainder ? 1 : 0));
}

// Reads the current value of a Prometheus counter for a specific label combination,
// without resetting or mutating it — used by C5 to observe sent/received progress
// mid-run (e.g. around a simulated failure window) without needing subscribe()/
// publish() to expose any new return value.
async function readCounterValue(counter, labels) {
  const data = await counter.get();
  const entry = data.values.find((v) =>
    Object.keys(labels).every((key) => v.labels[key] === labels[key]),
  );
  return entry ? entry.value : 0;
}

// Fecha o balanço do P2P e publica o saldo não reconciliado. Saldo negativo
// (mais IDs únicos que enviadas) é anomalia: o Prometheus não aceita contador
// negativo, então ele aparece apenas no resumo — nunca é silenciado nem zerado.
function finishP2PReconciliation(scenarioId, { sent, groupLedger, abandonedLedger, lost = 0, conclusiva = true }) {
  const rec = reconcileP2P({
    conclusiva,
    sent,
    processed: groupLedger.events,
    unique: groupLedger.unique,
    repeats: groupLedger.repeats,
    lost,
    missingId: groupLedger.missingId,
    abandonedDeliveries: abandonedLedger.events,
    abandonedUnique: abandonedLedger.unique,
    repeatedIds: groupLedger.repeatedIds,
  });
  // Só publica saldo não reconciliado quando a corrida produziu balanço
  // fechável. Numa corrida interrompida o resíduo é "ainda não processado",
  // não uma falha de reconciliação — publicá-lo contaminaria a série.
  if (conclusiva && rec.unreconciled > 0) {
    messagesUnreconciled.inc({ model: 'p2p', scenario: scenarioId }, rec.unreconciled);
  }
  return rec;
}

// Serializa os acumuladores de tempo em fila para o resultado da corrida.
// Permite reportar contagem, média, mínimo e máximo por execução SEM depender
// de consulta posterior ao Prometheus; percentis continuam vindo do histograma.
function summarizeQueueMetrics(queueMetrics) {
  if (!queueMetrics) return null;
  return {
    initial: queueMetrics.initial.summary(),
    recovery: queueMetrics.recovery.summary(),
    clock: queueMetrics.clock,
  };
}

// Fecha o balanço do Pub/Sub por assinante. O denominador agregado é a
// oportunidade de entrega (publicadas × assinantes), nunca publicadas sozinhas.
function finishPubSubReconciliation(scenarioId, { published, subscribers, conclusiva = true }) {
  const rec = reconcilePubSub({ published, subscribers, conclusiva });
  const residual = rec.perSubscriber.reduce((sum, s) => sum + Math.max(0, s.unreconciled), 0);
  if (conclusiva && residual > 0) {
    messagesUnreconciled.inc({ model: 'pubsub', scenario: scenarioId }, residual);
  }
  return rec;
}

export async function runScenario(scenarioId) {
  const raw = readFileSync(`experiments/scenarios/${scenarioId}.json`, 'utf-8');
  const scenario = JSON.parse(raw);

  const { id, name, model, rate, duration, messageSize } = scenario;
  const runId = buildRunId();
  // C4B (rajada) e C4C (cadenciado) compartilham a MESMA orquestração de
  // volume. A única diferença é a cadência, resolvida logo abaixo.
  const isBurst = usaOrquestracaoDeVolume(scenario);
  // Lança se a configuração for contraditória (ex.: pattern 'burst' com
  // cadência declarada). Falhar aqui é melhor que rodar o controle errado.
  const cadencia = resolveCadence(scenario);
  // Em rajada o volume é explícito e INDEPENDENTE da duração. Os cenários
  // históricos não têm o campo `messages`, então continuam derivando de
  // rate × duration exatamente como antes.
  const totalMessages = scenario.messages ?? rate * duration;
  const timeoutMs = Math.ceil((duration ?? 0) * 1.5 * 1000);

  const sep = '='.repeat(60);
  console.log('\n' + sep);
  console.log(`TCC — ${name}`);
  console.log(sep);
  console.log(`Cenário:     ${id}`);
  if (isBurst) {
    if (cadencia) {
      console.log(`Padrão:      cadenciado (controle pareado à rajada, concorrência limitada)`);
      console.log(`Cadência:    ${cadencia.ratePerSecond} msg/s AGREGADO entre todos os emissores`);
      console.log(`             (intervalo nominal ${(1000 / cadencia.ratePerSecond).toFixed(3)} ms | emissão nominal ~${(totalMessages / cadencia.ratePerSecond).toFixed(0)}s)`);
    } else {
      console.log(`Padrão:      rajada (sem intervalo artificial, concorrência limitada)`);
    }
    console.log(`Concorrência:${String(scenario.burstConcurrency ?? DEFAULT_BURST_CONCURRENCY).padStart(4)} envios em voo por emissor`);
  } else {
    console.log(`Rate:        ${rate} msg/s`);
    console.log(`Duration:    ${duration}s`);
  }
  console.log(`Total msgs:  ${totalMessages} por modelo`);
  console.log(`MessageSize: ~${messageSize} bytes`);
  console.log(`Modelo:      ${model}`);
  console.log(`Run ID:      ${runId}`);
  if ((scenario.consumers ?? 1) > 1) console.log(`Consumers:   ${scenario.consumers}`);
  if ((scenario.subscribers ?? 1) > 1) console.log(`Subscribers: ${scenario.subscribers}`);
  console.log(sep);

  const server = startMetricsServer();
  await connect();
  const client = getClient();

  // Diagnóstico de conexões da corrida: garante listener de 'error' em todo
  // cliente duplicado e acumula o histórico de quedas/reconexões.
  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());

  const results = {};

  if (model === 'p2p' || model === 'both') {
    results.p2p = isBurst
      ? await runP2PBurst(client, scenario, { totalMessages, runId, diagnostics, cadencia })
      : await runP2P(client, scenario, { totalMessages, timeoutMs, runId });
  }

  if (model === 'pubsub' || model === 'both') {
    results.pubsub = isBurst
      ? await runPubSubBurst(client, scenario, { totalMessages, runId, diagnostics, cadencia })
      : await runPubSub(client, scenario, { totalMessages, timeoutMs, runId });
  }

  // Status da corrida: INTERROMPIDA se qualquer perna foi interrompida.
  const status = Object.values(results).some((r) => r?.status === RUN_STATUS.INTERROMPIDA)
    ? RUN_STATUS.INTERROMPIDA
    : RUN_STATUS.CONCLUIDA;

  printSummary(results, { status, diagnostics });

  return { server, status, results, diagnostics };
}

async function runP2P(client, scenario, { totalMessages, timeoutMs, runId }) {
  const { id, rate, duration, messageSize } = scenario;
  const numConsumers = scenario.consumers ?? 1;
  const numProducers = scenario.producers ?? 1;
  const stream = `tcc:p2p:${id}`;
  const group  = `${id}-group`;

  // Escopo de deduplicação do P2P: o grupo de consumidores. Um mid processado
  // por worker-1 e depois por worker-2 do mesmo grupo é processamento repetido,
  // independentemente de qual worker registrou primeiro.
  const groupLedger = new Ledger(`grupo:${group}`);
  // Entregues ao código consumidor via XREADGROUP e abandonadas ANTES do
  // processamento (C5). Diagnóstico do caminho de falha, fora do balanço.
  const abandonedLedger = new Ledger(`abandonadas:${group}`);

  // Tempo em fila: acumuladores por perna e calibração do desvio host↔Redis.
  // Exclusivo do P2P — runPubSub() não cria nem recebe esta estrutura.
  const queueMetrics = createQueueMetrics(id);

  const workerLabel = numConsumers === 1 ? '1 worker' : `${numConsumers} workers`;
  const producerPrefix = numProducers > 1 ? `${numProducers} producers → ` : '';
  console.log(`\n[P2P] Iniciando — ${totalMessages} msgs a ${rate} msg/s por ${duration}s | ${producerPrefix}${workerLabel}`);
  const wallStart = Date.now();

  await client.del(stream);
  await setupGroup(client, stream, group);

  // Medida ANTES da carga, com o enlace ocioso: o round-trip mínimo aqui é o
  // menor possível, e com ele a menor incerteza sobre o desvio de relógio.
  queueMetrics.clock = await measureRedisClockOffset(client);
  console.log(`[p2p] relógio — ${formatClockCalibration(queueMetrics.clock)}`);

  if (numConsumers === 1 && numProducers === 1) {
    // Single-producer, single-consumer path — delegates entirely to produce()/consume() (C1 behavior preserved)
    const [sentP2P, receivedP2P] = await Promise.all([
      produce(client, stream, totalMessages, { rate, scenario: id, messageSize, runId, emitterId: 'producer-1' }),
      consume(client, stream, group, 'worker-1', totalMessages, { scenario: id, timeoutMs, ledger: groupLedger, queueMetrics }),
    ]);

    const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);
    console.log(`[P2P] Concluído — ${sentP2P} enviadas | ${receivedP2P} recebidas | ${elapsed}s`);

    return {
      sent: sentP2P,
      received: receivedP2P,
      elapsed,
      reconciliation: finishP2PReconciliation(id, { sent: sentP2P, groupLedger, abandonedLedger }),
      queueTime: summarizeQueueMetrics(queueMetrics),
    };
  }

  // Producer side — static split across N producers, no coordination needed
  // (unlike consumers, producers never compete for the same messages).
  let producerNames = null;
  let producerTasks;
  if (numProducers === 1) {
    producerTasks = [produce(client, stream, totalMessages, { rate, scenario: id, messageSize, runId, emitterId: 'producer-1' })];
  } else {
    producerNames = Array.from({ length: numProducers }, (_, i) => `producer-${i + 1}`);
    const producerCounts = splitLoad(totalMessages, numProducers);
    const producerRate = rate / numProducers;
    producerTasks = producerNames.map((name, i) =>
      runProducer(client, stream, producerCounts[i], producerRate, id, messageSize, runId, name),
    );
  }

  // Consumer side — sharedState coordinates when all workers stop (C2 behavior preserved).
  // JavaScript is single-threaded: increments inside the synchronous inner loop
  // are safe without locks — no other coroutine can interleave mid-increment.
  const simulateFailure = scenario.simulateFailure === true;
  let workerNames = null;
  let consumerTasks;
  let recoveryTask = Promise.resolve(0);

  if (numConsumers === 1) {
    consumerTasks = [consume(client, stream, group, 'worker-1', totalMessages, { scenario: id, timeoutMs, ledger: groupLedger, queueMetrics })];
  } else {
    workerNames = Array.from({ length: numConsumers }, (_, i) => `worker-${i + 1}`);
    const sharedState = { total: 0, target: totalMessages };
    const logEvery = Math.max(1, Math.floor(totalMessages / 10));

    if (simulateFailure) {
      // C5: worker-1 is deliberately crashed mid-batch (after XREADGROUP, before XACK)
      // leaving pending entries in the group's PEL. worker-2+ keep consuming normally
      // via the unmodified runWorker() — the shared sharedState object is what lets
      // them notice the recovery sweep's contribution and stop at the right count,
      // with no changes needed to runWorker() itself.
      const failAtMs = wallStart + scenario.failureAt * 1000;
      const recoverAtMs = wallStart + (scenario.failureAt + scenario.failureDuration) * 1000;

      consumerTasks = [
        runFailingWorker(client, stream, group, workerNames[0], id, sharedState, logEvery, timeoutMs, failAtMs, groupLedger, abandonedLedger, queueMetrics),
        ...workerNames.slice(1).map(name =>
          runWorker(client, stream, group, name, id, sharedState, logEvery, timeoutMs, groupLedger, queueMetrics),
        ),
      ];
      recoveryTask = recoverPendingMessages(client, stream, group, workerNames[1], id, sharedState, recoverAtMs, groupLedger, queueMetrics);
    } else {
      consumerTasks = workerNames.map(name =>
        runWorker(client, stream, group, name, id, sharedState, logEvery, timeoutMs, groupLedger, queueMetrics),
      );
    }
  }

  const [producerCounts, consumerCounts, recoveredCount] = await Promise.all([
    Promise.all(producerTasks),
    Promise.all(consumerTasks),
    recoveryTask,
  ]);

  const sentP2P = producerCounts.reduce((sum, n) => sum + n, 0);
  const receivedP2P = consumerCounts.reduce((sum, n) => sum + n, 0) + recoveredCount;
  const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);

  console.log(`[P2P] Concluído — ${sentP2P} enviadas | ${receivedP2P} recebidas | ${elapsed}s`);

  const result = { sent: sentP2P, received: receivedP2P, elapsed };
  if (producerNames) {
    result.producers = Object.fromEntries(producerNames.map((name, i) => [name, producerCounts[i]]));
  }
  if (workerNames) {
    result.workers = Object.fromEntries(workerNames.map((name, i) => [name, consumerCounts[i]]));
  }
  if (simulateFailure) {
    const pendingSummary = await client.xPending(stream, group);
    result.redelivered = recoveredCount;
    result.lost = 0;
    result.pendingFinal = pendingSummary.pending;
    result.recoveredMessages = recoveredCount;
  }
  result.reconciliation = finishP2PReconciliation(id, {
    sent: sentP2P,
    groupLedger,
    abandonedLedger,
    lost: result.lost ?? 0,
  });
  result.queueTime = summarizeQueueMetrics(queueMetrics);
  return result;
}

// Worker coroutine for multi-consumer P2P.
// Uses a shared mutable object so all workers stop as soon as the aggregate
// received count reaches the target — avoiding individual-count deadlocks.
async function runWorker(client, streamName, groupName, workerName, scenario, sharedState, logEvery, timeoutMs, ledger = null, queueMetrics = null) {
  const { client: workerClient, conn } = trackedDuplicate(client, {
    component: `p2p:${workerName}`, model: 'p2p', scenario,
  });
  await workerClient.connect();

  const deadline = Date.now() + timeoutMs;
  let received = 0;

  try {
    while (sharedState.total < sharedState.target) {
      if (Date.now() > deadline) {
        console.warn(`[p2p:${workerName}] timeout — ${received} mensagens recebidas`);
        break;
      }

      const results = await workerClient.xReadGroup(
        groupName,
        workerName,
        [{ key: streamName, id: '>' }],
        { COUNT: 10, BLOCK: 1000 },
      );

      if (!results) continue;

      for (const { messages } of results) {
        for (const { id, message } of messages) {
          // Marco de início do processamento, no relógio do host (sub-ms).
          const processingStartMs = hostNowMs();
          const data = JSON.parse(message.payload);
          const latencySeconds = (performance.now() - data.timestamp) / 1000;

          messageLatency.observe({ model: 'p2p', scenario }, latencySeconds);
          messagesReceived.inc({ model: 'p2p', scenario });
          // Processamento registrado — evento deduplicado no escopo do grupo.
          const firstProcessing = ledger ? ledger.record(data.mid) : true;
          if (!firstProcessing) {
            messagesDuplicate.inc({ model: 'p2p', scenario });
          }
          // Espera inicial só no PRIMEIRO processamento observado.
          if (firstProcessing) {
            recordInitialQueueTime(queueMetrics, id, processingStartMs);
          }
          await workerClient.xAck(streamName, groupName, id);

          received++;
          sharedState.total++;

          if (sharedState.total % logEvery === 0 || sharedState.total === sharedState.target) {
            console.log(`[p2p:${workerName}] ${Math.round((sharedState.total / sharedState.target) * 100)}% (${sharedState.total}/${sharedState.target})`);
          }

          if (sharedState.total >= sharedState.target) break;
        }
        if (sharedState.total >= sharedState.target) break;
      }
    }
  } finally {
    if (conn) conn.markIntentionalClose();
    await workerClient.quit();
  }

  return received;
}

// Failing worker coroutine for C5 (simulateFailure). Reads a batch via XREADGROUP
// exactly like runWorker(), but once failAtMs has passed, abandons that batch
// without ACKing it — leaving it pending in the group's PEL — and disconnects,
// simulating a crash mid-processing. Never increments messagesReceived/latency
// for the abandoned batch: those messages only count once recovered.
async function runFailingWorker(client, streamName, groupName, workerName, scenario, sharedState, logEvery, timeoutMs, failAtMs, ledger = null, abandonedLedger = null, queueMetrics = null) {
  const { client: workerClient, conn } = trackedDuplicate(client, {
    component: `p2p:${workerName}`, model: 'p2p', scenario,
  });
  await workerClient.connect();

  const deadline = Date.now() + timeoutMs;
  let received = 0;

  try {
    while (sharedState.total < sharedState.target) {
      if (Date.now() > deadline) {
        console.warn(`[p2p:${workerName}] timeout — ${received} mensagens recebidas`);
        break;
      }

      const results = await workerClient.xReadGroup(
        groupName,
        workerName,
        [{ key: streamName, id: '>' }],
        { COUNT: 10, BLOCK: 1000 },
      );

      if (!results) continue;

      if (Date.now() >= failAtMs) {
        // Entregue ao código consumidor, mas abandonado ANTES do processamento:
        // nada é registrado no ledger do grupo, de modo que a recuperação
        // posterior será o PRIMEIRO processamento destes mids — não repetição.
        let abandoned = 0;
        for (const { messages } of results) {
          for (const { message } of messages) {
            let mid;
            try { mid = JSON.parse(message.payload).mid; } catch { mid = undefined; }
            if (abandonedLedger) abandonedLedger.record(mid);
            messagesDeliveredUnprocessed.inc({ model: 'p2p', scenario });
            abandoned++;
          }
        }
        console.warn(`[p2p:${workerName}] falha simulada — abandonando lote de ${abandoned} mensagens sem XACK`);
        break;
      }

      for (const { messages } of results) {
        for (const { id, message } of messages) {
          // Marco de início do processamento, no relógio do host (sub-ms).
          const processingStartMs = hostNowMs();
          const data = JSON.parse(message.payload);
          const latencySeconds = (performance.now() - data.timestamp) / 1000;

          messageLatency.observe({ model: 'p2p', scenario }, latencySeconds);
          messagesReceived.inc({ model: 'p2p', scenario });
          // Processamento registrado — evento deduplicado no escopo do grupo.
          const firstProcessing = ledger ? ledger.record(data.mid) : true;
          if (!firstProcessing) {
            messagesDuplicate.inc({ model: 'p2p', scenario });
          }
          // Espera inicial só no PRIMEIRO processamento observado.
          if (firstProcessing) {
            recordInitialQueueTime(queueMetrics, id, processingStartMs);
          }
          await workerClient.xAck(streamName, groupName, id);

          received++;
          sharedState.total++;

          if (sharedState.total % logEvery === 0 || sharedState.total === sharedState.target) {
            console.log(`[p2p:${workerName}] ${Math.round((sharedState.total / sharedState.target) * 100)}% (${sharedState.total}/${sharedState.target})`);
          }

          if (sharedState.total >= sharedState.target) break;
        }
        if (sharedState.total >= sharedState.target) break;
      }
    }
  } finally {
    if (conn) conn.markIntentionalClose();
    await workerClient.quit();
  }

  console.log(`[p2p:${workerName}] encerrado após falha simulada — ${received} mensagens processadas antes da queda`);

  return received;
}

// One-shot recovery sweep for C5. Waits until the failure window has passed, then
// reclaims whatever runFailingWorker() left pending in the PEL via XAUTOCLAIM,
// reassigning it to a healthy worker's consumer identity and ACKing it. A single
// sweep is enough — the abandoned batch is bounded by XREADGROUP's own COUNT (10),
// never by the full failure window's message volume (unlike Pub/Sub's loss).
async function recoverPendingMessages(client, streamName, groupName, recoveryConsumer, scenario, sharedState, recoverAtMs, ledger = null, queueMetrics = null) {
  const { client: recoveryClient, conn } = trackedDuplicate(client, {
    component: `p2p:recuperacao:${recoveryConsumer}`, model: 'p2p', scenario,
  });
  await recoveryClient.connect();

  const waitMs = recoverAtMs - Date.now();
  if (waitMs > 0) {
    await new Promise((resolve) => setTimeout(resolve, waitMs));
  }

  let recovered = 0;

  try {
    // minIdleTime=1000ms: the abandoned batch has been idle since failAtMs (tens of
    // seconds by the time this sweep runs), while messages actively being read and
    // ACKed by a healthy worker are idle for only single-digit milliseconds — 1s is
    // a safe, simple threshold that can't accidentally reclaim in-flight messages.
    const { messages } = await recoveryClient.xAutoClaim(
      streamName, groupName, recoveryConsumer, 1000, '0-0', { COUNT: 100 },
    );

    for (const entry of messages) {
      if (!entry) continue; // tombstoned entry (deleted from the stream) — nothing to recover

      const { id, message } = entry;
      const processingStartMs = hostNowMs();
      const data = JSON.parse(message.payload);
      const latencySeconds = (performance.now() - data.timestamp) / 1000;

      messageLatency.observe({ model: 'p2p', scenario }, latencySeconds);
      messagesReceived.inc({ model: 'p2p', scenario });
      messagesRedelivered.inc({ model: 'p2p', scenario });
      // Recuperação via XAUTOCLAIM. Se este mid nunca tinha sido processado
      // (abandono antes do processamento), este é o primeiro processamento. Se
      // já tinha, é processamento repetido e conta como tal.
      if (ledger && !ledger.record(data.mid)) {
        messagesDuplicate.inc({ model: 'p2p', scenario });
      }
      // Tudo que passa pelo XAUTOCLAIM vai para o histograma de recuperação,
      // NUNCA para o de espera inicial — mesmo sendo o primeiro processamento
      // deste mid. Misturar os dois contaminaria a espera inicial com a janela
      // de falha artificial.
      recordRecoveryQueueTime(queueMetrics, id, processingStartMs);
      await recoveryClient.xAck(streamName, groupName, id);

      recovered++;
      sharedState.total++;
    }
  } finally {
    if (conn) conn.markIntentionalClose();
    await recoveryClient.quit();
  }

  console.log(`[p2p:recovery] ${recovered} mensagens recuperadas via XAUTOCLAIM`);

  return recovered;
}

// Producer coroutine for multi-producer P2P.
// Each producer gets a static, non-overlapping slice of totalMessages — no
// coordination needed between producers, unlike the shared-target consumer side.
async function runProducer(client, streamName, count, rate, scenario, messageSize, runId, emitterId) {
  const { client: producerClient, conn } = trackedDuplicate(client, {
    component: `p2p:${emitterId}`, model: 'p2p', scenario,
  });
  await producerClient.connect();

  try {
    return await produce(producerClient, streamName, count, { rate, scenario, messageSize, runId, emitterId });
  } finally {
    if (conn) conn.markIntentionalClose();
    await producerClient.quit();
  }
}

async function runPubSub(client, scenario, { totalMessages, timeoutMs, runId }) {
  const { id, rate, duration, messageSize } = scenario;
  const numSubscribers = scenario.subscribers ?? 1;
  const numPublishers = scenario.producers ?? 1;
  const channel = `tcc:pubsub:${id}`;
  const simulateFailure = scenario.simulateFailure === true;

  const subLabel = numSubscribers === 1 ? '1 subscriber' : `${numSubscribers} subscribers`;
  const publisherPrefix = numPublishers > 1 ? `${numPublishers} publishers → ` : '';
  console.log(`\n[Pub/Sub] Iniciando — ${totalMessages} msgs a ${rate} msg/s por ${duration}s | ${publisherPrefix}${subLabel}`);
  const wallStart = Date.now();

  if (simulateFailure) {
    // C5: dedicated path — a single subscriber is deliberately disconnected for
    // failureDuration seconds. C1/C3/C4 never set simulateFailure, so they never
    // reach this branch and the paths below remain completely unaffected.
    return runPubSubWithFailure(client, scenario, { totalMessages, timeoutMs, channel, wallStart, runId });
  }

  // Escopo de deduplicação do Pub/Sub: o assinante. Um ledger por assinante —
  // o mesmo mid chegando a assinantes diferentes é fan-out, nunca duplicação.
  const subscriberLabels = Array.from({ length: numSubscribers }, (_, i) => `subscriber-${i + 1}`);
  const subscriberLedgers = subscriberLabels.map((name) => new Ledger(`assinante:${name}`));

  if (numSubscribers === 1 && numPublishers === 1) {
    // Single-publisher, single-subscriber path — delegates entirely to subscribe()/publish() (C1 behavior preserved)
    const { done, unsubscribe } = await subscribe(client, channel, totalMessages, { scenario: id, timeoutMs, ledger: subscriberLedgers[0] });
    const sentPubSub = await publish(client, channel, totalMessages, { rate, scenario: id, messageSize, runId, emitterId: 'publisher-1' });
    const receivedPubSub = await done;
    await unsubscribe();

    const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);
    console.log(`[Pub/Sub] Concluído — ${sentPubSub} enviadas | ${receivedPubSub} recebidas | ${elapsed}s`);

    return {
      sent: sentPubSub,
      received: receivedPubSub,
      elapsed,
      reconciliation: finishPubSubReconciliation(id, {
        published: sentPubSub,
        subscribers: [{ name: subscriberLabels[0], ledger: subscriberLedgers[0] }],
      }),
    };
  }

  // Subscriber side — 1 or many (fan-out, C3 behavior preserved when numSubscribers > 1).
  // subscribe() only resolves after Redis confirms the SUBSCRIBE — safe to publish
  // only after every subscriber (1 or many) is ready, regardless of publisher count.
  let subscriberNames = null;
  let subs;
  if (numSubscribers === 1) {
    subs = [await subscribe(client, channel, totalMessages, { scenario: id, timeoutMs, ledger: subscriberLedgers[0] })];
  } else {
    subscriberNames = subscriberLabels;
    subs = await Promise.all(
      subscriberLabels.map((name, i) => subscribe(client, channel, totalMessages, { scenario: id, timeoutMs, ledger: subscriberLedgers[i] })),
    );
  }

  // Publisher side — static split across N publishers, no coordination needed
  // (mirrors the P2P producer side — publishers never compete for the same messages).
  let publisherNames = null;
  let publisherTasks;
  if (numPublishers === 1) {
    publisherTasks = [publish(client, channel, totalMessages, { rate, scenario: id, messageSize, runId, emitterId: 'publisher-1' })];
  } else {
    publisherNames = Array.from({ length: numPublishers }, (_, i) => `publisher-${i + 1}`);
    const publisherCounts = splitLoad(totalMessages, numPublishers);
    const publisherRate = rate / numPublishers;
    publisherTasks = publisherNames.map((name, i) =>
      runPublisher(client, channel, publisherCounts[i], publisherRate, id, messageSize, runId, name),
    );
  }

  const [publisherCounts, receivedCounts] = await Promise.all([
    Promise.all(publisherTasks),
    Promise.all(subs.map((s) => s.done)),
  ]);
  await Promise.all(subs.map((s) => s.unsubscribe()));

  const sentPubSub = publisherCounts.reduce((sum, n) => sum + n, 0);
  const receivedPubSub = receivedCounts.reduce((sum, n) => sum + n, 0);
  const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);

  const aggregateSuffix = subscriberNames ? ' (agregado)' : '';
  console.log(`[Pub/Sub] Concluído — ${sentPubSub} enviadas | ${receivedPubSub} recebidas${aggregateSuffix} | ${elapsed}s`);

  const result = { sent: sentPubSub, received: receivedPubSub, elapsed };
  if (publisherNames) {
    result.publishers = Object.fromEntries(publisherNames.map((name, i) => [name, publisherCounts[i]]));
  }
  if (subscriberNames) {
    result.subscribers = Object.fromEntries(subscriberNames.map((name, i) => [name, receivedCounts[i]]));
    result.expectedPerSubscriber = totalMessages;
  }
  result.reconciliation = finishPubSubReconciliation(id, {
    published: sentPubSub,
    subscribers: subscriberLabels.map((name, i) => ({ name, ledger: subscriberLedgers[i] })),
  });
  return result;
}

// C5 (simulateFailure) Pub/Sub path: a single subscriber is forcibly disconnected
// for failureDuration seconds, while the publisher keeps publishing uninterrupted.
// Messages published during that window are permanently lost — Pub/Sub has no
// persistence and no redelivery, unlike the P2P/Streams side of C5.
//
// `lost` is measured as the delta of the live tcc_messages_sent_total counter
// between disconnect and reconnect (readCounterValue), not assumed from
// rate × failureDuration — subscribe()/publish() expose no API for in-progress
// counts, so reading the already-exported Prometheus counters directly is how
// this avoids touching subscriber.js/publisher.js.
async function runPubSubWithFailure(client, scenario, { totalMessages, timeoutMs, channel, wallStart, runId }) {
  const { id, rate, messageSize } = scenario;
  // Um único assinante lógico que desconecta e reconecta: os dois subscribe()
  // compartilham o MESMO ledger, senão a reconexão zeraria a identidade e a
  // reconciliação por assinante perderia o sentido.
  const subscriberLedger = new Ledger('assinante:subscriber-1');
  const failAtMs = wallStart + scenario.failureAt * 1000;
  const recoverAtMs = wallStart + (scenario.failureAt + scenario.failureDuration) * 1000;

  // Phase 1: subscribe before publish starts (same ordering guarantee as C1/C3/C4).
  // We never await its `done` — we deliberately disconnect before expectedCount.
  const first = await subscribe(client, channel, totalMessages, { scenario: id, timeoutMs, ledger: subscriberLedger });
  const sentPromise = publish(client, channel, totalMessages, { rate, scenario: id, messageSize, runId, emitterId: 'publisher-1' });

  const toFailMs = failAtMs - Date.now();
  if (toFailMs > 0) await new Promise((resolve) => setTimeout(resolve, toFailMs));

  const sentAtDisconnect = await readCounterValue(messagesSent, { model: 'pubsub', scenario: id });
  const receivedBeforeFailure = await readCounterValue(messagesReceived, { model: 'pubsub', scenario: id });
  await first.unsubscribe();
  console.warn(`[pubsub:subscriber] falha simulada — desconectado em ${scenario.failureAt}s (${receivedBeforeFailure} recebidas até aqui)`);

  const toRecoverMs = recoverAtMs - Date.now();
  if (toRecoverMs > 0) await new Promise((resolve) => setTimeout(resolve, toRecoverMs));

  const sentAtReconnect = await readCounterValue(messagesSent, { model: 'pubsub', scenario: id });
  const lost = Math.max(0, sentAtReconnect - sentAtDisconnect);
  messagesLost.inc({ model: 'pubsub', scenario: id }, lost);
  console.warn(`[pubsub:subscriber] reconectando em ${scenario.failureAt + scenario.failureDuration}s — ${lost} mensagens perdidas durante a falha`);

  // Phase 2: fresh subscriber, expecting only what's left to be published from here on.
  const remainingAfterReconnect = Math.max(0, totalMessages - sentAtReconnect);
  const second = await subscribe(client, channel, remainingAfterReconnect, { scenario: id, timeoutMs, ledger: subscriberLedger });

  const [sentPubSub, receivedAfterReconnect] = await Promise.all([sentPromise, second.done]);
  await second.unsubscribe();

  const receivedPubSub = receivedBeforeFailure + receivedAfterReconnect;
  const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);

  console.log(`[Pub/Sub] Concluído — ${sentPubSub} enviadas | ${receivedPubSub} recebidas | ${lost} perdidas | ${elapsed}s`);

  return {
    sent: sentPubSub,
    received: receivedPubSub,
    elapsed,
    lost,
    redelivered: 0,
    failureWindow: `${scenario.failureAt}s–${scenario.failureAt + scenario.failureDuration}s`,
    receivedBeforeFailure,
    receivedAfterReconnect,
    sentAtDisconnect,
    sentAtReconnect,
    // A perda medida entra no balanço como grandeza própria. O saldo residual
    // NÃO é reclassificado como perda por desconexão: ele aparece separado.
    reconciliation: finishPubSubReconciliation(id, {
      published: sentPubSub,
      subscribers: [{ name: 'subscriber-1', ledger: subscriberLedger, lost }],
    }),
  };
}

// Publisher coroutine for multi-publisher Pub/Sub.
// Each publisher gets a static, non-overlapping slice of totalMessages — no
// coordination needed between publishers, mirroring the P2P producer side.
async function runPublisher(client, channel, count, rate, scenario, messageSize, runId, emitterId) {
  const { client: publisherClient, conn } = trackedDuplicate(client, {
    component: `pubsub:${emitterId}`, model: 'pubsub', scenario,
  });
  await publisherClient.connect();

  try {
    return await publish(publisherClient, channel, count, { rate, scenario, messageSize, runId, emitterId });
  } finally {
    if (conn) conn.markIntentionalClose();
    await publisherClient.quit();
  }
}

// Resumo de reconciliação. Usa sempre grandezas de mesmo denominador e nunca
// reclassifica saldo residual como perda. Se a conta não fecha, diz isso.
// Resumo do tempo em fila, impresso só para o P2P. Mantém espera inicial e
// recuperação em blocos separados e sempre mostra a calibração de relógio, para
// que o erro sistemático da subtração entre dois relógios possa ser limitado.
export function printQueueTime(r) {
  const q = r.queueTime;
  if (!q) return;

  const ms = (s) => (s === null || s === undefined ? '—' : `${(s * 1000).toFixed(3)}ms`);

  console.log('         --- tempo em fila (P2P/Streams) ---');
  console.log(`         ${formatClockCalibration(q.clock)}`);

  const i = q.initial;
  console.log(`         espera inicial: ${i.count} amostras | média ${ms(i.meanSeconds)} | mín ${ms(i.minSeconds)} | máx ${ms(i.maxSeconds)}`);
  if (i.negatives > 0) {
    console.log(`           *** ${i.negatives} amostra(s) NEGATIVA(S) descartada(s) do histograma (pior: ${ms(i.worstNegativeSeconds)}) — desvio de relógio, não espera ***`);
  }
  if (i.invalid > 0) {
    console.log(`           ${i.invalid} amostra(s) descartada(s) por ID de entrada ilegível`);
  }

  const rec = q.recovery;
  if (rec.count > 0 || rec.negatives > 0 || rec.invalid > 0) {
    console.log(`         até recuperação (XAUTOCLAIM): ${rec.count} amostras | média ${ms(rec.meanSeconds)} | mín ${ms(rec.minSeconds)} | máx ${ms(rec.maxSeconds)}`);
    if (rec.negatives > 0) {
      console.log(`           *** ${rec.negatives} amostra(s) NEGATIVA(S) descartada(s) (pior: ${ms(rec.worstNegativeSeconds)}) ***`);
    }
    if (rec.invalid > 0) {
      console.log(`           ${rec.invalid} amostra(s) descartada(s) por ID de entrada ilegível`);
    }
  }

  console.log('         nota: t_inserção vem do ID do stream (relógio do Redis, truncado a 1ms,');
  console.log('               o que superestima a espera em até 1ms); t_processamento vem do host.');
}

// =====================================================================
// MODO RAJADA (burst) — complementar ao C4 cadenciado, nunca substituto.
// Caminhos próprios: runP2P()/runPubSub() cadenciados ficam intocados.
// =====================================================================

// Worker de rajada. Mesmas observações do worker cadenciado (latência,
// recebimento, ledger, duplicação, tempo em fila, XACK), mas com regra de
// parada própria: roda até o orquestrador sinalizar conclusão ou até o limite
// explícito de drenagem. Lê em lotes maiores porque sob backlog um COUNT
// pequeno mediria round-trip de cliente, não a drenagem do sistema.
async function runBurstWorker(client, streamName, groupName, workerName, scenario, state, ledger, queueMetrics, receptionMarks, readBatch) {
  const { client: workerClient, conn } = trackedDuplicate(client, {
    component: `p2p:rajada:${workerName}`, model: 'p2p', scenario,
  });
  await workerClient.connect();

  let processadas = 0;

  try {
    while (!state.stop && (!state.gate || state.gate.aberto) && performance.now() < state.deadlineAt) {
      const results = await workerClient.xReadGroup(
        groupName,
        workerName,
        [{ key: streamName, id: '>' }],
        { COUNT: readBatch, BLOCK: 200 },
      );

      // Uma leitura bem-sucedida após reconexão é evidência de que o consumo
      // voltou a funcionar — o socket aberto, sozinho, não seria.
      if (conn) conn.confirmFunctional('xReadGroup-bem-sucedido');

      if (!results) continue;
      // Portão fechado após a leitura: nada mais e contabilizado.
      if (state.gate && !state.gate.aberto) break;

      for (const { messages } of results) {
        for (const { id, message } of messages) {
          if (state.gate && !state.gate.aberto) break;
          const processingStartMs = hostNowMs();
          const data = JSON.parse(message.payload);
          const latencySeconds = (performance.now() - data.timestamp) / 1000;

          messageLatency.observe({ model: 'p2p', scenario }, latencySeconds);
          messagesReceived.inc({ model: 'p2p', scenario });
          const firstProcessing = ledger ? ledger.record(data.mid) : true;
          if (!firstProcessing) {
            messagesDuplicate.inc({ model: 'p2p', scenario });
          }
          if (firstProcessing) {
            recordInitialQueueTime(queueMetrics, id, processingStartMs);
          }

          // A mensagem JÁ foi processada neste ponto. O contador do worker é
          // incrementado aqui, junto com messagesReceived e com o registro no
          // ledger, e ANTES do XACK.
          //
          // Por quê: o XACK é um `await`, ou seja, um ponto de suspensão. Com o
          // incremento depois dele, uma interrupção da perna (prazo esgotado,
          // conexão destruída) fazia o XACK rejeitar e a mensagem contava no
          // ledger mas não no retorno do worker — era a origem da divergência
          // "570 processadas no cabeçalho × 571 IDs únicos na reconciliação".
          // Em corrida concluída os dois números já coincidiam; a correção não
          // altera nenhum resultado conclusivo nem a semântica dos contadores.
          //
          // O XACK continua depois do registro, de propósito: processar sem
          // confirmar é exatamente o caminho que gera reentrega e reprocessamento
          // — o fenômeno que a Etapa 1 mede.
          if (receptionMarks) receptionMarks.mark();
          processadas++;
          state.processed++;

          await workerClient.xAck(streamName, groupName, id);
        }
      }
    }
  } catch (erro) {
    // O worker NÃO propaga: registra a falha e devolve o parcial, para que a
    // corrida possa ser fechada com as evidências já coletadas.
    state.falhas.push({
      fase: FASE.DRENAGEM, componente: workerName,
      mensagem: erro?.message ?? String(erro), processadasAteAqui: processadas,
    });
    console.warn(`[p2p:rajada:${workerName}] falha no processamento: ${erro?.message ?? erro}`);
  } finally {
    // Fechamento com prazo: quit() travaria se o Redis sumiu.
    await encerrarCliente(workerClient, conn, { graceMs: 1000 });
  }

  return processadas;
}

async function runP2PBurst(client, scenario, { totalMessages, runId, diagnostics, cadencia = null }) {
  const { id, messageSize } = scenario;
  const numProducers = scenario.producers ?? 1;
  const numConsumers = scenario.consumers ?? 1;
  const concurrency = scenario.burstConcurrency ?? DEFAULT_BURST_CONCURRENCY;
  const readBatch = scenario.burstReadBatch ?? 100;
  const drainTimeoutMs = scenario.drainTimeoutMs ?? 60_000;
  const legDeadlineMs = scenario.legDeadlineMs ?? DEFAULT_LEG_DEADLINE_MS;
  const stream = `tcc:p2p:${id}`;
  const group  = `${id}-group`;

  const groupLedger = new Ledger(`grupo:${group}`);
  const abandonedLedger = new Ledger(`abandonadas:${group}`);
  const queueMetrics = createQueueMetrics(id);
  const emission = new EmissionMarks();
  const reception = new ReceptionMarks();

  // Prazo da perna ARMADO ANTES de qualquer I/O — inclusive antes do connect()
  // do cliente de controle, que também pode travar com o Redis fora.
  const perna = new LegSupervisor({ nome: `p2p:${id}`, model: 'p2p', scenario: id, deadlineMs: legDeadlineMs, diagnostics });
  setLegSupervisor(perna);
  perna.armar();

  // UM agendador para TODOS os produtores desta perna. A taxa nominal é do
  // agregado: compartilhar a instância é o que impede que ela seja multiplicada
  // pelo número de emissores.
  const pacer = cadencia
    ? new GlobalPacer({ nominalRatePerSecond: cadencia.ratePerSecond, gate: perna })
    : null;

  const state = { processed: 0, stop: false, deadlineAt: Infinity, falhas: [], gate: perna };
  let workerTasks = [];
  let workerNames = [];
  let fase = FASE.PREPARACAO;
  let status = RUN_STATUS.CONCLUIDA;
  let completion = { reason: 'nao-alcancado', pending: null };
  let naoEnviadasEmissao = 0;
  let incertasEmissao = 0;
  let ctrl = null;

  console.log(`\n[P2P] ${pacer ? 'CADENCIADO' : 'RAJADA'} — ${totalMessages} msgs | ${numProducers} producer(es), até ${concurrency} em voo cada → ${numConsumers} worker(s)`);
  if (pacer) console.log(`[P2P] cadência global: ${pacer.nominalRatePerSecond} msg/s no agregado dos ${numProducers} produtor(es) — intervalo nominal ${pacer.intervalMs.toFixed(3)} ms`);
  console.log(`[P2P] prazo da perna: ${(legDeadlineMs / 1000).toFixed(0)}s (cobre preparação, emissão, drenagem e encerramento)`);
  const wallStart = Date.now();

  try {
    // Cliente de CONTROLE próprio da perna. O cliente principal da corrida
    // nunca é usado em operação bloqueante aqui: ele é compartilhado com a
    // outra perna e não pode ser destruído por prazo.
    const ctrlDup = trackedDuplicate(client, { component: `p2p:controle:${id}`, model: 'p2p', scenario: id });
    ctrl = ctrlDup.client;
    await ctrl.connect();

    await ctrl.del(stream);
    await setupGroup(ctrl, stream, group);
    queueMetrics.clock = await measureRedisClockOffset(ctrl);
    console.log(`[p2p] relógio — ${formatClockCalibration(queueMetrics.clock)}`);

    workerNames = Array.from({ length: numConsumers }, (_, i) => `worker-${i + 1}`);
    workerTasks = workerNames.map((name) =>
      runBurstWorker(client, stream, group, name, id, state, groupLedger, queueMetrics, reception, readBatch),
    );
    await sleep(150);
    console.log(`[p2p] ${numConsumers} worker(s) prontos — liberando emissores`);

    fase = FASE.EMISSAO;
    const producerCounts = splitLoad(totalMessages, numProducers);
    const producerNames = Array.from({ length: numProducers }, (_, i) => `producer-${i + 1}`);

    const resultados = await Promise.allSettled(
      producerNames.map(async (name, i) => {
        const { client: producerClient, conn } = trackedDuplicate(client, {
          component: `p2p:rajada:${name}`, model: 'p2p', scenario: id,
        });
        await producerClient.connect();
        try {
          return await produce(producerClient, stream, producerCounts[i], {
            scenario: id, messageSize, runId, emitterId: name,
            burst: true, burstConcurrency: concurrency, marks: emission, gate: perna,
            pacer,
          });
        } finally {
          await encerrarCliente(producerClient, conn, { graceMs: 1000 });
        }
      }),
    );

    for (const r of resultados) {
      if (r.status === 'rejected') {
        const e = r.reason;
        naoEnviadasEmissao += (e?.naoEnviadas ?? 0);
        incertasEmissao += (e?.incertas ?? (e?.naoEnviadas === undefined ? 1 : 0));
        state.falhas.push({
          fase: FASE.EMISSAO,
          componente: e?.emitterId ?? 'emissor-desconhecido',
          naoEnviadas: e?.naoEnviadas ?? null,
          incertas: e?.incertas ?? null,
          mensagem: e?.message ?? String(e),
          causa: e?.causa?.message ?? null,
          confirmadasAteAqui: e?.confirmadas ?? null,
        });
      }
    }
    if (naoEnviadasEmissao + incertasEmissao > 0) status = RUN_STATUS.INTERROMPIDA;

    fase = FASE.DRENAGEM;
    if (perna.aberto) {
      state.deadlineAt = performance.now() + drainTimeoutMs;
      completion = await waitForStreamsCompletion({
        client: ctrl, stream, group, ledger: groupLedger,
        expected: emission.confirmedCount, deadlineAt: state.deadlineAt,
      });
    } else {
      completion = { reason: 'prazo-da-perna-esgotado', pending: null };
    }
  } catch (erro) {
    status = RUN_STATUS.INTERROMPIDA;
    state.falhas.push({ fase, componente: 'runP2PBurst', mensagem: erro?.message ?? String(erro) });
    console.warn(`[P2P] rajada interrompida na fase ${fase}: ${erro?.message ?? erro}`);
  } finally {
    fase = FASE.ENCERRAMENTO;
    state.stop = true;
    await Promise.allSettled(workerTasks);
    if (perna.aberto) {
      await encerrarCliente(ctrl, null, { graceMs: 1000 });
      perna.desarmar();
    }
    setLegSupervisor(null);
  }

  const workerCounts = await Promise.all(workerTasks.map((p) => p.then((v) => v, () => 0)));

  if (perna.expirado) {
    status = RUN_STATUS.INTERROMPIDA;
    completion = { reason: perna.motivo, pending: completion.pending };
    state.falhas.push({ fase, componente: `perna:p2p:${id}`, mensagem: `prazo de ${(legDeadlineMs / 1000).toFixed(0)}s esgotado — conexões da perna destruídas para desbloquear operações pendentes` });
  }
  if (state.falhas.length > 0) status = RUN_STATUS.INTERROMPIDA;

  const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);
  const receivedP2P = workerCounts.reduce((sum, n) => sum + n, 0);
  const contabilidade = accountEmission({
    planejadas: totalMessages, marks: emission,
    naoEnviadas: naoEnviadasEmissao, incertas: incertasEmissao,
  });
  const conclusiva = status === RUN_STATUS.CONCLUIDA && contabilidade.desconhecidas === 0;

  console.log(`[P2P] Rajada ${status === RUN_STATUS.CONCLUIDA ? 'concluída' : 'INTERROMPIDA'} — ${contabilidade.confirmadas} confirmadas | ${receivedP2P} processadas | ${elapsed}s | motivo: ${completion.reason}`);

  return {
    status,
    sent: contabilidade.confirmadas,
    received: receivedP2P,
    elapsed,
    workers: Object.fromEntries(workerNames.map((name, i) => [name, workerCounts[i] ?? 0])),
    reconciliation: finishP2PReconciliation(id, {
      sent: contabilidade.confirmadas, groupLedger, abandonedLedger, conclusiva,
    }),
    // Com operações de resultado desconhecido a conta NÃO pode ser apresentada
    // como exata: não se sabe quantas realmente entraram no stream.
    reconciliationRessalva: contabilidade.desconhecidas > 0
      ? `${contabilidade.desconhecidas} operação(ões) de resultado DESCONHECIDO — a reconciliação abaixo NÃO é exata`
      : null,
    queueTime: summarizeQueueMetrics(queueMetrics),
    burst: {
      pattern: pacer ? 'paced' : 'burst',
      cadencia: pacer ? pacer.snapshot() : null,
      concurrency,
      readBatch,
      drainTimeoutMs,
      fase,
      contabilidade,
      emission: summarizeEmission(emission),
      reception: summarizeReception(reception),
      drain: computeDrain(emission, reception),
      completionReason: completion.reason,
      pendingFinal: completion.pending,
      uniqueProcessed: groupLedger.unique,
      falhas: state.falhas,
      perna: perna.snapshot(),
      conexoes: diagnostics ? diagnostics.snapshot() : null,
    },
  };
}

async function runPubSubBurst(client, scenario, { totalMessages, runId, diagnostics, cadencia = null }) {
  const { id, messageSize } = scenario;
  const numPublishers = scenario.producers ?? 1;
  const numSubscribers = scenario.subscribers ?? 1;
  const concurrency = scenario.burstConcurrency ?? DEFAULT_BURST_CONCURRENCY;
  const drainTimeoutMs = scenario.drainTimeoutMs ?? 60_000;
  const quietMs = scenario.postEmissionQuietMs ?? 2_000;
  const legDeadlineMs = scenario.legDeadlineMs ?? DEFAULT_LEG_DEADLINE_MS;
  const channel = `tcc:pubsub:${id}`;

  const perna = new LegSupervisor({ nome: `pubsub:${id}`, model: 'pubsub', scenario: id, deadlineMs: legDeadlineMs, diagnostics });
  setLegSupervisor(perna);
  perna.armar();

  // Mesma construção da perna P2P: um agendador para todos os publicadores.
  const pacer = cadencia
    ? new GlobalPacer({ nominalRatePerSecond: cadencia.ratePerSecond, gate: perna })
    : null;

  const assinantes = Array.from({ length: numSubscribers }, (_, i) => {
    const name = `subscriber-${i + 1}`;
    return {
      name,
      ledger: new Ledger(`assinante:${name}`),
      marks: new ReceptionMarks(),
      conn: diagnostics
        ? createConnectionHandle({ diagnostics, component: `pubsub:${name}`, model: 'pubsub', scenario: id })
        : null,
    };
  });

  const emission = new EmissionMarks();
  const falhas = [];
  let fase = FASE.PREPARACAO;
  let status = RUN_STATUS.CONCLUIDA;
  let completion = { reason: 'nao-alcancado' };
  let naoEnviadasEmissao = 0;
  let incertasEmissao = 0;
  let subs = [];
  let numsubFinal = null;
  let ctrl = null;

  console.log(`\n[Pub/Sub] ${pacer ? 'CADENCIADO' : 'RAJADA'} — ${totalMessages} msgs | ${numPublishers} publisher(es), até ${concurrency} em voo cada → ${numSubscribers} subscriber(s)`);
  if (pacer) console.log(`[Pub/Sub] cadência global: ${pacer.nominalRatePerSecond} msg/s no agregado dos ${numPublishers} publicador(es) — intervalo nominal ${pacer.intervalMs.toFixed(3)} ms`);
  console.log(`[Pub/Sub] prazo da perna: ${(legDeadlineMs / 1000).toFixed(0)}s (cobre preparação, emissão, observação e encerramento)`);
  const wallStart = Date.now();

  try {
    const ctrlDup = trackedDuplicate(client, { component: `pubsub:controle:${id}`, model: 'pubsub', scenario: id });
    ctrl = ctrlDup.client;
    await ctrl.connect();

    subs = await Promise.all(
      assinantes.map((a) => subscribe(client, channel, totalMessages, {
        scenario: id,
        timeoutMs: drainTimeoutMs + 60_000,
        ledger: a.ledger,
        receptionMarks: a.marks,
        conn: a.conn,
        gate: perna,
      })),
    );
    const numsubInicial = await countChannelSubscribers(ctrl, channel);
    console.log(`[pubsub] ${numSubscribers} assinatura(s) confirmada(s) — PUBSUB NUMSUB = ${numsubInicial} — liberando publicadores`);

    fase = FASE.EMISSAO;
    const publisherCounts = splitLoad(totalMessages, numPublishers);
    const publisherNames = Array.from({ length: numPublishers }, (_, i) => `publisher-${i + 1}`);

    const resultados = await Promise.allSettled(
      publisherNames.map(async (name, i) => {
        const { client: publisherClient, conn } = trackedDuplicate(client, {
          component: `pubsub:rajada:${name}`, model: 'pubsub', scenario: id,
        });
        await publisherClient.connect();
        try {
          return await publish(publisherClient, channel, publisherCounts[i], {
            scenario: id, messageSize, runId, emitterId: name,
            burst: true, burstConcurrency: concurrency, marks: emission, gate: perna,
            pacer,
          });
        } finally {
          await encerrarCliente(publisherClient, conn, { graceMs: 1000 });
        }
      }),
    );

    for (const r of resultados) {
      if (r.status === 'rejected') {
        const e = r.reason;
        naoEnviadasEmissao += (e?.naoEnviadas ?? 0);
        incertasEmissao += (e?.incertas ?? (e?.naoEnviadas === undefined ? 1 : 0));
        falhas.push({
          fase: FASE.EMISSAO,
          componente: e?.emitterId ?? 'publicador-desconhecido',
          naoEnviadas: e?.naoEnviadas ?? null,
          incertas: e?.incertas ?? null,
          mensagem: e?.message ?? String(e),
          causa: e?.causa?.message ?? null,
          confirmadasAteAqui: e?.confirmadas ?? null,
        });
      }
    }
    if (naoEnviadasEmissao + incertasEmissao > 0) status = RUN_STATUS.INTERROMPIDA;

    fase = FASE.DRENAGEM;
    if (perna.aberto) {
      completion = await waitForPubSubCompletion({
        ledgers: assinantes.map((a) => a.ledger),
        expectedPerSubscriber: emission.confirmedCount,
        quietMs,
        deadlineAt: performance.now() + drainTimeoutMs,
      });
    } else {
      completion = { reason: 'prazo-da-perna-esgotado' };
    }
  } catch (erro) {
    status = RUN_STATUS.INTERROMPIDA;
    falhas.push({ fase, componente: 'runPubSubBurst', mensagem: erro?.message ?? String(erro) });
    console.warn(`[Pub/Sub] rajada interrompida na fase ${fase}: ${erro?.message ?? erro}`);
  } finally {
    fase = FASE.ENCERRAMENTO;
    // Evidência de canal só é buscada se a perna ainda está viva: com o prazo
    // esgotado, o relatório é montado sem depender do Redis.
    if (perna.aberto) {
      numsubFinal = await countChannelSubscribers(ctrl, channel);
    }
    await Promise.allSettled(subs.map((s) => s.unsubscribe()));
    if (perna.aberto) {
      await encerrarCliente(ctrl, null, { graceMs: 1000 });
      perna.desarmar();
    }
    setLegSupervisor(null);
  }

  if (perna.expirado) {
    status = RUN_STATUS.INTERROMPIDA;
    completion = { reason: perna.motivo };
    falhas.push({ fase, componente: `perna:pubsub:${id}`, mensagem: `prazo de ${(legDeadlineMs / 1000).toFixed(0)}s esgotado — conexões da perna destruídas para desbloquear operações pendentes` });
  }
  if (falhas.length > 0) status = RUN_STATUS.INTERROMPIDA;

  const elapsed = ((Date.now() - wallStart) / 1000).toFixed(2);
  const receivedPubSub = assinantes.reduce((sum, a) => sum + a.ledger.events, 0);
  const contabilidade = accountEmission({
    planejadas: totalMessages, marks: emission,
    naoEnviadas: naoEnviadasEmissao, incertas: incertasEmissao,
  });
  const conclusiva = status === RUN_STATUS.CONCLUIDA && contabilidade.desconhecidas === 0;

  const ackEsperado = contabilidade.confirmadas * numSubscribers;
  const ackObservado = emission.publishAckSum;

  console.log(`[Pub/Sub] Rajada ${status === RUN_STATUS.CONCLUIDA ? 'concluída' : 'INTERROMPIDA'} — ${contabilidade.confirmadas} confirmadas | ${receivedPubSub} entregas | ${elapsed}s | motivo: ${completion.reason}`);

  return {
    status,
    sent: contabilidade.confirmadas,
    received: receivedPubSub,
    elapsed,
    subscribers: Object.fromEntries(assinantes.map((a) => [a.name, a.ledger.events])),
    expectedPerSubscriber: contabilidade.confirmadas,
    reconciliation: finishPubSubReconciliation(id, {
      published: contabilidade.confirmadas,
      subscribers: assinantes.map((a) => ({ name: a.name, ledger: a.ledger })),
      conclusiva,
    }),
    reconciliationRessalva: contabilidade.desconhecidas > 0
      ? `${contabilidade.desconhecidas} operação(ões) de resultado DESCONHECIDO — a reconciliação abaixo NÃO é exata`
      : null,
    burst: {
      pattern: pacer ? 'paced' : 'burst',
      cadencia: pacer ? pacer.snapshot() : null,
      concurrency,
      drainTimeoutMs,
      quietMs,
      fase,
      contabilidade,
      emission: summarizeEmission(emission),
      reception: summarizeReception(aggregateReception(assinantes.map((a) => a.marks))),
      drain: computeDrain(emission, aggregateReception(assinantes.map((a) => a.marks))),
      completionReason: completion.reason,
      publishAck: { esperado: ackEsperado, observado: ackObservado, delta: ackObservado === null ? null : ackObservado - ackEsperado },
      numsubFinal,
      porAssinante: assinantes.map((a) => ({
        nome: a.name,
        entregas: a.ledger.events,
        unicas: a.ledger.unique,
        repetidas: a.ledger.repeats,
        residual: contabilidade.confirmadas - a.ledger.unique,
        estadoConexao: a.conn ? a.conn.estado : 'nao-rastreado',
        marcos: summarizeReception(a.marks),
      })),
      falhas,
      perna: perna.snapshot(),
      conexoes: diagnostics ? diagnostics.snapshot() : null,
    },
  };
}

export function printBurst(r) {
  const b = r.burst;
  if (!b) return;

  const ms = (v) => (v === null || v === undefined ? '—' : `${v.toFixed(1)}ms`);
  const e = b.emission;

  const c = b.contabilidade;

  const cad = b.cadencia ?? null;
  console.log(`         --- ${cad ? 'cadenciado' : 'rajada'} ---`);
  console.log(`         status da perna: ${b.falhas && b.falhas.length > 0 ? 'INTERROMPIDA' : 'concluída'} | fase final: ${b.fase}`);
  console.log(`         concorrência: até ${b.concurrency} envios em voo por emissor${b.readBatch ? ` | leitura em lotes de ${b.readBatch}` : ''}`);
  if (e.maxInFlight !== undefined && e.maxInFlight !== null) {
    console.log(`           máximo observado em voo no Redis (agregado dos emissores): ${e.maxInFlight}`);
  }

  if (cad) {
    console.log(`         cadência global (agregada entre os emissores):`);
    console.log(`           ${formatCadence(cad)}`);
    console.log(`           liberações: ${cad.tickets} | atrasadas: ${cad.atrasados}${cad.fracaoAtrasada === null ? '' : ` (${(cad.fracaoAtrasada * 100).toFixed(1)}%)`}`);
    console.log(`           atraso médio ${cad.atrasoMedioMs === null ? '—' : `${cad.atrasoMedioMs.toFixed(3)} ms`} | máximo ${cad.atrasoMaxMs === null ? '—' : `${cad.atrasoMaxMs.toFixed(1)} ms`}`);
    console.log(`           rereservas após pausa do event loop: ${cad.rereservas} | tempo de atraso DESCARTADO (nunca compensado): ${cad.tempoDescartadoMs.toFixed(1)} ms`);
    if (cad.bloqueadosPeloPortao > 0) {
      console.log(`           liberações recusadas com a perna já encerrada: ${cad.bloqueadosPeloPortao}`);
    }
    if (cad.sustentou === false) {
      console.log(`           *** CADÊNCIA NÃO SUSTENTADA: desvio ${(cad.relativeDeviation * 100).toFixed(2)}% excede a tolerância de ${(cad.tolerance * 100).toFixed(0)}% ***`);
      console.log(`           *** a taxa observada não é a nominal — o controle não impôs a cadência pedida ***`);
    } else if (cad.sustentou === true) {
      console.log(`           cadência sustentada dentro da tolerância de ${(cad.tolerance * 100).toFixed(0)}%`);
    }
  }
  console.log(`         payload serializado: ${e.payloadBytesFirst} bytes (exato na 1ª: ${e.payloadBytesExactFirst}) | mín ${e.payloadBytesMin} | máx ${e.payloadBytesMax}`);

  if (c) {
    console.log(`         contabilidade de emissão:`);
    console.log(`           planejadas ${c.planejadas} | iniciadas ${c.iniciadas} | confirmadas ${c.confirmadas}`);
    console.log(`           comprovadamente NÃO enviadas ${c.naoEnviadas} | resultado DESCONHECIDO ${c.desconhecidas} | nunca iniciadas ${c.naoIniciadas}`);
    if (c.incertas > 0) {
      console.log(`           das desconhecidas, ${c.incertas} vieram de erro de conexão APÓS a tentativa de envio:`);
      console.log(`             não há como provar se chegaram ao Redis — nunca contam como perda`);
    }
    if (c.desconhecidas > 0 || c.naoIniciadas > 0) {
      console.log(`           (desconhecidas e não iniciadas NÃO são perda do modelo de mensageria —`);
      console.log(`            são mensagens cujo destino o runner não pode afirmar)`);
    }
  }

  // Situação na interrupção: cada grandeza com seu nome, nenhuma virando perda.
  if (c && r.status === RUN_STATUS.INTERROMPIDA) {
    const processadasUnicas = b.uniqueProcessed ?? null;
    console.log(`         situação na interrupção (NENHUM destes números é perda do modelo):`);
    console.log(`           confirmadas pelo Redis ............ ${c.confirmadas}`);
    if (processadasUnicas !== null) {
      console.log(`           processadas (IDs únicos) ......... ${processadasUnicas}`);
      console.log(`           não processadas até a interrupção  ${Math.max(0, c.confirmadas - processadasUnicas)}`);
    }
    if (b.pendingFinal === null || b.pendingFinal === undefined) {
      console.log(`           pendentes conhecidas (XPENDING) .. NÃO OBSERVADO (Redis indisponível no encerramento)`);
    } else {
      console.log(`           pendentes conhecidas (XPENDING) .. ${b.pendingFinal}`);
    }
    console.log(`           resultado desconhecido ........... ${c.desconhecidas}`);
    console.log(`           nunca iniciadas .................. ${c.naoIniciadas}`);
  }

  console.log(`         marcos (relógio monotônico, ms desde o início do processo):`);
  console.log(`           1º envio iniciado:                ${ms(e.firstSendStartedAt)}`);
  console.log(`           último envio iniciado:            ${ms(e.lastSendStartedAt)}`);
  console.log(`           última confirmação de publicação: ${ms(e.lastConfirmedAt)}`);
  console.log(`           último recebimento observado:     ${ms(b.reception?.lastReceivedAt)}`);
  if (b.reception?.firstReceivedAt !== null && b.reception?.firstReceivedAt !== undefined) {
    console.log(`           (1º recebimento: ${ms(b.reception.firstReceivedAt)} | span de recepção: ${ms(b.reception.receptionSpanMs)})`);
  }
  console.log(`         emissão: ${e.confirmedCount} confirmadas em ${ms(e.emissionMs)} → ${e.emissionRatePerSecond === null ? '—' : e.emissionRatePerSecond.toFixed(0)} msg/s`);
  console.log(`           (janela da taxa = 1º envio iniciado → última confirmação; span de inícios: ${ms(e.sendStartSpanMs)})`);

  if (b.publishAck) {
    const { esperado, observado, delta } = b.publishAck;
    console.log(`         PUBLISH — assinantes alcançados: observado ${observado ?? '—'} | esperado ${esperado} (confirmadas × assinantes) | delta ${delta ?? '—'}`);
    console.log(`           PUBLISH informa alcance no instante da publicação; NÃO confirma processamento no assinante.`);
    if (b.numsubFinal !== null && b.numsubFinal !== undefined) {
      console.log(`         PUBSUB NUMSUB ao fim da observação: ${b.numsubFinal} assinante(s) visível(is) ao Redis`);
    }
  }

  if (b.drain.overlapped) {
    console.log(`         pós-emissão: 0ms — o último recebimento ocorreu ${ms(b.drain.overlapMs)} ANTES da última confirmação`);
    console.log(`           (sobreposição: os receptores drenaram enquanto os emissores ainda publicavam)`);
  } else {
    console.log(`         pós-emissão (última confirmação → último recebimento): ${ms(b.drain.postEmissionMs)}`);
  }

  if (b.perna) {
    const p = b.perna;
    console.log(`         prazo da perna: ${(p.deadlineMs / 1000).toFixed(0)}s | decorrido ${(p.decorridoMs / 1000).toFixed(1)}s | ${p.expirado ? "ESGOTADO" : "dentro do prazo"}`);
    if (p.expirado) {
      console.log(`           motivo: ${p.motivo} — ${p.conexoesRegistradas} conexão(ões) da perna destruídas para desbloquear pendências`);
      console.log('           (cliente principal da corrida e outras pernas intocados)');
    }
  }
  console.log(`         encerramento: ${b.completionReason}`);
  if (b.pendingFinal !== undefined && b.pendingFinal !== null) {
    console.log(`           XPENDING final: ${b.pendingFinal} | processamentos únicos: ${b.uniqueProcessed}`);
  }

  if (b.porAssinante) {
    console.log(`         por assinante:`);
    for (const s of b.porAssinante) {
      console.log(`           ${s.nome}: ${s.entregas} entregas | únicas ${s.unicas}/${r.expectedPerSubscriber} | repetidas ${s.repetidas} | residual ${s.residual}`);
      console.log(`             estado da conexão: ${s.estadoConexao} | 1ª entrega ${ms(s.marcos.firstReceivedAt)} | última ${ms(s.marcos.lastReceivedAt)}`);
    }
    if (r.status === RUN_STATUS.INTERROMPIDA) {
      console.log('           Corrida INTERROMPIDA: o residual acima é "não entregue ATÉ a interrupção".');
      console.log('           Não é perda, nem é atribuível a desconexão sem evidência própria.');
    } else {
      console.log('           residual = confirmadas − únicas do assinante. Sem causa atribuída:');
      console.log('           pode ser queda, atraso ou ausência de entrega — ver estado e eventos de conexão.');
    }
  }

  if (b.falhas && b.falhas.length > 0) {
    console.log(`         FALHAS REGISTRADAS (${b.falhas.length}):`);
    for (const f of b.falhas.slice(0, 10)) {
      console.log(`           [${f.fase}] ${f.componente}: ${f.mensagem}`);
      if (f.causa) console.log(`             causa: ${f.causa}`);
      if (f.confirmadasAteAqui !== null && f.confirmadasAteAqui !== undefined) {
        console.log(`             confirmadas por este emissor antes da falha: ${f.confirmadasAteAqui}`);
      }
      if (f.processadasAteAqui !== undefined) {
        console.log(`             processadas por este worker antes da falha: ${f.processadasAteAqui}`);
      }
    }
    if (b.falhas.length > 10) console.log(`           ... e mais ${b.falhas.length - 10}`);
  }

  if (b.conexoes && (b.conexoes.totalErros > 0 || b.conexoes.totalDesconexoes > 0)) {
    console.log(`         conexões: ${b.conexoes.totalErros} erro(s) | ${b.conexoes.totalDesconexoes} desconexão(ões)`);
    for (const comp of b.conexoes.componentes) {
      if (comp.erros === 0 && comp.desconexoes === 0) continue;
      console.log(`           ${comp.component}: estado ${comp.estado} | erros ${comp.erros} | desconexões ${comp.desconexoes} | reconexões ${comp.reconexoes}`);
      if (comp.ultimaMensagemErro) console.log(`             último erro: ${comp.ultimaMensagemErro}`);
      if (comp.evidenciaConfirmacao) console.log(`             confirmado novamente por: ${comp.evidenciaConfirmacao}`);
    }
  }
}

// Exportada só para ser testada diretamente (tests/dedup.test.js) — nenhuma
// chamada interna muda, continua usada por printSummary() como antes.
export function printReconciliation(r) {
  const rec = r.reconciliation;
  if (!rec) return;

  console.log('         --- reconciliação por identidade de mensagem ---');
  if (r.reconciliationRessalva) {
    console.log(`         *** ${r.reconciliationRessalva} ***`);
  }
  if (rec.model === 'p2p') {
    console.log(`         enviadas: ${rec.sent} | processamentos registrados: ${rec.processed} | IDs únicos: ${rec.unique} | processamentos repetidos: ${rec.repeats}`);
    console.log(`         não reconciliadas: ${rec.unreconciled}  (enviadas - IDs únicos - perdas medidas: ${rec.sent} - ${rec.unique} - ${rec.lost})`);
    if (rec.missingId > 0) {
      console.log(`         sem identidade (mid ausente no payload): ${rec.missingId} — causa provável de inconsistência, não é perda`);
    }
    if (rec.abandonedDeliveries > 0) {
      console.log(`         entregues sem processamento: ${rec.abandonedDeliveries} (${rec.abandonedUnique} IDs distintos) — diagnóstico, fora do balanço`);
    }
    if (rec.repeatedIds && rec.repeatedIds.length > 0) {
      console.log(`         amostra de IDs repetidos: ${rec.repeatedIds.slice(0, 5).join(', ')}`);
    }
  } else {
    console.log(`         publicadas: ${rec.published} | oportunidades de entrega: ${rec.deliveryOpportunities} (${rec.published} × ${rec.subscriberCount} assinante(s))`);
    console.log(`         entregas registradas: ${rec.totalDeliveries} | entregas repetidas: ${rec.totalRepeats}`);
    for (const s of rec.perSubscriber) {
      console.log(`         ${s.name}: ${s.deliveries} entregas | IDs únicos: ${s.unique}/${rec.published} | repetidas: ${s.repeats} | perdas medidas: ${s.lost} | não reconciliadas: ${s.unreconciled}`);
      if (s.missingId > 0) {
        console.log(`                   sem identidade (mid ausente no payload): ${s.missingId} — causa provável de inconsistência, não é perda`);
      }
      // Amostra DESTE assinante apenas — nunca de outro, para não sugerir
      // que uma entrega legítima de fan-out a outro assinante é duplicação.
      if (s.repeatedIds && s.repeatedIds.length > 0) {
        console.log(`                   amostra de IDs repetidos neste assinante: ${s.repeatedIds.slice(0, 5).join(', ')}`);
      }
    }
  }
  if (rec.conclusiva === false) {
    console.log('         *** RECONCILIAÇÃO INCONCLUSIVA: a corrida não concluiu ou há operações de');
    console.log('         *** resultado indeterminado. O saldo abaixo NÃO é diferença de entrega.');
  } else if (!rec.consistent) {
    console.log('         *** INCONSISTÊNCIA: a conta não fechou — conferir antes de usar estes números ***');
  }
}

function printSummary(results, { status = RUN_STATUS.CONCLUIDA, diagnostics = null } = {}) {
  const sep = '='.repeat(60);
  console.log('\n' + sep);
  console.log(status === RUN_STATUS.INTERROMPIDA ? 'Resumo PARCIAL — corrida INTERROMPIDA' : 'Resumo');
  console.log(sep);
  if (status === RUN_STATUS.INTERROMPIDA) {
    console.log('*** Esta corrida NÃO concluiu. Os números abaixo são parciais e');
    console.log('*** não devem ser usados como resultado experimental.');
    console.log('');
  }

  for (const [model, r] of Object.entries(results)) {
    const label = model === 'p2p' ? 'P2P    ' : 'Pub/Sub';

    if (r.subscribers) {
      // Fan-out (Pub/Sub, múltiplos subscribers): received agregado = sent × subscribers por design.
      // "Perda" não se aplica ao agregado aqui — cada subscriber é avaliado contra o total publicado.
      const numSubscribers = Object.keys(r.subscribers).length;
      console.log(`${label} | ${r.sent} env | ${r.received} rec (agregado, ${numSubscribers} subscribers × ${r.expectedPerSubscriber} esperado) | ${r.elapsed}s`);

      if (r.producers) {
        for (const [name, count] of Object.entries(r.producers)) {
          console.log(`         ${name}: ${count} msgs`);
        }
      }
      if (r.publishers) {
        for (const [name, count] of Object.entries(r.publishers)) {
          console.log(`         ${name}: ${count} msgs`);
        }
      }
      for (const [name, count] of Object.entries(r.subscribers)) {
        const pct = r.expectedPerSubscriber > 0 ? ((count / r.expectedPerSubscriber) * 100).toFixed(1) : '0.0';
        console.log(`         ${name}: ${count}/${r.expectedPerSubscriber} msgs (${pct}%)`);
      }
      printReconciliation(r);
      printBurst(r);
      continue;
    }

    // C5 (simulateFailure): surface redelivered/pendingFinal (P2P) or lost/redelivered
    // (Pub/Sub) alongside the usual loss line — "perda" stays the sent-vs-received
    // discrepancy check, unrelated to the explicit lost/redelivered counters.
    let failureSuffix = '';
    if (r.pendingFinal !== undefined) {
      failureSuffix = ` | redelivered: ${r.redelivered} | pendingFinal: ${r.pendingFinal}`;
    } else if (r.failureWindow !== undefined) {
      failureSuffix = ` | lost: ${r.lost} | redelivered: ${r.redelivered}`;
    }

    if (r.status === RUN_STATUS.INTERROMPIDA) {
      // Numa corrida interrompida, `confirmadas - processadas` é o que ainda
      // NÃO foi processado quando a corrida parou — não é perda do modelo de
      // mensageria, e não pode ser apresentado como percentual de perda.
      console.log(`${label} | ${r.sent} confirmadas | ${r.received} processadas | PERDA NÃO DETERMINADA (corrida não concluída)${failureSuffix} | ${r.elapsed}s`);
    } else {
      const loss = (((r.sent - r.received) / r.sent) * 100).toFixed(1);
      console.log(`${label} | ${r.sent} env | ${r.received} rec | perda: ${loss}%${failureSuffix} | ${r.elapsed}s`);
    }

    if (r.producers) {
      for (const [name, count] of Object.entries(r.producers)) {
        console.log(`         ${name}: ${count} msgs`);
      }
    }
    if (r.publishers) {
      for (const [name, count] of Object.entries(r.publishers)) {
        console.log(`         ${name}: ${count} msgs`);
      }
    }
    if (r.workers) {
      for (const [worker, count] of Object.entries(r.workers)) {
        const pct = r.received > 0 ? ((count / r.received) * 100).toFixed(1) : '0.0';
        console.log(`         ${worker}: ${count} msgs (${pct}%)`);
      }
    }
    if (r.recoveredMessages) {
      console.log(`         recuperadas via XAUTOCLAIM: ${r.recoveredMessages}`);
    }
    if (r.failureWindow !== undefined) {
      console.log(`         falha simulada: ${r.failureWindow}`);
      console.log(`         antes da falha: ${r.receivedBeforeFailure} msgs recebidas`);
      console.log(`         após reconexão: ${r.receivedAfterReconnect} msgs recebidas`);
    }
    printReconciliation(r);
    // Só imprime algo quando r.queueTime existe, isto é, apenas para o P2P.
    printQueueTime(r);
    // Só imprime algo quando r.burst existe, isto é, apenas em rajada.
    printBurst(r);
  }

  console.log('');
  console.log('Nota: P2P e Pub/Sub executados em sequência (isolamento de modelos).');

  if (status === RUN_STATUS.INTERROMPIDA) {
    // Numa corrida interrompida o processo encerra em seguida com código de
    // erro — anunciar espera por Ctrl+C confundiria quem lê o log.
    console.log('');
    console.log('Corrida INTERROMPIDA: encerrando com código de erro, sem aguardar Ctrl+C.');
    return;
  }

  console.log('');
  console.log('Métricas:   http://localhost:3001/metrics');
  console.log('Prometheus: http://localhost:9090/graph');
  console.log('\nAguardando Ctrl+C para encerrar...');
}
