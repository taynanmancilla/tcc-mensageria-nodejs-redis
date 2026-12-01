// Testes focalizados do modo de rajada (Etapa 3).
// Sem dependências novas e sem Redis: usa clientes falsos para isolar o
// comportamento de emissão. A validação de ponta a ponta fica no piloto.
//
// Executar:  node --test tests/burst.test.js

import { performance } from 'node:perf_hooks';
import test from 'node:test';
import assert from 'node:assert/strict';

import {
  runBounded,
  EmissionMarks,
  ReceptionMarks,
  computeDrain,
  waitForStreamsCompletion,
  waitForPubSubCompletion,
  summarizeEmission,
  DEFAULT_BURST_CONCURRENCY,
} from '../src/load-runner/burst.js';
import { produce } from '../src/p2p/producer.js';
import { publish } from '../src/pubsub/publisher.js';
import { Ledger, buildMessageId } from '../src/common/dedup.js';
import { messagesSent } from '../src/common/metrics.js';

// Cliente falso que registra o instante de cada operação e quantas ficaram
// simultaneamente em voo.
function fakeClient({ delayMs = 0 } = {}) {
  const estado = { instantes: [], emVoo: 0, maxEmVoo: 0, payloads: [] };
  const op = async (payload) => {
    estado.emVoo++;
    if (estado.emVoo > estado.maxEmVoo) estado.maxEmVoo = estado.emVoo;
    estado.instantes.push(performance.now());
    estado.payloads.push(payload);
    if (delayMs > 0) await new Promise((r) => setTimeout(r, delayMs));
    estado.emVoo--;
    return 1; // PUBLISH devolve nº de assinantes alcançados
  };
  return {
    estado,
    xAdd: async (_s, _id, { payload }) => op(payload),
    publish: async (_c, payload) => op(payload),
  };
}

async function contadorEnviadas(model, scenario) {
  const data = await messagesSent.get();
  const e = data.values.find((v) => v.labels.model === model && v.labels.scenario === scenario);
  return e ? e.value : 0;
}

// ---------------------------------------------------------------------
// Emissão: cadenciado preservado × rajada
// ---------------------------------------------------------------------

test('o envio cadenciado não mudou: o intervalo do rateTicker continua sendo aplicado', async () => {
  const c = fakeClient();
  const t0 = performance.now();
  const enviadas = await produce(c, 'stream', 4, {
    rate: 50, scenario: 'ut-cadenciado', messageSize: 0, runId: 'rT', emitterId: 'producer-1',
  });
  const decorrido = performance.now() - t0;

  assert.equal(enviadas, 4);
  // 4 mensagens a 50 msg/s ⇒ intervalo de 20ms ⇒ pelo menos ~60ms de espera.
  assert.ok(decorrido >= 50, `o cadenciador precisa continuar espaçando os envios (levou ${decorrido.toFixed(1)}ms)`);
  assert.equal(c.estado.maxEmVoo, 1, 'o caminho cadenciado permanece estritamente sequencial');
});

test('a rajada não usa a espera do cadenciador', async () => {
  const c = fakeClient();
  const t0 = performance.now();
  const enviadas = await produce(c, 'stream', 4, {
    scenario: 'ut-rajada', messageSize: 0, runId: 'rT', emitterId: 'producer-1',
    burst: true, burstConcurrency: 4,
  });
  const decorrido = performance.now() - t0;

  assert.equal(enviadas, 4);
  // Mesmo volume que o teste anterior, sem nenhum intervalo artificial.
  assert.ok(decorrido < 30, `a rajada não pode herdar a espera do cadenciador (levou ${decorrido.toFixed(1)}ms)`);
});

test('a rajada respeita o limite de concorrência declarado', async () => {
  for (const limite of [1, 4, 16]) {
    const c = fakeClient({ delayMs: 5 });
    await produce(c, 'stream', 40, {
      scenario: `ut-conc-${limite}`, messageSize: 0, runId: 'rT', emitterId: 'producer-1',
      burst: true, burstConcurrency: limite,
    });
    assert.equal(c.estado.maxEmVoo, limite, `com burstConcurrency=${limite} nunca pode haver mais que ${limite} em voo`);
  }
});

test('runBounded nunca excede o limite nem perde tarefas', async () => {
  let emVoo = 0;
  let maxEmVoo = 0;
  const vistos = new Set();

  await runBounded(100, 8, async (i) => {
    emVoo++;
    maxEmVoo = Math.max(maxEmVoo, emVoo);
    vistos.add(i);
    await new Promise((r) => setTimeout(r, 1));
    emVoo--;
  });

  assert.equal(maxEmVoo, 8);
  assert.equal(vistos.size, 100, 'todas as tarefas executam exatamente uma vez');
  assert.equal(emVoo, 0);
});

test('a identidade das mensagens é preservada em rajada', async () => {
  const c = fakeClient();
  await produce(c, 'stream', 10, {
    scenario: 'ut-identidade', messageSize: 0, runId: 'rIDENT', emitterId: 'producer-2',
    burst: true, burstConcurrency: 4,
  });

  const mids = c.estado.payloads.map((p) => JSON.parse(p).mid);
  assert.equal(new Set(mids).size, 10, 'nenhum mid se repete dentro da rajada');
  assert.ok(mids.includes(buildMessageId('rIDENT', 'producer-2', 0)));
  assert.ok(mids.includes(buildMessageId('rIDENT', 'producer-2', 9)));

  // A reconciliação da Etapa 1 continua funcionando sobre esses mids.
  const ledger = new Ledger('grupo:ut');
  for (const mid of mids) ledger.record(mid);
  assert.equal(ledger.unique, 10);
  assert.equal(ledger.repeats, 0);
});

test('a rajada incrementa o contador histórico de enviadas', async () => {
  const scenario = 'ut-contador';
  const antes = await contadorEnviadas('p2p', scenario);
  const c = fakeClient();
  await produce(c, 'stream', 7, {
    scenario, messageSize: 0, runId: 'rT', emitterId: 'producer-1', burst: true, burstConcurrency: 3,
  });
  assert.equal(await contadorEnviadas('p2p', scenario), antes + 7);
});

// ---------------------------------------------------------------------
// Marcos e durações
// ---------------------------------------------------------------------

test('os quatro marcos são registrados e a taxa usa a janela declarada', async () => {
  const c = fakeClient({ delayMs: 2 });
  const marks = new EmissionMarks();
  await produce(c, 'stream', 20, {
    scenario: 'ut-marcos', messageSize: 1024, runId: 'rT', emitterId: 'producer-1',
    burst: true, burstConcurrency: 4, marks,
  });

  assert.ok(marks.firstSendStartedAt !== null, '1º envio iniciado');
  assert.ok(marks.lastSendStartedAt !== null, 'último envio iniciado');
  assert.ok(marks.lastConfirmedAt !== null, 'última confirmação de publicação');
  assert.equal(marks.confirmedCount, 20);

  assert.ok(marks.lastSendStartedAt >= marks.firstSendStartedAt);
  assert.ok(
    marks.lastConfirmedAt >= marks.lastSendStartedAt,
    'a confirmação do último envio não pode preceder o início dele',
  );

  const resumo = summarizeEmission(marks);
  // A janela da taxa é 1º envio iniciado → última confirmação.
  assert.equal(resumo.emissionMs, marks.lastConfirmedAt - marks.firstSendStartedAt);
  assert.ok(resumo.emissionRatePerSecond > 0);
  // O span de inícios é reportado à parte e é menor ou igual à janela da taxa.
  assert.ok(resumo.sendStartSpanMs <= resumo.emissionMs);

  // Tamanho do payload serializado observado.
  assert.ok(resumo.payloadBytesFirst > 0);
  assert.equal(resumo.payloadBytesExactFirst, resumo.payloadBytesFirst,
    'para este payload ASCII, String.length coincide com Buffer.byteLength');
  assert.ok(resumo.payloadBytesMax <= 1024 + 32, 'o payload fica na vizinhança do messageSize declarado');
});

test('o PUBLISH registra quantos assinantes o Redis alcançou, à parte das entregas processadas', async () => {
  const c = fakeClient();
  const marks = new EmissionMarks();
  await publish(c, 'canal', 5, {
    scenario: 'ut-ack', messageSize: 0, runId: 'rT', emitterId: 'publisher-1',
    burst: true, burstConcurrency: 2, marks,
  });
  // O cliente falso devolve 1 por publicação.
  assert.equal(marks.publishAckSum, 5, 'a soma dos retornos do PUBLISH é evidência própria');
  assert.equal(marks.confirmedCount, 5);
});

test('duração pós-emissão nunca é negativa e a sobreposição é explicitada', () => {
  const emissao = new EmissionMarks();
  emissao.lastConfirmedAt = 1000;

  const depois = new ReceptionMarks();
  depois.lastReceivedAt = 1250;
  const normal = computeDrain(emissao, depois);
  assert.equal(normal.postEmissionMs, 250);
  assert.equal(normal.overlapped, false);

  // Receptores drenaram ANTES do emissor terminar de confirmar.
  const antes = new ReceptionMarks();
  antes.lastReceivedAt = 900;
  const sobreposto = computeDrain(emissao, antes);
  assert.equal(sobreposto.postEmissionMs, 0, 'jamais um tempo de drenagem negativo');
  assert.equal(sobreposto.overlapped, true);
  assert.equal(sobreposto.overlapMs, 100, 'a sobreposição é preservada e reportada');
});

// ---------------------------------------------------------------------
// Critérios de encerramento
// ---------------------------------------------------------------------

test('Streams: só conclui com reconciliação E XPENDING zerado', async () => {
  const ledger = new Ledger('grupo:ut');
  for (let i = 0; i < 10; i++) ledger.record(buildMessageId('rT', 'producer-1', i));

  // XPENDING ainda com pendências nas duas primeiras consultas.
  let consultas = 0;
  const client = {
    xPending: async () => {
      consultas++;
      return { pending: consultas < 3 ? 2 : 0 };
    },
  };

  const r = await waitForStreamsCompletion({
    client, stream: 's', group: 'g', ledger, expected: 10,
    deadlineAt: performance.now() + 5000, pollMs: 5,
  });

  assert.equal(r.reason, 'reconciliado-e-sem-pendencias');
  assert.equal(r.pending, 0);
  assert.ok(consultas >= 3, 'não pode concluir enquanto houver pendências');
});

test('Streams: XPENDING zerado sozinho não conclui se a reconciliação não fecha', async () => {
  const ledger = new Ledger('grupo:ut');
  for (let i = 0; i < 4; i++) ledger.record(buildMessageId('rT', 'producer-1', i));

  // Nunca houve pendência — mas faltam 6 mensagens para reconciliar.
  const client = { xPending: async () => ({ pending: 0 }) };

  const r = await waitForStreamsCompletion({
    client, stream: 's', group: 'g', ledger, expected: 10,
    deadlineAt: performance.now() + 120, pollMs: 10,
  });

  assert.equal(r.reason, 'limite-de-drenagem', 'XPENDING=0 com leitura incompleta não é conclusão');
});

test('Pub/Sub: conclui por contagem esperada POR ASSINANTE', async () => {
  const ledgers = ['s1', 's2', 's3'].map((n) => new Ledger(n));
  // Cada assinante recebe as mesmas 5 mensagens (fan-out).
  for (const l of ledgers) {
    for (let i = 0; i < 5; i++) l.record(buildMessageId('rT', 'publisher-1', i));
  }

  const r = await waitForPubSubCompletion({
    ledgers, expectedPerSubscriber: 5, quietMs: 1000,
    deadlineAt: performance.now() + 5000, pollMs: 5,
  });

  assert.equal(r.reason, 'contagens-esperadas-atingidas');
});

test('Pub/Sub: com assinante incompleto, encerra pelo critério explícito de silêncio', async () => {
  const ledgers = ['s1', 's2'].map((n) => new Ledger(n));
  for (let i = 0; i < 5; i++) ledgers[0].record(buildMessageId('rT', 'publisher-1', i));
  for (let i = 0; i < 2; i++) ledgers[1].record(buildMessageId('rT', 'publisher-1', i)); // ficou para trás

  const t0 = performance.now();
  const r = await waitForPubSubCompletion({
    ledgers, expectedPerSubscriber: 5, quietMs: 120,
    deadlineAt: performance.now() + 5000, pollMs: 10,
  });

  assert.equal(r.reason, 'silencio-pos-emissao');
  assert.ok(performance.now() - t0 >= 120, 'o silêncio precisa ser observado pelo tempo declarado');
  // O saldo residual fica visível, sem nenhuma atribuição de causa.
  assert.equal(ledgers[1].unique, 2);
  assert.equal(5 - ledgers[1].unique, 3);
});

test('a concorrência padrão é um valor declarado, não ilimitada', () => {
  assert.equal(typeof DEFAULT_BURST_CONCURRENCY, 'number');
  assert.ok(DEFAULT_BURST_CONCURRENCY > 0 && DEFAULT_BURST_CONCURRENCY <= 128);
});
