// Testes focalizados de tolerância a falhas do runner (Etapa 3, subetapa de
// resiliência). Cobrem os nove pontos exigidos pela revisão metodológica.
//
// Os que precisam de Redis usam uma instância DESCARTÁVEL em 127.0.0.1:6399,
// isolada do stack oficial do projeto (que usa 6379 via Docker), e são PULADOS
// quando ela não está no ar.
//
//   redis-server --port 6399 --save '' --appendonly no --daemonize yes
//   node --test tests/resiliencia.test.js

import { performance } from 'node:perf_hooks';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createClient } from 'redis';

import {
  CONN,
  ConnectionDiagnostics,
  countChannelSubscribers,
  createConnectionHandle,
  setRunDiagnostics,
  trackedDuplicate,
} from '../src/common/connection.js';
import {
  BurstEmissionError,
  EmissionMarks,
  RUN_STATUS,
  FASE,
  accountEmission,
  runBounded,
} from '../src/load-runner/burst.js';
import { produce } from '../src/p2p/producer.js';
import { publish } from '../src/pubsub/publisher.js';
import { subscribe } from '../src/pubsub/subscriber.js';
import { Ledger } from '../src/common/dedup.js';

const URL = process.env.TCC_TEST_REDIS_URL ?? 'redis://127.0.0.1:6399';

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

// Cliente principal COM reconexão padrão (não desabilitada), para exercitar o
// caminho real de queda e reconexão.
async function tryConnectReconectavel() {
  try {
    const client = createClient({ url: URL, socket: { connectTimeout: 800 } });
    client.on('error', () => {});
    await client.connect();
    return client;
  } catch {
    return null;
  }
}

function clienteFalso({ falharNa = null } = {}) {
  let n = 0;
  return {
    xAdd: async () => { n++; if (n === falharNa) throw new Error('ECONNRESET simulado'); return `${Date.now()}-0`; },
    publish: async () => { n++; if (n === falharNa) throw new Error('ECONNRESET simulado'); return 1; },
  };
}

// ---------------------------------------------------------------------
// 1. Desconexão forçada de assinante ativo
// ---------------------------------------------------------------------

test('1: desconexão forçada de assinante ativo não derruba o processo e fica registrada', async (t) => {
  const main = await tryConnectReconectavel();
  if (!main) return t.skip(`Redis indisponível em ${URL}`);

  const canal = 'tcc:test:res-desconexao';
  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const conn = createConnectionHandle({ diagnostics, component: 'pubsub:subscriber-1', model: 'pubsub', scenario: 'res' });
  const ledger = new Ledger('assinante:subscriber-1');

  // Se este teste passar, é prova de que o 'error' tem listener: sem ele o
  // processo de teste morreria aqui e nada seria reportado.
  const { unsubscribe } = await subscribe(main, canal, 1000, {
    scenario: 'res', timeoutMs: 20000, ledger, conn,
  });

  const pub = main.duplicate(); pub.on('error', () => {}); await pub.connect();
  for (let i = 0; i < 3; i++) await pub.publish(canal, JSON.stringify({ mid: `a${i}`, timestamp: 0 }));
  await new Promise((r) => setTimeout(r, 200));
  assert.equal(ledger.unique, 3, 'entregas antes da queda');
  assert.equal(conn.estado, CONN.ABERTA);

  // Derruba a conexão do assinante pelo lado do servidor — é o que o Redis faz
  // ao estourar client-output-buffer-limit.
  await pub.sendCommand(['CLIENT', 'KILL', 'TYPE', 'pubsub']);
  await new Promise((r) => setTimeout(r, 800));

  const snap = conn.snapshot();
  assert.ok(snap.erros >= 1, 'o erro de socket precisa ser contabilizado, não engolido');
  assert.ok(snap.desconexoes >= 1, 'a desconexão precisa ser registrada');
  assert.ok(snap.ultimaMensagemErro, 'a mensagem do erro fica disponível como evidência');

  await unsubscribe();
  await pub.quit(); await main.quit();
  setRunDiagnostics(null);
});

// ---------------------------------------------------------------------
// 7. Reconexão sem falsa confirmação de entrega
// ---------------------------------------------------------------------

test('7: após reconexão o assinante NÃO é dado como ativo até entregar de novo', async (t) => {
  const main = await tryConnectReconectavel();
  if (!main) return t.skip(`Redis indisponível em ${URL}`);

  const canal = 'tcc:test:res-reconexao';
  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const conn = createConnectionHandle({ diagnostics, component: 'pubsub:subscriber-1', model: 'pubsub', scenario: 'res' });
  const ledger = new Ledger('assinante:subscriber-1');

  const { unsubscribe } = await subscribe(main, canal, 1000, {
    scenario: 'res', timeoutMs: 20000, ledger, conn,
  });

  const pub = main.duplicate(); pub.on('error', () => {}); await pub.connect();
  await pub.publish(canal, JSON.stringify({ mid: 'pre', timestamp: 0 }));
  await new Promise((r) => setTimeout(r, 150));

  await pub.sendCommand(['CLIENT', 'KILL', 'TYPE', 'pubsub']);
  // Espera o socket voltar. O node-redis reconecta e re-assina sozinho, e
  // isOpen/isReady voltam a true — mas isso NÃO é confirmação de entrega.
  await new Promise((r) => setTimeout(r, 900));

  assert.equal(
    conn.estado, CONN.RECONECTADA_NAO_CONFIRMADA,
    'socket reconectado não pode valer como assinatura confirmada',
  );

  // Só uma entrega efetivamente processada promove o estado.
  const entregasAntes = ledger.unique;
  await pub.publish(canal, JSON.stringify({ mid: 'pos', timestamp: 0 }));
  await new Promise((r) => setTimeout(r, 300));

  if (ledger.unique > entregasAntes) {
    assert.equal(conn.estado, CONN.CONFIRMADA, 'entrega observada confirma o funcionamento');
    assert.equal(conn.snapshot().evidenciaConfirmacao, 'entrega-observada-no-callback');
  } else {
    assert.equal(conn.estado, CONN.RECONECTADA_NAO_CONFIRMADA, 'sem entrega, permanece não confirmado');
  }

  await unsubscribe();
  await pub.quit(); await main.quit();
  setRunDiagnostics(null);
});

// ---------------------------------------------------------------------
// 2 e 3. Falha de publicador / de XADD durante a emissão
// ---------------------------------------------------------------------

test('2: falha de publicador durante a emissão preserva o parcial e não deixa trilha pendente', async () => {
  const marks = new EmissionMarks();
  let erro = null;
  try {
    await publish(clienteFalso({ falharNa: 300 }), 'canal', 2000, {
      scenario: 'res-pub', messageSize: 256, runId: 'rR', emitterId: 'publisher-1',
      burst: true, burstConcurrency: 16, marks,
    });
  } catch (e) { erro = e; }

  assert.ok(erro instanceof BurstEmissionError, 'a falha chega estruturada ao chamador');
  assert.equal(erro.emitterId, 'publisher-1');
  assert.ok(erro.confirmadas > 0 && erro.confirmadas < 2000, `parcial preservado: ${erro.confirmadas}`);
  assert.ok(erro.iniciadas >= erro.confirmadas, 'iniciadas é sempre ≥ confirmadas');
  assert.equal(marks.confirmedCount, erro.confirmadas, 'os marcos acompanham o parcial');
  assert.ok(marks.firstSendStartedAt !== null && marks.lastConfirmedAt !== null, 'marcos temporais sobrevivem');
});

test('3: falha de XADD durante a emissão preserva o parcial', async () => {
  const marks = new EmissionMarks();
  let erro = null;
  try {
    await produce(clienteFalso({ falharNa: 150 }), 'stream', 1000, {
      scenario: 'res-xadd', messageSize: 256, runId: 'rR', emitterId: 'producer-1',
      burst: true, burstConcurrency: 8, marks,
    });
  } catch (e) { erro = e; }

  assert.ok(erro instanceof BurstEmissionError);
  assert.ok(erro.confirmadas > 0 && erro.confirmadas < 1000);
  assert.equal(erro.falhas, 1, 'uma falha conhecida');
});

test('9: runBounded aguarda todas as trilhas — nenhuma tarefa pendente após o erro', async () => {
  let emVoo = 0;
  let maxEmVoo = 0;
  let aindaRodando = 0;

  const r = await runBounded(500, 16, async (i) => {
    emVoo++; maxEmVoo = Math.max(maxEmVoo, emVoo); aindaRodando++;
    await new Promise((res) => setTimeout(res, 1));
    emVoo--; aindaRodando--;
    if (i === 100) throw new Error('falha no meio');
  });

  assert.equal(aindaRodando, 0, 'nenhuma tarefa continua em execução após o retorno');
  assert.equal(emVoo, 0);
  assert.ok(maxEmVoo <= 16, 'limite de concorrência respeitado mesmo com erro');
  assert.equal(r.falhas, 1);
  assert.ok(r.abortado, 'o abort impede que as demais trilhas puxem trabalho novo');
  assert.ok(r.iniciadas < 500, 'as tarefas não iniciadas ficam contabilizadas como tal');
  assert.equal(r.naoIniciadas, 500 - r.iniciadas);

  // Nada pendente: se houvesse, este tick acusaria mudança nos contadores.
  await new Promise((res) => setTimeout(res, 30));
  assert.equal(aindaRodando, 0);
});

// ---------------------------------------------------------------------
// 4, 5 e 6. Resumo parcial, status e contagens não classificadas
// ---------------------------------------------------------------------

test('4 e 5: contabilidade de emissão sobrevive à interrupção e distingue o desconhecido', () => {
  const marks = new EmissionMarks();
  // 1000 iniciadas, 940 confirmadas, 1 falha explícita → 59 de destino incerto.
  for (let i = 0; i < 1000; i++) marks.markSendStarted();
  for (let i = 0; i < 940; i++) marks.markConfirmed();

  const c = accountEmission({ planejadas: 5000, marks, naoEnviadas: 1 });

  assert.equal(c.planejadas, 5000);
  assert.equal(c.iniciadas, 1000);
  assert.equal(c.confirmadas, 940);
  assert.equal(c.naoEnviadas, 1);
  assert.equal(c.desconhecidas, 59, 'iniciadas sem confirmação e sem erro explícito');
  assert.equal(c.naoIniciadas, 4000);

  // A soma fecha e NENHUMA categoria foi convertida em perda do modelo.
  assert.equal(c.confirmadas + c.naoEnviadas + c.desconhecidas, c.iniciadas);
  assert.equal(c.iniciadas + c.naoIniciadas, c.planejadas);
});

test('5: o contrato de status distingue concluída de interrompida', () => {
  assert.equal(RUN_STATUS.CONCLUIDA, 'concluida');
  assert.equal(RUN_STATUS.INTERROMPIDA, 'interrompida');
  assert.notEqual(RUN_STATUS.CONCLUIDA, RUN_STATUS.INTERROMPIDA);
  // As fases permitem localizar onde a corrida parou.
  assert.deepEqual(
    Object.values(FASE).sort(),
    ['drenagem', 'emissao', 'encerramento', 'preparacao'],
  );
});

test('6: ausência de confirmação não vira confirmação de falha nem perda', () => {
  const marks = new EmissionMarks();
  for (let i = 0; i < 100; i++) marks.markSendStarted();
  for (let i = 0; i < 80; i++) marks.markConfirmed();

  // Nenhum erro explícito: as 20 restantes são de destino INDETERMINADO.
  const c = accountEmission({ planejadas: 100, marks, naoEnviadas: 0 });
  assert.equal(c.desconhecidas, 20);
  assert.equal(c.naoEnviadas, 0, 'não se inventa falha onde não houve erro');

  // E o denominador da reconciliação são as CONFIRMADAS, não as planejadas:
  // cobrar do modelo mensagens que nunca entraram seria classificação indevida.
  assert.equal(c.confirmadas, 80);
  assert.notEqual(c.confirmadas, c.planejadas);
});

// ---------------------------------------------------------------------
// 8. Fluxo normal sem regressão
// ---------------------------------------------------------------------

test('8: fluxo normal de rajada segue sem erro, sem falhas e com contabilidade fechada', async () => {
  const marks = new EmissionMarks();
  const enviadas = await produce(clienteFalso(), 'stream', 500, {
    scenario: 'res-normal', messageSize: 512, runId: 'rR', emitterId: 'producer-1',
    burst: true, burstConcurrency: 16, marks,
  });

  assert.equal(enviadas, 500, 'o caminho feliz devolve a contagem como antes');
  const c = accountEmission({ planejadas: 500, marks, naoEnviadas: 0 });
  assert.equal(c.confirmadas, 500);
  assert.equal(c.desconhecidas, 0);
  assert.equal(c.naoIniciadas, 0);
});

test('8: duplicação rastreada sempre instala listener de error, mesmo sem diagnóstico ativo', async (t) => {
  const main = await tryConnect();
  if (!main) return t.skip(`Redis indisponível em ${URL}`);

  setRunDiagnostics(null);
  const { client: semDiag, conn } = trackedDuplicate(main, { component: 'teste', model: 'p2p', scenario: 'res' });
  assert.equal(conn, null, 'sem diagnóstico de corrida não há handle');
  assert.ok(semDiag.listenerCount('error') >= 1, 'mesmo assim o listener de error é obrigatório');

  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const { client: comDiag, conn: handle } = trackedDuplicate(main, { component: 'teste2', model: 'p2p', scenario: 'res' });
  assert.ok(handle, 'com diagnóstico ativo há handle');
  assert.ok(comDiag.listenerCount('error') >= 1);
  assert.equal(handle.estado, CONN.ABERTA);

  await main.quit();
  setRunDiagnostics(null);
});

test('evidência de canal: PUBSUB NUMSUB é consultável e não afirma saúde por assinante', async (t) => {
  const main = await tryConnect();
  if (!main) return t.skip(`Redis indisponível em ${URL}`);

  const canal = 'tcc:test:res-numsub';
  assert.equal(await countChannelSubscribers(main, canal), 0, 'canal sem assinantes');

  const ledger = new Ledger('s1');
  const { unsubscribe } = await subscribe(main, canal, 10, { scenario: 'res', timeoutMs: 5000, ledger });
  assert.equal(await countChannelSubscribers(main, canal), 1, 'conta de nível de CANAL, não por assinante');

  await unsubscribe();
  await main.quit();
});
