// Testes do prazo por perna e do encerramento controlado.
//
// Vários destes DERRUBAM e RESSUSCITAM um Redis descartável em 127.0.0.1:6399.
// O stack oficial do TCC (Docker, porta 6379) nunca é tocado: nenhum comando
// aqui fala com 6379 nem com o docker.
//
//   node --test tests/deadline.test.js

import { execFileSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createClient } from 'redis';

import { LegSupervisor, encerrarCliente, DEFAULT_LEG_DEADLINE_MS } from '../src/load-runner/leg.js';
import { runBounded, EmissionMarks, accountEmission } from '../src/load-runner/burst.js';
import {
  ConnectionDiagnostics,
  setLegSupervisor,
  setRunDiagnostics,
  trackedDuplicate,
} from '../src/common/connection.js';
import { produce } from '../src/p2p/producer.js';
import { publish } from '../src/pubsub/publisher.js';

const PORTA = 6399;
const URL = `redis://127.0.0.1:${PORTA}`;

function subirRedis() {
  // Pode falhar porque a porta JA esta ocupada pela instancia que queremos —
  // isso nao e erro. Quem decide se ha Redis utilizavel e garantirRedis().
  try {
    execFileSync('redis-server', ['--port', String(PORTA), '--bind', '127.0.0.1',
      '--save', '', '--appendonly', 'no', '--daemonize', 'yes'], { stdio: 'ignore' });
  } catch { /* ja no ar, ou indisponivel: checado adiante */ }
}

async function garantirRedis() {
  if (await redisVivo()) return true;
  subirRedis();
  await sleep(500);
  return redisVivo();
}
function derrubarRedis() {
  try { execFileSync('redis-cli', ['-p', String(PORTA), 'shutdown', 'nosave'], { stdio: 'ignore' }); } catch { /* já caiu */ }
}
async function redisVivo() {
  try {
    const c = createClient({ url: URL, socket: { connectTimeout: 500, reconnectStrategy: false } });
    c.on('error', () => {});
    await c.connect();
    await c.quit();
    return true;
  } catch { return false; }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Cliente principal da corrida (com reconexão padrão), como em redis.js.
async function clientePrincipal() {
  const c = createClient({ url: URL });
  c.on('error', () => {});
  await c.connect();
  return c;
}

function novaPerna(deadlineMs, diagnostics) {
  const perna = new LegSupervisor({ nome: 'teste', model: 'p2p', scenario: 'dl', deadlineMs, diagnostics });
  setLegSupervisor(perna);
  perna.armar();
  return perna;
}

// ---------------------------------------------------------------------
// 1 e 2. Redis completamente indisponível durante a emissão
// ---------------------------------------------------------------------

test('1: Redis indisponível durante emissão P2P — o prazo desbloqueia e o parcial sobrevive', async (t) => {
  if (!(await garantirRedis())) return t.skip('redis-server indisponível');

  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const principal = await clientePrincipal();
  const perna = novaPerna(2500, diagnostics);
  const { client: emissor } = trackedDuplicate(principal, { component: 'p2p:prod', model: 'p2p', scenario: 'dl' });
  await emissor.connect();

  const marks = new EmissionMarks();
  try {
    // Fase A: emissão bem-sucedida, para haver parcial real a preservar.
    await produce(emissor, 'tcc:test:dl-p2p', 40, {
      scenario: 'dl', messageSize: 256, runId: 'rDL', emitterId: 'producer-1',
      burst: true, burstConcurrency: 8, marks, gate: perna,
    });
    const confirmadasFaseA = marks.confirmedCount;
    assert.equal(confirmadasFaseA, 40);

    // Derruba o Redis e ESPERA o cliente entrar em reconexão. A partir daqui os
    // comandos são ENFILEIRADOS — é este o caso que trava sem o prazo.
    derrubarRedis();
    await sleep(600);

    const t0 = performance.now();
    try {
      await produce(emissor, 'tcc:test:dl-p2p', 5000, {
        scenario: 'dl', messageSize: 256, runId: 'rDL', emitterId: 'producer-2',
        burst: true, burstConcurrency: 8, marks, gate: perna,
      });
    } catch { /* esperado: o disconnect do prazo rejeita a fila */ }
    const decorrido = performance.now() - t0;

    assert.ok(decorrido < 8000, `o prazo precisa desbloquear a fila (levou ${decorrido.toFixed(0)}ms)`);
    assert.ok(perna.expirado, 'o prazo precisa ter expirado');
    assert.equal(perna.motivo, 'prazo-da-perna-esgotado');
    assert.equal(perna.aberto, false, 'o portão fecha ao expirar');

    // Parcial preservado e nada confirmado depois da queda.
    assert.equal(marks.confirmedCount, confirmadasFaseA, 'nenhuma confirmação após a queda');
    assert.ok(marks.startedCount > confirmadasFaseA, 'as tentativas enfileiradas contam como iniciadas');
    const c = accountEmission({ planejadas: 5040, marks, naoEnviadas: 0 });
    assert.ok(c.desconhecidas > 0, 'iniciadas sem confirmação viram DESCONHECIDAS');
    assert.ok(marks.firstSendStartedAt !== null, 'marcos temporais preservados');
  } finally {
    try { await emissor.disconnect(); } catch {}
    try { await principal.disconnect(); } catch {}
    setLegSupervisor(null); setRunDiagnostics(null);
    await garantirRedis();
  }
});

test('2: Redis indisponível durante emissão Pub/Sub — mesmo desfecho', async (t) => {
  if (!(await garantirRedis())) return t.skip('redis-server indisponível');

  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const principal = await clientePrincipal();
  const perna = novaPerna(2500, diagnostics);
  const { client: emissor } = trackedDuplicate(principal, { component: 'pubsub:pub', model: 'pubsub', scenario: 'dl' });
  await emissor.connect();

  const marks = new EmissionMarks();
  try {
    await publish(emissor, 'tcc:test:dl-pubsub', 40, {
      scenario: 'dl', messageSize: 256, runId: 'rDL', emitterId: 'publisher-1',
      burst: true, burstConcurrency: 8, marks, gate: perna,
    });
    const confirmadasFaseA = marks.confirmedCount;
    assert.equal(confirmadasFaseA, 40);

    derrubarRedis();
    await sleep(600);

    const t0 = performance.now();
    try {
      await publish(emissor, 'tcc:test:dl-pubsub', 5000, {
        scenario: 'dl', messageSize: 256, runId: 'rDL', emitterId: 'publisher-2',
        burst: true, burstConcurrency: 8, marks, gate: perna,
      });
    } catch { /* esperado */ }

    assert.ok(performance.now() - t0 < 8000, 'o prazo desbloqueia também o PUBLISH enfileirado');
    assert.ok(perna.expirado);
    assert.equal(marks.confirmedCount, confirmadasFaseA, 'nenhuma publicação confirmada após a queda');
  } finally {
    try { await emissor.disconnect(); } catch {}
    try { await principal.disconnect(); } catch {}
    setLegSupervisor(null); setRunDiagnostics(null);
    await garantirRedis();
  }
});

// ---------------------------------------------------------------------
// 3 e 4. Indisponibilidade na drenagem / XREADGROUP bloqueado
// ---------------------------------------------------------------------

test('3 e 4: prazo desbloqueia XREADGROUP e XPENDING enfileirados com Redis fora', async (t) => {
  if (!(await garantirRedis())) return t.skip('redis-server indisponível');

  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const principal = await clientePrincipal();
  const perna = novaPerna(2000, diagnostics);

  const stream = 'tcc:test:dl-drenagem';
  const grupo = 'g-dl';
  const { client: leitor } = trackedDuplicate(principal, { component: 'p2p:worker', model: 'p2p', scenario: 'dl' });
  await leitor.connect();

  try {
    await leitor.del(stream);
    try { await leitor.xGroupCreate(stream, grupo, '$', { MKSTREAM: true }); } catch { /* BUSYGROUP */ }

    // Derruba e espera a reconexão começar: os comandos a seguir são enfileirados.
    derrubarRedis();
    await sleep(600);

    const t0 = performance.now();
    const leitura = leitor.xReadGroup(grupo, 'w1', [{ key: stream, id: '>' }], { COUNT: 10, BLOCK: 30000 })
      .then(() => 'resolveu', (e) => `rejeitou: ${e?.message}`);
    const pendencia = leitor.xPending(stream, grupo)
      .then(() => 'resolveu', (e) => `rejeitou: ${e?.message}`);

    const desfechoLeitura = await Promise.race([leitura, sleep(9000).then(() => 'AINDA PENDENTE')]);
    const desfechoPend = await Promise.race([pendencia, sleep(2000).then(() => 'AINDA PENDENTE')]);
    const decorrido = performance.now() - t0;

    assert.notEqual(desfechoLeitura, 'AINDA PENDENTE', 'XREADGROUP enfileirado precisa ser desbloqueado pelo prazo');
    assert.match(String(desfechoLeitura), /rejeitou/, `desbloqueio por rejeição, não resolução silenciosa (${desfechoLeitura})`);
    assert.notEqual(desfechoPend, 'AINDA PENDENTE', 'XPENDING enfileirado também é desbloqueado');
    assert.ok(decorrido < 8000, `desbloqueado em ${decorrido.toFixed(0)}ms`);
    assert.ok(perna.expirado);
  } finally {
    try { await leitor.disconnect(); } catch {}
    try { await principal.disconnect(); } catch {}
    setLegSupervisor(null); setRunDiagnostics(null);
    await garantirRedis();
  }
});

// ---------------------------------------------------------------------
// 5 e 6. Desconhecidas contabilizadas; nenhuma atualização tardia
// ---------------------------------------------------------------------

test('5: operações iniciadas sem confirmação viram DESCONHECIDAS, nunca perda', () => {
  const marks = new EmissionMarks();
  for (let i = 0; i < 500; i++) marks.markSendStarted();
  for (let i = 0; i < 390; i++) marks.markConfirmed();

  const c = accountEmission({ planejadas: 10000, marks, naoEnviadas: 0 });
  assert.equal(c.iniciadas, 500);
  assert.equal(c.confirmadas, 390);
  assert.equal(c.desconhecidas, 110, 'iniciadas sem confirmação e sem erro explícito');
  assert.equal(c.naoEnviadas, 0, 'não se inventa falha sem erro observado');
  assert.equal(c.naoIniciadas, 9500);
  assert.equal(c.confirmadas + c.naoEnviadas + c.desconhecidas, c.iniciadas);
});

test('6: portão fechado impede qualquer atualização tardia de marcos e contadores', async () => {
  const perna = new LegSupervisor({ nome: 'gate', model: 'p2p', scenario: 'dl', deadlineMs: 100_000 });
  perna.armar();

  const marks = new EmissionMarks();
  let tarefasAposFechamento = 0;

  // Cliente lento: a metade das operações só responde depois do fechamento.
  const lento = { xAdd: async () => { await sleep(40); return `${Date.now()}-0`; } };

  const execucao = produce(lento, 'stream', 400, {
    scenario: 'dl-gate', messageSize: 128, runId: 'rDL', emitterId: 'producer-1',
    burst: true, burstConcurrency: 8, marks, gate: perna,
  });

  await sleep(120);
  const confirmadasNoFechamento = marks.confirmedCount;
  const iniciadasNoFechamento = marks.startedCount;
  await perna.encerrarForcado('fechamento-de-teste');

  await execucao.catch(() => {});
  await sleep(200); // janela generosa para qualquer tarefa sobrevivente responder
  tarefasAposFechamento = marks.confirmedCount - confirmadasNoFechamento;

  assert.equal(perna.aberto, false);
  assert.equal(tarefasAposFechamento, 0, 'nenhuma confirmação pode ser registrada após o fechamento');
  assert.ok(marks.startedCount >= iniciadasNoFechamento);
  // As iniciadas sem confirmação viram desconhecidas — não perda.
  const c = accountEmission({ planejadas: 400, marks, naoEnviadas: 0 });
  assert.ok(c.desconhecidas >= 0);
  assert.equal(c.confirmadas, confirmadasNoFechamento);
});

test('6b: runBounded para de puxar trabalho quando o portão fecha', async () => {
  const perna = new LegSupervisor({ nome: 'gate2', model: 'p2p', scenario: 'dl', deadlineMs: 100_000 });
  perna.armar();
  setTimeout(() => { perna.encerrarForcado('fechamento-de-teste').catch(() => {}); }, 80);

  const r = await runBounded(5000, 8, async () => { await sleep(5); }, { gate: perna });

  assert.ok(r.interrompidoPorPortao, 'o retorno sinaliza a interrupção pelo portão');
  assert.ok(r.iniciadas < 5000, 'nem todas as tarefas chegaram a iniciar');
  assert.equal(r.naoIniciadas, 5000 - r.iniciadas);
  assert.equal(r.falhas, 0, 'fechar o portão não é falha de tarefa');
});

// ---------------------------------------------------------------------
// 9 e 10. Fluxo normal e ausência de órfãos
// ---------------------------------------------------------------------

test('9: fluxo normal não é afetado pelo prazo e a perna encerra desarmada', async () => {
  const perna = new LegSupervisor({ nome: 'normal', model: 'p2p', scenario: 'dl', deadlineMs: 60_000 });
  perna.armar();

  const marks = new EmissionMarks();
  const falso = { xAdd: async () => `${Date.now()}-0` };
  const enviadas = await produce(falso, 'stream', 300, {
    scenario: 'dl-normal', messageSize: 256, runId: 'rDL', emitterId: 'producer-1',
    burst: true, burstConcurrency: 16, marks, gate: perna,
  });

  assert.equal(enviadas, 300, 'o caminho feliz devolve a contagem íntegra');
  assert.equal(perna.expirado, false);
  assert.equal(perna.aberto, true);

  await perna.encerrarNormal();
  assert.equal(perna.aberto, false);
  const c = accountEmission({ planejadas: 300, marks, naoEnviadas: 0 });
  assert.equal(c.confirmadas, 300);
  assert.equal(c.desconhecidas, 0);
});

test('10: encerramento forçado destrói só as conexões da perna, não o cliente principal', async (t) => {
  if (!(await garantirRedis())) return t.skip('redis-server indisponível');

  const diagnostics = setRunDiagnostics(new ConnectionDiagnostics());
  const principal = await clientePrincipal();   // NÃO registrado na perna
  const perna = novaPerna(60_000, diagnostics);

  const { client: a } = trackedDuplicate(principal, { component: 'p2p:a', model: 'p2p', scenario: 'dl' });
  const { client: b } = trackedDuplicate(principal, { component: 'p2p:b', model: 'p2p', scenario: 'dl' });
  await a.connect(); await b.connect();

  assert.equal(perna.snapshot().conexoesRegistradas, 2, 'só os clientes da perna são registrados');

  await perna.encerrarForcado('teste-de-isolamento');

  assert.equal(a.isOpen, false, 'cliente da perna destruído');
  assert.equal(b.isOpen, false, 'cliente da perna destruído');
  assert.equal(principal.isOpen, true, 'o cliente principal da corrida NÃO pode ser destruído');
  assert.equal(await principal.ping(), 'PONG', 'e continua funcional para a próxima perna');

  const snap = perna.snapshot();
  assert.equal(snap.encerramentos.length, 2);
  assert.ok(snap.encerramentos.every((e) => e.resultado === 'disconnect'));

  setLegSupervisor(null); setRunDiagnostics(null);
  await principal.quit();
});

test('10b: encerrarCliente nunca trava quando o Redis sumiu', async (t) => {
  if (!(await garantirRedis())) return t.skip('redis-server indisponível');

  const c = createClient({ url: URL });
  c.on('error', () => {});
  await c.connect();
  derrubarRedis();
  await sleep(600);   // garante que o cliente está em reconexão, com fila ativa

  const t0 = performance.now();
  const resultado = await encerrarCliente(c, null, { graceMs: 600 });
  const decorrido = performance.now() - t0;

  // O contrato é: termina em tempo limitado e deixa o cliente fechado. Qual das
  // vias terminais foi usada depende de o quit() rejeitar ou travar.
  assert.ok(decorrido < 3000, `fechamento limitado pelo prazo (levou ${decorrido.toFixed(0)}ms)`);
  assert.equal(c.isOpen, false, 'o cliente precisa terminar fechado');
  assert.ok(
    ['quit', 'disconnect-forcado', 'ja-fechado'].includes(resultado),
    `via de encerramento inesperada: ${resultado}`,
  );

  await garantirRedis();
});

test('prazo padrão existe e é um valor declarado', () => {
  assert.equal(typeof DEFAULT_LEG_DEADLINE_MS, 'number');
  assert.ok(DEFAULT_LEG_DEADLINE_MS > 0);
});
