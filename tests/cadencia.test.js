// Testes focalizados da cadência global — cenário C4C (Etapa 4).
//
// Sem Redis e sem dependências novas: o mecanismo de cadência é puro
// agendamento, e clientes falsos isolam o comportamento de emissão. A validação
// de ponta a ponta fica nos pilotos reduzidos.
//
// Executar:  node --test tests/cadencia.test.js

import { performance } from 'node:perf_hooks';
import { readFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import test from 'node:test';
import assert from 'node:assert/strict';

import {
  GlobalPacer,
  usaOrquestracaoDeVolume,
  resolveCadence,
  formatCadence,
  CADENCE_TOLERANCE,
} from '../src/load-runner/pacer.js';
import {
  runBounded,
  EmissionMarks,
  summarizeEmission,
  DEFAULT_BURST_CONCURRENCY,
} from '../src/load-runner/burst.js';
import { produce } from '../src/p2p/producer.js';
import { publish } from '../src/pubsub/publisher.js';
import { Ledger, reconcileP2P } from '../src/common/dedup.js';
import { printBurst } from '../src/load-runner/scenario-runner.js';

const RAIZ = new URL('..', import.meta.url).pathname;

function lerCenario(id) {
  return JSON.parse(readFileSync(`${RAIZ}experiments/scenarios/${id}.json`, 'utf-8'));
}

function lerFonte(rel) {
  return readFileSync(`${RAIZ}${rel}`, 'utf-8');
}

// Cliente falso: registra instantes e ocupação simultânea.
function fakeClient({ delayMs = 0, falharEm = -1 } = {}) {
  const estado = { instantes: [], emVoo: 0, maxEmVoo: 0, payloads: [], n: 0 };
  const op = async (payload) => {
    estado.n++;
    if (estado.n === falharEm) throw Object.assign(new Error('Socket closed unexpectedly'), { name: 'SocketClosedError' });
    estado.emVoo++;
    if (estado.emVoo > estado.maxEmVoo) estado.maxEmVoo = estado.emVoo;
    estado.instantes.push(performance.now());
    estado.payloads.push(payload);
    if (delayMs > 0) await new Promise((r) => setTimeout(r, delayMs));
    estado.emVoo--;
    return 1;
  };
  return {
    estado,
    xAdd: async (_s, _id, { payload }) => op(payload),
    publish: async (_c, payload) => op(payload),
  };
}

// Executa `total` aquisições repartidas entre `emissores`, todos compartilhando
// o mesmo pacer, com concorrência limitada — a topologia real do C4C.
async function emitirComCadencia(pacer, { total, emissores, concorrencia = 32, duranteCada = null }) {
  const instantes = [];
  const porEmissor = Array.from({ length: emissores }, () => 0);
  const quota = Math.floor(total / emissores);
  await Promise.all(Array.from({ length: emissores }, (_, e) =>
    runBounded(quota, concorrencia, async (i) => {
      await pacer.acquire();
      instantes.push(performance.now());
      porEmissor[e]++;
      if (duranteCada) duranteCada(instantes.length, e, i);
    })));
  instantes.sort((a, b) => a - b);
  return { instantes, porEmissor };
}

// Maior número de liberações dentro de qualquer janela deslizante de `janelaMs`.
function picoEmJanela(instantes, janelaMs) {
  let pico = 0, j = 0;
  for (let i = 0; i < instantes.length; i++) {
    while (instantes[i] - instantes[j] > janelaMs) j++;
    if (i - j + 1 > pico) pico = i - j + 1;
  }
  return pico;
}

function travarEventLoop(ms) {
  const fim = performance.now() + ms;
  while (performance.now() < fim) { /* bloqueio deliberado */ }
}

// ---------------------------------------------------------------------
// 1. O C4B continua sem cadência
// ---------------------------------------------------------------------

test('1: o C4B continua sem cadência — por configuração, por recusa e por comportamento', async () => {
  // (a) o cenário oficial do C4B não declara cadência e resolveCadence devolve null
  for (const id of ['c4b-rajada', 'c4b-rajada-piloto']) {
    const cen = lerCenario(id);
    assert.equal(cen.pattern, 'burst');
    assert.equal(cen.cadenceRatePerSecond, undefined, `${id} não pode declarar cadência`);
    assert.equal(resolveCadence(cen), null, `${id} tem de resolver para SEM cadência`);
  }

  // (b) garantia estrutural: declarar cadência num cenário 'burst' é recusado,
  //     não silenciosamente ignorado — não há como rodar o C4B cadenciado por engano
  assert.throws(
    () => resolveCadence({ id: 'x', pattern: 'burst', cadenceRatePerSecond: 1000 }),
    /pattern 'burst' é por definição SEM cadência/,
  );

  // (c) comportamento: sem pacer, a emissão não tem nenhuma espera entre mensagens
  const c = fakeClient();
  const t0 = performance.now();
  const enviadas = await produce(c, 'stream', 200, {
    scenario: 'ut-c4b', messageSize: 0, runId: 'rB', emitterId: 'producer-1',
    burst: true, burstConcurrency: 32,
  });
  const span = performance.now() - t0;
  assert.equal(enviadas, 200);
  // A 1000 msg/s, 200 mensagens levariam ~199 ms. Sem cadência tem de ser muito menos.
  assert.ok(span < 100, `rajada levou ${span.toFixed(1)}ms — não deveria haver espera de cadência`);
});

// ---------------------------------------------------------------------
// 2. O C4C respeita a cadência global agregada
// ---------------------------------------------------------------------

test('2: a cadência observada fica dentro da tolerância da nominal declarada', async () => {
  const pacer = new GlobalPacer({ nominalRatePerSecond: 1000 });
  const { instantes } = await emitirComCadencia(pacer, { total: 1500, emissores: 3 });

  const s = pacer.snapshot();
  assert.equal(s.tickets, 1500);
  assert.equal(s.nominalRatePerSecond, 1000);
  assert.ok(Math.abs(s.relativeDeviation) <= CADENCE_TOLERANCE,
    `desvio ${(s.relativeDeviation * 100).toFixed(2)}% excede a tolerância de ${CADENCE_TOLERANCE * 100}%`);
  assert.equal(s.sustentou, true);

  // O span total tem de ser compatível com a taxa pedida, não instantâneo.
  const span = instantes[instantes.length - 1] - instantes[0];
  assert.ok(span > 1200, `span de ${span.toFixed(0)}ms é curto demais para 1500 msgs a 1000/s`);
});

// ---------------------------------------------------------------------
// 3. Três emissores não multiplicam a taxa por três
// ---------------------------------------------------------------------

test('3: um agendador compartilhado não multiplica a taxa pelo número de emissores', async () => {
  const NOMINAL = 500;
  const TOTAL = 900;

  // Compartilhado (o desenho do C4C): a taxa é do agregado.
  const compartilhado = new GlobalPacer({ nominalRatePerSecond: NOMINAL });
  const r = await emitirComCadencia(compartilhado, { total: TOTAL, emissores: 3 });
  const sCompartilhado = compartilhado.snapshot();

  assert.ok(Math.abs(sCompartilhado.relativeDeviation) <= CADENCE_TOLERANCE,
    `agregado ${sCompartilhado.observedRatePerSecond.toFixed(1)}/s fora da tolerância para nominal ${NOMINAL}/s`);
  // Carga efetivamente repartida entre os três, não concentrada num só.
  assert.deepEqual(r.porEmissor, [300, 300, 300]);

  // CONTRAFACTUAL: um agendador POR EMISSOR daria ~3× a taxa nominal. É o erro
  // que o desenho evita, e só um teste comparativo demonstra que ele é evitado.
  const porEmissor = Array.from({ length: 3 }, () => new GlobalPacer({ nominalRatePerSecond: NOMINAL }));
  const t0 = performance.now();
  await Promise.all(porEmissor.map((p) =>
    runBounded(TOTAL / 3, 32, async () => { await p.acquire(); })));
  const spanIndividual = performance.now() - t0;
  const taxaIndividual = (TOTAL - 1) / (spanIndividual / 1000);

  assert.ok(taxaIndividual > NOMINAL * 2,
    `o contrafactual deveria beirar ${NOMINAL * 3}/s, deu ${taxaIndividual.toFixed(0)}/s`);
  assert.ok(sCompartilhado.observedRatePerSecond < taxaIndividual / 2,
    'o agendador compartilhado tem de ficar muito abaixo do caso com um agendador por emissor');
});

// ---------------------------------------------------------------------
// 4. Atrasos do event loop não geram rajadas de compensação
// ---------------------------------------------------------------------

test('4: uma pausa do event loop não produz rajada de compensação', async () => {
  const NOMINAL = 1000;
  const TOTAL = 3000;
  const PAUSA_MS = 500;

  const pacer = new GlobalPacer({ nominalRatePerSecond: NOMINAL });
  const { instantes } = await emitirComCadencia(pacer, {
    total: TOTAL, emissores: 3,
    duranteCada: (n) => { if (n === 500) travarEventLoop(PAUSA_MS); },
  });
  const s = pacer.snapshot();

  // (a) A propriedade central: a taxa realizada NUNCA ultrapassa a nominal.
  //     Um agendador compensador passaria dela para "recuperar" a pausa.
  assert.ok(s.observedRatePerSecond <= NOMINAL * (1 + CADENCE_TOLERANCE),
    `taxa observada ${s.observedRatePerSecond.toFixed(1)}/s ultrapassou a nominal — houve compensação`);

  // (b) A dívida da pausa foi explicitamente descartada, não enfileirada.
  assert.ok(s.tempoDescartadoMs > PAUSA_MS * 0.5,
    `apenas ${s.tempoDescartadoMs.toFixed(0)}ms descartados para uma pausa de ${PAUSA_MS}ms`);
  assert.ok(s.rereservas > 0, 'tarefas acordadas atrasadas deveriam ter reservado outro instante');

  // (c) Nenhuma janela curta concentra o lote acumulado. A ~1000/s, uma janela
  //     de 50 ms comporta ~50 mensagens; aceitamos o dobro como folga de jitter.
  const pico = picoEmJanela(instantes, 50);
  const tetoNominal = NOMINAL * 0.050;
  assert.ok(pico <= tetoNominal * 2,
    `pico de ${pico} liberações em 50ms (teto nominal ${tetoNominal}) indica rajada de compensação`);

  // (d) CONTRAFACTUAL: a agenda ingênua "t0 + k × intervalo" devolveria a pausa
  //     inteira de uma vez. Mede-se quantas mensagens estariam vencidas.
  const intervalo = 1000 / NOMINAL;
  const vencidasNaAgendaIngenua = Math.floor(PAUSA_MS / intervalo);
  assert.ok(vencidasNaAgendaIngenua > tetoNominal * 2,
    'premissa do teste: a agenda ingênua teria mesmo um lote grande a compensar');
  assert.ok(pico < vencidasNaAgendaIngenua,
    `o pico observado (${pico}) teria de ficar bem abaixo das ${vencidasNaAgendaIngenua} vencidas da agenda ingênua`);

  // (e) E o mecanismo DECLARA que não sustentou a nominal, em vez de disfarçar.
  assert.equal(s.sustentou, false, 'com uma pausa de 500ms a cadência não pode ser dada como sustentada');
});

test('4b: a regra de agendamento nunca comprime duas liberações consecutivas', async () => {
  // Relógio controlado: dormir avança o tempo exatamente pelo pedido, de modo
  // que os instantes de liberação ficam determinísticos.
  let t = 0;
  const pacer = new GlobalPacer({
    nominalRatePerSecond: 100,            // intervalo de 10 ms
    clock: () => t,
    sleepFn: async (ms) => { t += ms; },
  });

  const liberacoes = [];
  for (let i = 0; i < 5; i++) { await pacer.acquire(); liberacoes.push(t); }
  // Pausa do event loop de 1 s: 100 mensagens estariam vencidas numa agenda ingênua.
  t += 1000;
  for (let i = 0; i < 5; i++) { await pacer.acquire(); liberacoes.push(t); }

  for (let i = 1; i < liberacoes.length; i++) {
    const gap = liberacoes[i] - liberacoes[i - 1];
    assert.ok(gap >= 10 - 1e-9 || gap === 0 && i === 5,
      `liberações ${i - 1}→${i} separadas por ${gap}ms, abaixo do intervalo nominal de 10ms`);
  }
  // A pausa foi contabilizada como descarte, não como crédito a compensar.
  assert.ok(pacer.tempoDescartadoMs >= 900, `descartado ${pacer.tempoDescartadoMs}ms de uma pausa de 1000ms`);
});

// ---------------------------------------------------------------------
// 5. A concorrência máxima permanece limitada
// ---------------------------------------------------------------------

test('5: o teto de concorrência é respeitado com a cadência ativa', async () => {
  const marks = new EmissionMarks();
  const pacer = new GlobalPacer({ nominalRatePerSecond: 2000 });
  const c = fakeClient({ delayMs: 5 });

  await produce(c, 'stream', 300, {
    scenario: 'ut-conc', messageSize: 0, runId: 'rC', emitterId: 'producer-1',
    burst: true, burstConcurrency: 8, marks, pacer,
  });

  // Ocupação de slots e operações em voo no Redis: dois tetos distintos, ambos
  // limitados pelo mesmo valor declarado.
  assert.ok(c.estado.maxEmVoo <= 8, `${c.estado.maxEmVoo} operações simultâneas no cliente, acima do teto 8`);
  assert.ok(marks.maxInFlight <= 8, `${marks.maxInFlight} em voo no Redis, acima do teto 8`);
  assert.ok(marks.maxInFlight >= 1);

  // runBounded reporta a ocupação diretamente.
  const r = await runBounded(200, 8, async () => { await pacer.acquire(); });
  assert.equal(r.limite, 8);
  assert.ok(r.maxOcupados <= 8, `ocupação máxima ${r.maxOcupados} acima do limite 8`);

  // E o teto declarado do projeto continua sendo um valor explícito.
  assert.equal(DEFAULT_BURST_CONCURRENCY, 32);
});

// ---------------------------------------------------------------------
// 6. Os dois cenários compartilham a mesma orquestração
// ---------------------------------------------------------------------

test('6: C4B e C4C usam a mesma orquestração e só diferem na cadência', () => {
  const b = lerCenario('c4b-rajada');
  const c = lerCenario('c4c-cadenciado-pareado');

  // Mesmo runner: é esta função única que decide a orquestração.
  assert.equal(usaOrquestracaoDeVolume(b), true);
  assert.equal(usaOrquestracaoDeVolume(c), true);
  assert.equal(usaOrquestracaoDeVolume({ pattern: 'constant' }), false);

  // Pareamento: a ÚNICA diferença experimental permitida é a cadência.
  const metadados = new Set(['id', 'name', 'description']);
  const esperadasDiferentes = new Set(['pattern', 'cadenceRatePerSecond']);
  const chaves = new Set([...Object.keys(b), ...Object.keys(c)]);
  for (const k of chaves) {
    if (metadados.has(k) || esperadasDiferentes.has(k)) continue;
    assert.deepEqual(c[k], b[k], `C4C diverge do C4B em '${k}': ${JSON.stringify(c[k])} ≠ ${JSON.stringify(b[k])}`);
  }
  assert.equal(c.pattern, 'paced');
  assert.equal(c.cadenceRatePerSecond, 1000);
  assert.deepEqual(resolveCadence(c), { ratePerSecond: 1000 });

  // Mesma verificação para o par de pilotos.
  const bp = lerCenario('c4b-rajada-piloto');
  const cp = lerCenario('c4c-cadenciado-piloto');
  for (const k of new Set([...Object.keys(bp), ...Object.keys(cp)])) {
    if (metadados.has(k) || esperadasDiferentes.has(k)) continue;
    assert.deepEqual(cp[k], bp[k], `piloto C4C diverge do piloto C4B em '${k}'`);
  }

  // Os prazos têm de acomodar a emissão nominal — não foram copiados sem conta.
  const emissaoNominalS = c.messages / c.cadenceRatePerSecond;
  assert.equal(emissaoNominalS, 100);
  const orcamentoS = 5 + emissaoNominalS + c.drainTimeoutMs / 1000 + 10; // preparação + emissão + drenagem + encerramento
  assert.ok(c.legDeadlineMs / 1000 >= orcamentoS,
    `prazo de perna ${c.legDeadlineMs / 1000}s não cobre o orçamento de ${orcamentoS}s`);
  // E ainda cobre uma emissão três vezes mais lenta que a nominal.
  assert.ok(c.legDeadlineMs / 1000 >= 5 + emissaoNominalS * 3 + c.drainTimeoutMs / 1000 + 10);

  const emissaoPilotoS = cp.messages / cp.cadenceRatePerSecond;
  assert.ok(cp.legDeadlineMs / 1000 >= 5 + emissaoPilotoS + cp.drainTimeoutMs / 1000 + 10);
});

test('6b: pattern "paced" sem cadência declarada é recusado', () => {
  assert.throws(() => resolveCadence({ id: 'x', pattern: 'paced' }), /exige cadenceRatePerSecond/);
  assert.throws(() => resolveCadence({ id: 'x', pattern: 'paced', cadenceRatePerSecond: 0 }), /exige cadenceRatePerSecond/);
  assert.throws(() => resolveCadence({ id: 'x', pattern: 'paced', cadenceRatePerSecond: -5 }), /exige cadenceRatePerSecond/);
  assert.throws(() => new GlobalPacer({ nominalRatePerSecond: 0 }), /taxa nominal inválida/);
});

// ---------------------------------------------------------------------
// 7. A reconciliação continua correta
// ---------------------------------------------------------------------

test('7: identidade e reconciliação não mudam sob cadência', async () => {
  const marks = new EmissionMarks();
  const pacer = new GlobalPacer({ nominalRatePerSecond: 3000 });
  const c = fakeClient();

  const enviadas = await produce(c, 'stream', 120, {
    scenario: 'ut-rec', messageSize: 256, runId: 'rR', emitterId: 'producer-1',
    burst: true, burstConcurrency: 16, marks, pacer,
  });
  assert.equal(enviadas, 120);

  // Um consumidor hipotético processa tudo exatamente uma vez.
  const ledger = new Ledger('grupo:ut');
  for (const p of c.estado.payloads) ledger.record(JSON.parse(p).mid);

  assert.equal(ledger.unique, 120);
  assert.equal(ledger.repeats, 0);
  assert.equal(ledger.missingId, 0, 'toda mensagem cadenciada tem de carregar mid');

  const rec = reconcileP2P({
    sent: enviadas, processed: ledger.events, unique: ledger.unique,
    repeats: ledger.repeats, missingId: ledger.missingId,
  });
  assert.equal(rec.unreconciled, 0);
  assert.equal(rec.consistent, true);
  assert.equal(rec.conclusiva, true);

  // Payload dimensionado igual ao da rajada.
  assert.ok(marks.payloadBytesMax <= 258, `payload de ${marks.payloadBytesMax}B acima do alvo de 256B`);
});

// ---------------------------------------------------------------------
// 8. Os marcos temporais preservam suas definições
// ---------------------------------------------------------------------

test('8: a espera da cadência fica FORA da janela de emissão dos marcos', async () => {
  const marks = new EmissionMarks();
  const pacer = new GlobalPacer({ nominalRatePerSecond: 500 }); // intervalo de 2 ms
  const c = fakeClient();

  const antes = performance.now();
  await produce(c, 'stream', 100, {
    scenario: 'ut-marcos', messageSize: 0, runId: 'rM', emitterId: 'producer-1',
    burst: true, burstConcurrency: 32, marks, pacer,
  });
  const e = summarizeEmission(marks);

  // Os quatro marcos continuam existindo com o mesmo significado.
  assert.equal(e.confirmedCount, 100);
  assert.equal(e.startedCount, 100);
  assert.ok(e.firstSendStartedAt !== null && e.lastSendStartedAt !== null && e.lastConfirmedAt !== null);
  assert.ok(e.lastConfirmedAt >= e.firstSendStartedAt);

  // O PRIMEIRO envio não é deslocado pela cadência: o primeiro bilhete é
  // liberado de imediato, então firstSendStartedAt fica junto do início real.
  assert.ok(e.firstSendStartedAt - antes < 50,
    `1º envio marcado ${(e.firstSendStartedAt - antes).toFixed(1)}ms após o início — a cadência deslocou o marco`);

  // A janela da taxa continua sendo [1º envio iniciado, última confirmação] e
  // reflete a cadência imposta, não um intervalo artificial.
  assert.ok(e.emissionMs > 150, `emissionMs=${e.emissionMs.toFixed(1)} curto demais para 100 msgs a 500/s`);
  assert.ok(e.emissionRatePerSecond < 500 * (1 + CADENCE_TOLERANCE) + 50);

  // markSendStarted só é chamado DEPOIS da espera: nenhuma operação fica
  // contabilizada como em voo enquanto apenas aguarda a cadência.
  assert.ok(marks.maxInFlight <= 32);
});

test('8b: a ordem no código é cadência → marco de início → envio → marco de confirmação', () => {
  for (const rel of ['src/p2p/producer.js', 'src/pubsub/publisher.js']) {
    const src = lerFonte(rel);
    const iCad = src.indexOf('pacer.acquire()');
    const iInicio = src.indexOf('marks.markSendStarted()');
    const iConfirma = src.indexOf('marks.markConfirmed()');
    assert.ok(iCad > -1 && iInicio > -1 && iConfirma > -1, `${rel}: pontos não encontrados`);
    assert.ok(iCad < iInicio, `${rel}: a espera da cadência tem de vir ANTES do marco de início`);
    assert.ok(iInicio < iConfirma, `${rel}: o marco de início tem de vir antes do de confirmação`);
  }
});

// ---------------------------------------------------------------------
// 9. Resiliência e deadlines continuam funcionando
// ---------------------------------------------------------------------

test('9: com o portão fechado a cadência não libera nem contabiliza nada', async () => {
  const portao = { aberto: true };
  const marks = new EmissionMarks();
  const pacer = new GlobalPacer({ nominalRatePerSecond: 200, gate: portao });
  const c = fakeClient();

  const tarefa = produce(c, 'stream', 500, {
    scenario: 'ut-portao', messageSize: 0, runId: 'rP', emitterId: 'producer-1',
    burst: true, burstConcurrency: 8, marks, gate: portao, pacer,
  });
  await new Promise((r) => setTimeout(r, 60));
  portao.aberto = false;
  const enviadas = await tarefa;

  assert.ok(enviadas < 500, 'o portão fechado tinha de interromper a emissão');
  assert.ok(pacer.bloqueadosPeloPortao > 0, 'aquisições após o fechamento têm de ser recusadas');
  const confirmadasNoFim = marks.confirmedCount;
  const emVooNoFim = c.estado.emVoo;
  await new Promise((r) => setTimeout(r, 120));
  assert.equal(marks.confirmedCount, confirmadasNoFim, 'nenhum marco pode ser atualizado após o fechamento');
  assert.equal(c.estado.emVoo, emVooNoFim, 'nenhuma operação pode ficar pendente após o fechamento');
});

test('9b: falha de emissão sob cadência preserva o parcial, como na rajada', async () => {
  const marks = new EmissionMarks();
  const pacer = new GlobalPacer({ nominalRatePerSecond: 2000 });
  const c = fakeClient({ falharEm: 40 });

  await assert.rejects(
    publish(c, 'canal', 200, {
      scenario: 'ut-falha', messageSize: 0, runId: 'rF', emitterId: 'publisher-1',
      burst: true, burstConcurrency: 8, marks, pacer,
    }),
    (err) => {
      assert.equal(err.name, 'BurstEmissionError');
      assert.ok(err.confirmadas > 0, 'o parcial confirmado tem de sobreviver à falha');
      // Erro de conexão APÓS a tentativa continua sendo incerto, nunca perda.
      assert.equal(err.naoEnviadas, 0);
      assert.ok(err.incertas >= 1);
      return true;
    },
  );
  assert.ok(marks.confirmedCount > 0);
});

// ---------------------------------------------------------------------
// 10. Os cenários históricos permanecem intactos
// ---------------------------------------------------------------------

test('10: cenários históricos e o JSON oficial do C4B não foram tocados', () => {
  const intocados = [
    'experiments/scenarios/c1-baseline.json',
    'experiments/scenarios/c2-fila-tarefas.json',
    'experiments/scenarios/c3-disseminacao-eventos.json',
    'experiments/scenarios/c4-alta-carga.json',
    'experiments/scenarios/c5-falha-consumidor.json',
    'experiments/scenarios/c4b-rajada.json',
    'experiments/scenarios/c4b-rajada-piloto.json',
    'src/load-runner/rate.js',
  ];
  for (const rel of intocados) {
    // Git estritamente em leitura: `git show` não altera índice nem árvore.
    const noHead = execFileSync('git', ['show', `HEAD:${rel}`], { cwd: RAIZ, encoding: 'utf-8' });
    assert.equal(lerFonte(rel), noHead, `${rel} foi modificado em relação ao HEAD`);
  }

  // E nenhum cenário histórico pode ter virado cenário de volume por acidente.
  for (const id of ['c1-baseline', 'c2-fila-tarefas', 'c3-disseminacao-eventos', 'c4-alta-carga', 'c5-falha-consumidor']) {
    const cen = lerCenario(id);
    assert.equal(usaOrquestracaoDeVolume(cen), false, `${id} não pode usar a orquestração de volume`);
    assert.equal(resolveCadence(cen), null, `${id} não pode ter cadência do C4C`);
    assert.ok(cen.rate !== undefined, `${id} continua usando rate × duration`);
  }
});

// ---------------------------------------------------------------------
// 11. O resumo identifica nominal, observada e desvio
// ---------------------------------------------------------------------

function capturarPrintBurst(resultado) {
  const linhas = [];
  const original = console.log;
  console.log = (...args) => linhas.push(args.join(' '));
  try { printBurst(resultado); } finally { console.log = original; }
  return linhas.join('\n');
}

function resultadoFalso({ cadencia }) {
  const marks = new EmissionMarks();
  marks.firstSendStartedAt = 100; marks.lastSendStartedAt = 1090;
  marks.lastConfirmedAt = 1100; marks.confirmedCount = 1000; marks.startedCount = 1000;
  marks.payloadBytesFirst = 10240; marks.payloadBytesExactFirst = 10240;
  marks.payloadBytesMin = 10238; marks.payloadBytesMax = 10241; marks.maxInFlight = 4;
  return {
    status: 'concluida',
    burst: {
      pattern: cadencia ? 'paced' : 'burst',
      cadencia,
      concurrency: 32, readBatch: 100, drainTimeoutMs: 180000, fase: 'encerramento',
      contabilidade: { planejadas: 1000, iniciadas: 1000, confirmadas: 1000, naoEnviadas: 0, incertas: 0, desconhecidas: 0, naoIniciadas: 0 },
      emission: summarizeEmission(marks),
      reception: { firstReceivedAt: 110, lastReceivedAt: 1150, receptionSpanMs: 1040 },
      drain: { postEmissionMs: 50, overlapped: false, overlapMs: null },
      completionReason: 'reconciliado-e-sem-pendencias',
      pendingFinal: 0, uniqueProcessed: 1000, falhas: [],
      perna: { deadlineMs: 600000, decorridoMs: 3000, expirado: false, motivo: null, conexoesRegistradas: 0, encerramentos: [] },
      conexoes: null,
    },
  };
}

test('11: o resumo mostra cadência nominal, taxa observada e desvio', async () => {
  const pacer = new GlobalPacer({ nominalRatePerSecond: 1000 });
  await emitirComCadencia(pacer, { total: 600, emissores: 3 });
  const cad = pacer.snapshot();

  const saida = capturarPrintBurst(resultadoFalso({ cadencia: cad }));

  assert.match(saida, /--- cadenciado ---/);
  assert.match(saida, /nominal 1000 msg\/s/);
  assert.match(saida, /observada \d+(\.\d+)? msg\/s/);
  assert.match(saida, /desvio -?\d+\.\d+%/);
  assert.match(saida, /liberações: 600/);
  assert.match(saida, /atraso médio/);
  assert.match(saida, /nunca compensado/);
  assert.match(saida, /máximo observado em voo no Redis/);
  assert.match(saida, /cadência sustentada|CADÊNCIA NÃO SUSTENTADA/);

  // E o mesmo resumo, SEM cadência, não inventa nenhuma linha de cadência.
  const semCadencia = capturarPrintBurst(resultadoFalso({ cadencia: null }));
  assert.match(semCadencia, /--- rajada ---/);
  assert.doesNotMatch(semCadencia, /nominal \d+ msg\/s/);
  assert.doesNotMatch(semCadencia, /cadência global/);
});

test('11b: o resumo declara explicitamente quando a cadência não foi sustentada', () => {
  const cadRuim = {
    nominalRatePerSecond: 1000, intervalMs: 1, tickets: 1000,
    primeiraLiberacaoAt: 0, ultimaLiberacaoAt: 2000, spanMs: 2000,
    observedRatePerSecond: 499.5, relativeDeviation: -0.5005, tolerance: 0.05,
    sustentou: false, atrasados: 900, fracaoAtrasada: 0.9, atrasoMedioMs: 1.1,
    atrasoMaxMs: 520, rereservas: 90, tempoDescartadoMs: 980, bloqueadosPeloPortao: 0,
  };
  const saida = capturarPrintBurst(resultadoFalso({ cadencia: cadRuim }));
  assert.match(saida, /CADÊNCIA NÃO SUSTENTADA/);
  assert.match(saida, /o controle não impôs a cadência pedida/);
  assert.match(saida, /-50\.05%/);

  // formatCadence sozinho também carrega as três grandezas.
  const linha = formatCadence(cadRuim);
  assert.match(linha, /nominal 1000 msg\/s/);
  assert.match(linha, /observada 499\.5 msg\/s/);
  assert.match(linha, /desvio -50\.05%/);
});

// ---------------------------------------------------------------------
// Divergência 570 × 571 do resumo de corrida interrompida
// ---------------------------------------------------------------------

test('divergência 570/571: o contador do worker é atualizado ANTES do XACK', () => {
  const src = lerFonte('src/load-runner/scenario-runner.js');
  const corpo = src.slice(
    src.indexOf('async function runBurstWorker'),
    src.indexOf('async function runP2PBurst'),
  );
  assert.ok(corpo.length > 0, 'runBurstWorker não localizado');

  const iRecebidas = corpo.indexOf('messagesReceived.inc');
  const iLedger = corpo.indexOf('ledger.record(data.mid)');
  const iProcessadas = corpo.indexOf('processadas++');
  const iAck = corpo.indexOf('await workerClient.xAck');
  assert.ok([iRecebidas, iLedger, iProcessadas, iAck].every((i) => i > -1), 'pontos não localizados');

  // A causa da divergência era `processadas++` depois do `await` do XACK: uma
  // interrupção entre os dois contava a mensagem no ledger e não no worker.
  assert.ok(iProcessadas < iAck,
    'processadas++ tem de vir ANTES do await do XACK, senão uma interrupção separa os contadores');

  // Os três pontos de contagem do mesmo evento ficam no mesmo trecho síncrono:
  // nenhum `await` entre eles, logo nenhuma interrupção pode separá-los.
  //
  // Os comentários são removidos antes da checagem: o trecho EXPLICA a correção
  // citando a palavra `await`, e procurá-la no texto bruto acusaria o próprio
  // comentário que documenta o conserto.
  const semComentarios = corpo
    .slice(iRecebidas, iProcessadas)
    .split('\n')
    .filter((l) => !l.trim().startsWith('//'))
    .join('\n');
  assert.equal(semComentarios.includes('await'), false,
    'não pode haver ponto de suspensão entre messagesReceived.inc, ledger.record e processadas++');

  // O XACK continua DEPOIS do registro — processar sem confirmar é justamente o
  // caminho que gera reentrega, o fenômeno medido pela Etapa 1.
  assert.ok(iLedger < iAck, 'o registro no ledger tem de preceder o XACK');
});
