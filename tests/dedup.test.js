// Testes focalizados da instrumentação de identidade/duplicação.
// Sem dependências novas: usa o runner de testes embutido do Node (node --test).
//
// Executar:  node --test tests/dedup.test.js

import { readFileSync } from 'node:fs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { Ledger, buildRunId, buildMessageId, reconcileP2P, reconcilePubSub } from '../src/common/dedup.js';
import { printReconciliation } from '../src/load-runner/scenario-runner.js';

// Captura as linhas de console.log emitidas durante fn() e restaura console.log
// mesmo se fn() lançar.
function capturarSaida(fn) {
  const linhas = [];
  const original = console.log;
  console.log = (...args) => linhas.push(args.join(' '));
  try {
    fn();
  } finally {
    console.log = original;
  }
  return linhas;
}

test('identidade não colide entre emissores nem entre execuções', () => {
  const runA = buildRunId();
  const runB = buildRunId();
  assert.notEqual(runA, runB, 'duas corridas não podem compartilhar runId');

  // Mesmo índice de sequência, emissores diferentes: o seq sozinho colidiria.
  assert.notEqual(buildMessageId(runA, 'producer-1', 0), buildMessageId(runA, 'producer-2', 0));
  // Mesmo emissor e mesmo seq, corridas diferentes.
  assert.notEqual(buildMessageId(runA, 'producer-1', 0), buildMessageId(runB, 'producer-1', 0));
  // Determinístico dentro da mesma corrida.
  assert.equal(buildMessageId(runA, 'producer-1', 7), buildMessageId(runA, 'producer-1', 7));
});

test('P2P: escopo é o grupo — dois workers processando o mesmo ID é repetição', () => {
  const grupo = new Ledger('grupo:c-group');
  const mid = buildMessageId('r1', 'producer-1', 42);

  assert.equal(grupo.record(mid), true, 'worker-1: primeiro processamento');
  assert.equal(grupo.record(mid), false, 'worker-2: mesmo ID, mesmo grupo → repetição');

  assert.equal(grupo.unique, 1);
  assert.equal(grupo.repeats, 1);
  assert.equal(grupo.events, 2);
  assert.deepEqual(grupo.repeatedIds, [mid]);
});

test('Pub/Sub: escopo é o assinante — fan-out não é duplicação', () => {
  const mid = buildMessageId('r1', 'publisher-1', 9);
  const assinantes = ['subscriber-1', 'subscriber-2', 'subscriber-3', 'subscriber-4']
    .map((nome) => ({ nome, ledger: new Ledger(`assinante:${nome}`) }));

  // O mesmo evento entregue aos quatro assinantes: quatro entregas legítimas.
  for (const { ledger } of assinantes) assert.equal(ledger.record(mid), true);
  for (const { ledger } of assinantes) {
    assert.equal(ledger.repeats, 0, 'fan-out jamais conta como duplicação');
    assert.equal(ledger.unique, 1);
  }

  // Repetição para o MESMO assinante, sim, é duplicação.
  assert.equal(assinantes[0].ledger.record(mid), false);
  assert.equal(assinantes[0].ledger.repeats, 1);
  assert.equal(assinantes[1].ledger.repeats, 0, 'os demais assinantes não são afetados');
});

test('C5 normal: abandono antes do processamento + recuperação = um processamento, não repetição', () => {
  const grupo = new Ledger('grupo:c5-group');
  const abandonadas = new Ledger('abandonadas:c5-group');
  const mid = buildMessageId('r1', 'producer-1', 100);

  // runFailingWorker: lote entregue via XREADGROUP e abandonado ANTES de processar.
  // Nada entra no ledger do grupo — só no diagnóstico.
  abandonadas.record(mid);

  // recoverPendingMessages: XAUTOCLAIM reclama e processa pela primeira vez.
  assert.equal(grupo.record(mid), true, 'recuperação após abandono é o 1º processamento');

  assert.equal(grupo.repeats, 0, 'reentrega não pode ser contada como processamento repetido');
  assert.equal(grupo.unique, 1);
  assert.equal(abandonadas.events, 1);
});

test('injeção controlada: processar, não dar XACK e recuperar = repetição detectada', () => {
  const grupo = new Ledger('grupo:injecao');
  const mid = buildMessageId('r1', 'producer-1', 100);

  // worker-1 REGISTRA o processamento e não confirma.
  assert.equal(grupo.record(mid), true);
  // XAUTOCLAIM entrega a worker-2, que processa de novo.
  assert.equal(grupo.record(mid), false);

  assert.equal(grupo.repeats, 1, 'o contador precisa detectar a repetição real');
});

test('payload sem mid é contabilizado à parte, nunca como ID único silencioso', () => {
  const l = new Ledger('legado');
  assert.equal(l.record(undefined), true);
  assert.equal(l.record(''), true);
  assert.equal(l.unique, 0, 'sem mid não entra no conjunto de únicos');
  assert.equal(l.missingId, 2);
  assert.equal(l.events, 2);
});

test('reconciliação P2P: fecha quando únicos + perdas = enviadas', () => {
  const grupo = new Ledger('g');
  for (let i = 0; i < 4500; i++) grupo.record(buildMessageId('r1', 'producer-1', i));

  const rec = reconcileP2P({
    sent: 4500,
    processed: grupo.events,
    unique: grupo.unique,
    repeats: grupo.repeats,
    lost: 0,
    abandonedDeliveries: 1,
  });

  assert.equal(rec.unique, 4500);
  assert.equal(rec.repeats, 0);
  assert.equal(rec.unreconciled, 0);
  assert.equal(rec.consistent, true);
  assert.equal(rec.abandonedDeliveries, 1, 'diagnóstico fica fora do balanço');
});

test('reconciliação P2P: saldo faltante aparece e não é mascarado', () => {
  const rec = reconcileP2P({ sent: 1000, processed: 990, unique: 990, repeats: 0, lost: 0 });
  assert.equal(rec.unreconciled, 10);
  assert.equal(rec.consistent, false, 'a inconsistência precisa ser visível');
});

test('reconciliação P2P: repetição mantém a conta coerente', () => {
  // 1000 enviadas, 1001 processamentos porque 1 ID foi processado duas vezes.
  const rec = reconcileP2P({ sent: 1000, processed: 1001, unique: 1000, repeats: 1, lost: 0 });
  assert.equal(rec.unreconciled, 0);
  assert.equal(rec.consistent, true);
});

test('reconciliação Pub/Sub: denominador é oportunidade de entrega, por assinante', () => {
  const published = 3000;
  const subscribers = ['subscriber-1', 'subscriber-2', 'subscriber-3', 'subscriber-4'].map((name) => {
    const ledger = new Ledger(name);
    for (let i = 0; i < published; i++) ledger.record(buildMessageId('r1', 'publisher-1', i));
    return { name, ledger };
  });

  const rec = reconcilePubSub({ published, subscribers });

  assert.equal(rec.deliveryOpportunities, 12000, '3000 × 4 assinantes');
  assert.equal(rec.totalDeliveries, 12000);
  assert.equal(rec.totalRepeats, 0, 'fan-out completo não gera repetição');
  assert.equal(rec.consistent, true);
  for (const s of rec.perSubscriber) assert.equal(s.unreconciled, 0);
});

test('reconciliação Pub/Sub: perda medida entra como grandeza própria e o resto não vira perda', () => {
  const published = 4500;
  const ledger = new Ledger('subscriber-1');
  for (let i = 0; i < 3540; i++) ledger.record(buildMessageId('r1', 'publisher-1', i));

  const rec = reconcilePubSub({ published, subscribers: [{ name: 'subscriber-1', ledger, lost: 960 }] });
  const s = rec.perSubscriber[0];

  assert.equal(s.unique, 3540);
  assert.equal(s.lost, 960);
  assert.equal(s.unreconciled, 0, '3540 + 960 = 4500');
  assert.equal(rec.consistent, true);

  // Com uma perda medida menor, o resto permanece "não reconciliado" — não é
  // reclassificado como perda por desconexão.
  const rec2 = reconcilePubSub({ published, subscribers: [{ name: 'subscriber-1', ledger, lost: 900 }] });
  assert.equal(rec2.perSubscriber[0].unreconciled, 60);
  assert.equal(rec2.consistent, false);
});

// ---------------------------------------------------------------------
// Correção 1 — mensagens sem identidade aparecem explicitamente
// ---------------------------------------------------------------------

test('Correção 1 (P2P): mensagem sem mid aparece explicitamente no diagnóstico, nunca como perda', () => {
  const grupo = new Ledger('grupo:c-group');
  grupo.record(buildMessageId('r1', 'producer-1', 0));
  grupo.record(undefined); // payload sem mid — simula registro de corrida anterior ao campo
  grupo.record(buildMessageId('r1', 'producer-1', 1));

  assert.equal(grupo.missingId, 1);

  const rec = reconcileP2P({
    sent: 3,
    processed: grupo.events,
    unique: grupo.unique,
    repeats: grupo.repeats,
    lost: 0,
    missingId: grupo.missingId,
  });

  // O campo existe e carrega o valor correto — este é o ponto que estava
  // ausente antes da correção.
  assert.equal(rec.missingId, 1);
  // Nunca dobra sobre `lost`: a ausência de identidade não é perda.
  assert.equal(rec.lost, 0);

  const linhas = capturarSaida(() => printReconciliation({ reconciliation: rec }));
  const linha = linhas.find((l) => l.includes('sem identidade'));
  assert.ok(linha, 'a linha de diagnóstico precisa aparecer no resumo impresso');
  assert.match(linha, /\b1\b/, 'a contagem de 1 mensagem sem identidade precisa estar na linha');
  assert.ok(!/perdid/i.test(linha), 'a linha não pode chamar isso de perda');
});

test('Correção 1 (Pub/Sub): mensagem sem mid aparece no assinante correspondente, não nos demais', () => {
  const ledgerA = new Ledger('assinante:subscriber-1');
  const ledgerB = new Ledger('assinante:subscriber-2');

  ledgerA.record(buildMessageId('r1', 'publisher-1', 0));
  ledgerA.record(undefined); // só subscriber-1 recebeu um payload sem mid
  ledgerB.record(buildMessageId('r1', 'publisher-1', 0));

  const rec = reconcilePubSub({
    published: 1,
    subscribers: [
      { name: 'subscriber-1', ledger: ledgerA },
      { name: 'subscriber-2', ledger: ledgerB },
    ],
  });

  const subA = rec.perSubscriber.find((s) => s.name === 'subscriber-1');
  const subB = rec.perSubscriber.find((s) => s.name === 'subscriber-2');
  assert.equal(subA.missingId, 1);
  assert.equal(subB.missingId, 0, 'subscriber-2 nunca recebeu payload sem mid — não pode herdar a contagem de A');

  const linhas = capturarSaida(() => printReconciliation({ reconciliation: rec }));
  const idxA = linhas.findIndex((l) => l.includes('subscriber-1:'));
  const idxB = linhas.findIndex((l) => l.includes('subscriber-2:'));
  assert.ok(idxA >= 0 && idxB >= 0);

  // A linha de "sem identidade" tem que vir logo após subscriber-1, não após subscriber-2.
  assert.ok(linhas[idxA + 1].includes('sem identidade'), 'o diagnóstico de subscriber-1 precisa estar associado a ele');
  assert.ok(!linhas[idxB + 1]?.includes('sem identidade'), 'subscriber-2 não pode exibir diagnóstico que não é dele');
});

// ---------------------------------------------------------------------
// Correção 2 — amostra de IDs repetidos no assinante correto
// ---------------------------------------------------------------------

test('Correção 2: repetição no mesmo assinante Pub/Sub exibe o ID correto, associado a ele', () => {
  const mid = buildMessageId('r1', 'publisher-1', 5);
  const ledgerA = new Ledger('assinante:subscriber-1');
  const ledgerB = new Ledger('assinante:subscriber-2');

  ledgerA.record(mid);
  ledgerA.record(mid); // repetição real, só para subscriber-1
  ledgerB.record(mid); // mesma mensagem, outro assinante — entrega legítima (fan-out)

  const rec = reconcilePubSub({
    published: 1,
    subscribers: [
      { name: 'subscriber-1', ledger: ledgerA },
      { name: 'subscriber-2', ledger: ledgerB },
    ],
  });

  const subA = rec.perSubscriber.find((s) => s.name === 'subscriber-1');
  const subB = rec.perSubscriber.find((s) => s.name === 'subscriber-2');
  assert.equal(subA.repeats, 1);
  assert.deepEqual(subA.repeatedIds, [mid]);
  assert.equal(subB.repeats, 0, 'fan-out para subscriber-2 não é repetição');
  assert.deepEqual(subB.repeatedIds, []);

  const linhas = capturarSaida(() => printReconciliation({ reconciliation: rec }));
  const idxA = linhas.findIndex((l) => l.includes('subscriber-1:'));
  const idxB = linhas.findIndex((l) => l.includes('subscriber-2:'));

  const amostraA = linhas.slice(idxA, idxA + 3).find((l) => l.includes('amostra de IDs repetidos'));
  assert.ok(amostraA, 'a amostra precisa aparecer junto de subscriber-1');
  assert.ok(amostraA.includes(mid), 'o ID exibido precisa ser o ID real repetido');

  const blocoB = linhas.slice(idxB, idxB + 3);
  assert.ok(
    !blocoB.some((l) => l.includes('amostra de IDs repetidos')),
    'subscriber-2 não pode exibir amostra — ele não teve repetição, só recebeu o fan-out legítimo',
  );
});

test('Correção 2: fan-out entre assinantes diferentes nunca aparece como duplicação no resumo', () => {
  const mid = buildMessageId('r1', 'publisher-1', 7);
  const subscribers = ['subscriber-1', 'subscriber-2', 'subscriber-3'].map((name) => {
    const ledger = new Ledger(`assinante:${name}`);
    ledger.record(mid); // mesmo mid entregue aos três — fan-out, uma vez cada
    return { name, ledger };
  });

  const rec = reconcilePubSub({ published: 1, subscribers });
  for (const s of rec.perSubscriber) {
    assert.equal(s.repeats, 0);
    assert.deepEqual(s.repeatedIds, []);
  }

  const linhas = capturarSaida(() => printReconciliation({ reconciliation: rec }));
  assert.ok(
    !linhas.some((l) => l.includes('amostra de IDs repetidos')),
    'nenhuma linha de amostra pode aparecer quando a única razão do mid se repetir entre ledgers é fan-out',
  );
});

// ---------------------------------------------------------------------
// Verificações de regressão exigidas pela revisão
// ---------------------------------------------------------------------

test('o balanço de reconciliação continua apontando inconsistências mesmo com missingId presente', () => {
  const grupo = new Ledger('grupo:g');
  grupo.record(buildMessageId('r1', 'producer-1', 0));
  grupo.record(undefined);

  const rec = reconcileP2P({
    sent: 3, // uma mensagem a mais do que o que o ledger consegue explicar
    processed: grupo.events,
    unique: grupo.unique,
    repeats: grupo.repeats,
    lost: 0,
    missingId: grupo.missingId,
  });

  assert.equal(rec.consistent, false, 'a inconsistência precisa continuar visível, não ser escondida pelo novo campo');
  const linhas = capturarSaida(() => printReconciliation({ reconciliation: rec }));
  assert.ok(linhas.some((l) => l.includes('INCONSISTÊNCIA')));
  assert.ok(linhas.some((l) => l.includes('sem identidade')), 'a causa provável precisa aparecer junto do alerta');
});

test('contadores históricos (sent/received/lost/redelivered) mantêm os pontos de incremento esperados', () => {
  // Guarda de regressão POR ARQUIVO. Contagem global esconderia uma remoção
  // compensada por uma adição em outro lugar; por arquivo, qualquer ponto de
  // incremento removido ou movido aparece.
  //
  // Cada número abaixo é justificado. O modo rajada (Etapa 3) acrescentou
  // caminhos PARALELOS de emissão e consumo, com a mesma semântica por
  // mensagem; nenhum incremento pré-existente foi alterado — o diff dos
  // emissores contra o commit da Etapa 2 não remove nenhuma linha.
  const esperado = {
    'src/p2p/producer.js':             { messagesSent: 2 },      // cadenciado + rajada
    'src/pubsub/publisher.js':         { messagesSent: 2 },      // cadenciado + rajada
    'src/p2p/consumer.js':             { messagesReceived: 1 },  // consumidor único
    'src/pubsub/subscriber.js':        { messagesReceived: 1 },  // assinante
    'src/load-runner/scenario-runner.js': {
      messagesReceived: 4,     // runWorker, runFailingWorker, recoverPendingMessages, runBurstWorker
      messagesLost: 1,         // só o caminho de falha do Pub/Sub
      messagesRedelivered: 1,  // só a recuperação via XAUTOCLAIM
    },
  };

  for (const [arquivo, contadores] of Object.entries(esperado)) {
    const texto = readFileSync(new URL(`../${arquivo}`, import.meta.url), 'utf8');
    for (const [contador, n] of Object.entries(contadores)) {
      const encontrados = (texto.match(new RegExp(`${contador}\\.inc`, 'g')) ?? []).length;
      assert.equal(encontrados, n, `${arquivo}: esperado ${n} incremento(s) de ${contador}, encontrado ${encontrados}`);
    }
  }
});
