// Classificação dos resultados de corridas INTERROMPIDAS.
//
// O que estes testes protegem: diagnóstico de infraestrutura nunca pode ser
// apresentado como perda do modelo de mensageria. Uma corrida que parou no meio
// tem mensagens "ainda não processadas", não "perdidas"; e um erro de conexão
// depois da tentativa de envio deixa o destino da mensagem INDETERMINADO.
//
//   node --test tests/classificacao.test.js

import test from 'node:test';
import assert from 'node:assert/strict';

import {
  EmissionMarks,
  RUN_STATUS,
  accountEmission,
  classificarErroDeEmissao,
  BurstEmissionError,
} from '../src/load-runner/burst.js';
import { reconcileP2P, reconcilePubSub, Ledger, buildMessageId } from '../src/common/dedup.js';
import { printReconciliation, printBurst } from '../src/load-runner/scenario-runner.js';

function capturar(fn) {
  const linhas = [];
  const original = console.log;
  console.log = (...a) => linhas.push(a.join(' '));
  try { fn(); } finally { console.log = original; }
  return linhas;
}

// Monta um resultado de perna equivalente ao que runP2PBurst devolve.
function pernaP2PInterrompida() {
  const marks = new EmissionMarks();
  for (let i = 0; i < 9553; i++) marks.markSendStarted();
  for (let i = 0; i < 9489; i++) marks.markConfirmed();

  // 64 erros ECONNRESET: conexão caiu DEPOIS da tentativa de envio.
  const contabilidade = accountEmission({
    planejadas: 300000, marks, naoEnviadas: 0, incertas: 64,
  });

  return {
    status: RUN_STATUS.INTERROMPIDA,
    sent: contabilidade.confirmadas,
    received: 519,
    elapsed: '8.00',
    reconciliation: reconcileP2P({
      sent: contabilidade.confirmadas, processed: 521, unique: 521, repeats: 0,
      lost: 0, conclusiva: false,
    }),
    reconciliationRessalva: `${contabilidade.desconhecidas} operação(ões) de resultado DESCONHECIDO — a reconciliação abaixo NÃO é exata`,
    burst: {
      pattern: 'burst', concurrency: 32, readBatch: 100, fase: 'encerramento',
      contabilidade,
      emission: { payloadBytesFirst: 10233, payloadBytesExactFirst: 10233, payloadBytesMin: 10231, payloadBytesMax: 10239,
        firstSendStartedAt: 419, lastSendStartedAt: 683, lastConfirmedAt: 683, confirmedCount: 9489,
        startedCount: 9553, emissionMs: 264, emissionRatePerSecond: 35987, sendStartSpanMs: 264, publishAckSum: null },
      reception: { firstReceivedAt: 424, lastReceivedAt: 682, receptionSpanMs: 258 },
      drain: { postEmissionMs: 0, overlapped: true, overlapMs: 0.2 },
      completionReason: 'prazo-da-perna-esgotado',
      pendingFinal: null,          // Redis fora: XPENDING não foi observado
      uniqueProcessed: 521,
      falhas: [],
      perna: { deadlineMs: 8000, decorridoMs: 8000, expirado: true, motivo: 'prazo-da-perna-esgotado', conexoesRegistradas: 5, encerramentos: [] },
      conexoes: null,
    },
  };
}

// ---------------------------------------------------------------------

test('1: corrida P2P interrompida não apresenta perda definitiva', () => {
  const r = pernaP2PInterrompida();
  const linhas = capturar(() => printBurst(r));
  const texto = linhas.join('\n');

  // O percentual de perda não pode aparecer de forma alguma neste bloco.
  assert.ok(!/perda:\s*\d/.test(texto), 'nenhum percentual de perda em corrida interrompida');
  assert.ok(!/94\.5/.test(texto), 'o antigo 94,5% não pode reaparecer');

  // As grandezas aparecem separadas e nomeadas.
  assert.match(texto, /situação na interrupção/);
  assert.match(texto, /confirmadas pelo Redis \.+ 9489/);
  assert.match(texto, /processadas \(IDs únicos\) \.+ 521/);
  assert.match(texto, /não processadas até a interrupção\s+8968/);
  assert.match(texto, /NENHUM destes números é perda do modelo/);
});

test('1b: com Redis fora, XPENDING é reportado como não observado — nunca como zero', () => {
  const r = pernaP2PInterrompida();
  const texto = capturar(() => printBurst(r)).join('\n');

  assert.match(texto, /pendentes conhecidas \(XPENDING\) \.+ NÃO OBSERVADO/);
  assert.ok(!/XPENDING\) \.+ 0\b/.test(texto), 'não se inventa XPENDING=0 sem ter consultado');
});

test('3: erro de conexão após a tentativa de envio permanece INCERTO', () => {
  // ECONNRESET, EPIPE, socket fechado: a escrita pode ter chegado ao Redis.
  for (const err of [
    Object.assign(new Error('read ECONNRESET'), { name: 'Error' }),
    Object.assign(new Error('write EPIPE'), { name: 'Error' }),
    new Error('Socket closed unexpectedly'),
    new Error('Disconnects client'),
  ]) {
    assert.equal(classificarErroDeEmissao(err), 'incerta', `"${err.message}" não é prova de não envio`);
  }

  // Só a recusa anterior ao socket é prova de que nada foi enviado.
  const fechado = Object.assign(new Error('The client is closed'), { name: 'ClientClosedError' });
  assert.equal(classificarErroDeEmissao(fechado), 'nao-enviada');

  // E as incertas entram no bolo do DESCONHECIDO, não no de falhas provadas.
  const marks = new EmissionMarks();
  for (let i = 0; i < 100; i++) marks.markSendStarted();
  for (let i = 0; i < 90; i++) marks.markConfirmed();
  const c = accountEmission({ planejadas: 100, marks, naoEnviadas: 0, incertas: 10 });
  assert.equal(c.naoEnviadas, 0, 'nenhuma foi comprovadamente não enviada');
  assert.equal(c.desconhecidas, 10, 'as incertas permanecem desconhecidas');
  assert.equal(c.incertas, 10, 'e ficam visíveis à parte');
});

test('3b: BurstEmissionError separa não enviadas de incertas', () => {
  const e = new BurstEmissionError({
    emitterId: 'producer-1', confirmadas: 4749, iniciadas: 4781,
    naoEnviadas: 2, incertas: 30, causa: new Error('read ECONNRESET'),
  });
  assert.equal(e.naoEnviadas, 2);
  assert.equal(e.incertas, 30);
  assert.equal(e.falhas, 32, 'o total continua disponível para o log de falhas');
  assert.equal(e.confirmadas, 4749, 'o parcial segue preservado');
});

test('4: mensagens nunca iniciadas ficam fora de qualquer contagem de perda', () => {
  const marks = new EmissionMarks();
  for (let i = 0; i < 9553; i++) marks.markSendStarted();
  for (let i = 0; i < 9489; i++) marks.markConfirmed();
  const c = accountEmission({ planejadas: 300000, marks, naoEnviadas: 0, incertas: 64 });

  assert.equal(c.naoIniciadas, 290447);
  // A identidade fecha sem que "nunca iniciadas" entre no balanço das enviadas.
  assert.equal(c.confirmadas + c.naoEnviadas + c.desconhecidas, c.iniciadas);
  assert.equal(c.iniciadas + c.naoIniciadas, c.planejadas);

  const linhas = capturar(() => printBurst(pernaP2PInterrompida()));
  assert.match(linhas.join('\n'), /nunca iniciadas \.+ 290447/);

  // Toda menção a "perda" no bloco precisa ser uma NEGAÇÃO. Nenhuma linha pode
  // afirmar perda — nem para as não iniciadas, nem para qualquer outra grandeza.
  const mencoes = linhas.filter((l) => /perda/i.test(l));
  assert.ok(mencoes.length > 0, 'o bloco deve falar de perda, para negá-la explicitamente');
  for (const l of mencoes) {
    assert.match(
      l, /NÃO (são|é) perda|NENHUM destes números é perda|PERDA NÃO DETERMINADA|nunca contam como perda|Não é perda/,
      `linha menciona perda sem negá-la: "${l.trim()}"`,
    );
  }
});

test('2: corrida Pub/Sub interrompida não atribui o residual a desconexão', () => {
  const published = 5000;
  const assinantes = ['subscriber-1', 'subscriber-2'].map((name, i) => {
    const ledger = new Ledger(name);
    for (let k = 0; k < (i === 0 ? 5000 : 1200); k++) ledger.record(buildMessageId('r', 'publisher-1', k));
    return { name, ledger };
  });

  const r = {
    status: RUN_STATUS.INTERROMPIDA,
    sent: published, received: 6200, elapsed: '9.00',
    expectedPerSubscriber: published,
    reconciliation: reconcilePubSub({ published, subscribers: assinantes, conclusiva: false }),
    burst: {
      pattern: 'burst', concurrency: 32, fase: 'encerramento',
      contabilidade: { planejadas: 20000, iniciadas: 5100, confirmadas: 5000, naoEnviadas: 0, incertas: 100, desconhecidas: 100, naoIniciadas: 14900 },
      emission: { payloadBytesFirst: 1024, payloadBytesExactFirst: 1024, payloadBytesMin: 1020, payloadBytesMax: 1028,
        firstSendStartedAt: 100, lastSendStartedAt: 400, lastConfirmedAt: 410, confirmedCount: 5000,
        startedCount: 5100, emissionMs: 310, emissionRatePerSecond: 16129, sendStartSpanMs: 300, publishAckSum: 9400 },
      reception: { firstReceivedAt: 110, lastReceivedAt: 405, receptionSpanMs: 295 },
      drain: { postEmissionMs: 0, overlapped: true, overlapMs: 5 },
      completionReason: 'prazo-da-perna-esgotado',
      publishAck: { esperado: 10000, observado: 9400, delta: -600 },
      numsubFinal: null,
      porAssinante: assinantes.map((a, i) => ({
        nome: a.name, entregas: a.ledger.events, unicas: a.ledger.unique, repetidas: 0,
        residual: published - a.ledger.unique,
        estadoConexao: i === 1 ? 'reconectando' : 'confirmada',
        marcos: { firstReceivedAt: 110, lastReceivedAt: 405, receptionSpanMs: 295 },
      })),
      falhas: [], perna: { deadlineMs: 9000, decorridoMs: 9000, expirado: true, motivo: 'prazo-da-perna-esgotado', conexoesRegistradas: 4, encerramentos: [] },
      conexoes: null,
    },
  };

  const texto = capturar(() => printBurst(r)).join('\n');

  assert.match(texto, /subscriber-2: .*residual 3800/);
  assert.match(texto, /não entregue ATÉ a interrupção/);
  assert.match(texto, /Não é perda, nem é atribuível a desconexão sem evidência própria/);
  assert.ok(!/perdid/i.test(texto), 'nenhuma menção a mensagem perdida');
  // O PUBLISH é evidência, nunca diagnóstico de causa.
  assert.match(texto, /NÃO confirma processamento no assinante/);
});

test('reconciliação de corrida interrompida é INCONCLUSIVA, não inconsistente', () => {
  const r = pernaP2PInterrompida();
  const texto = capturar(() => printReconciliation(r)).join('\n');

  assert.match(texto, /RECONCILIAÇÃO INCONCLUSIVA/);
  assert.match(texto, /NÃO é diferença de entrega/);
  assert.ok(!/INCONSISTÊNCIA/.test(texto), 'corrida interrompida não é inconsistência de dados');
  assert.equal(r.reconciliation.conclusiva, false);
});

test('5: corridas concluídas preservam os indicadores históricos', () => {
  // C5 real: 4500 publicadas, 3540 entregues, 960 perdidas de fato.
  const ledger = new Ledger('subscriber-1');
  for (let i = 0; i < 3540; i++) ledger.record(buildMessageId('r', 'publisher-1', i));
  const rec = reconcilePubSub({ published: 4500, subscribers: [{ name: 'subscriber-1', ledger, lost: 960 }] });

  assert.equal(rec.conclusiva, true, 'corrida concluída permanece conclusiva por padrão');
  assert.equal(rec.consistent, true);
  assert.equal(rec.perSubscriber[0].lost, 960, 'perda medida segue sendo perda medida');
  assert.equal(rec.perSubscriber[0].unreconciled, 0);

  // E o P2P concluído mantém o balanço fechado.
  const g = new Ledger('grupo');
  for (let i = 0; i < 4500; i++) g.record(buildMessageId('r', 'producer-1', i));
  const recP2P = reconcileP2P({ sent: 4500, processed: 4500, unique: 4500, repeats: 0, lost: 0 });
  assert.equal(recP2P.conclusiva, true);
  assert.equal(recP2P.consistent, true);
  assert.equal(recP2P.unreconciled, 0);

  const texto = capturar(() => printReconciliation({ reconciliation: recP2P })).join('\n');
  assert.ok(!/INCONCLUSIVA/.test(texto), 'corrida concluída não é marcada como inconclusiva');
  assert.ok(!/INCONSISTÊNCIA/.test(texto));
});

test('5b: contabilidade de corrida concluída não tem desconhecidas nem incertas', () => {
  const marks = new EmissionMarks();
  for (let i = 0; i < 1000; i++) { marks.markSendStarted(); marks.markConfirmed(); }
  const c = accountEmission({ planejadas: 1000, marks });

  assert.equal(c.confirmadas, 1000);
  assert.equal(c.desconhecidas, 0);
  assert.equal(c.incertas, 0);
  assert.equal(c.naoEnviadas, 0);
  assert.equal(c.naoIniciadas, 0);
});

test('6: o resumo parcial continua completo e legível', () => {
  const linhas = capturar(() => printBurst(pernaP2PInterrompida()));
  const texto = linhas.join('\n');

  // Os quatro marcos, a emissão, o prazo e o encerramento seguem presentes.
  assert.match(texto, /1º envio iniciado:/);
  assert.match(texto, /último envio iniciado:/);
  assert.match(texto, /última confirmação de publicação:/);
  assert.match(texto, /último recebimento observado:/);
  assert.match(texto, /emissão: 9489 confirmadas/);
  assert.match(texto, /prazo da perna: 8s .* ESGOTADO/);
  assert.match(texto, /encerramento: prazo-da-perna-esgotado/);
  assert.match(texto, /payload serializado: 10233 bytes/);
  assert.ok(linhas.length > 20, 'o resumo parcial não foi esvaziado pela correção');
});
