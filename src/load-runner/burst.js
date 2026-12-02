// Modo de rajada (burst) — complementar ao C4 cadenciado, nunca substituto.
//
// DEFINIÇÃO OPERACIONAL DE RAJADA
//
// Rajada é o envio do volume configurado SEM o intervalo artificial imposto
// pelo rateTicker do modo cadenciado, com CONCORRÊNCIA LIMITADA e declarada.
//
//   - Não é "disparar N operações simultâneas": no máximo `burstConcurrency`
//     operações ficam em voo por emissor, por vez. O valor é configurado no
//     cenário e reportado no resumo.
//   - Não há `await sleep()` entre mensagens: o próximo envio começa assim que
//     um slot de concorrência vaga.
//   - Nenhuma configuração do Redis é alterada para forçar entrega.
//
// A taxa resultante é OBSERVADA, não imposta — é isso que o cenário mede.
//
// MARCOS (relógio monotônico, performance.now())
//
//   firstSendStartedAt  primeiro envio INICIADO
//   lastSendStartedAt   último envio INICIADO
//   lastConfirmedAt     última confirmação de publicação devolvida pelo Redis
//   lastReceivedAt      último processamento (Streams) ou entrega (Pub/Sub)
//
// Confirmação de publicação NÃO é confirmação de processamento: são marcos
// distintos e o resumo os reporta separadamente.
//
// A taxa de emissão é calculada sobre [firstSendStartedAt, lastConfirmedAt] —
// o intervalo em que o emissor esteve efetivamente empurrando para o Redis,
// incluindo a conclusão da última operação. lastSendStartedAt é reportado à
// parte para permitir derivar o outro intervalo possível.

import { performance } from 'node:perf_hooks';

export const DEFAULT_BURST_CONCURRENCY = 32;

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Status de uma perna (modelo) e da corrida inteira.
export const RUN_STATUS = {
  CONCLUIDA: 'concluida',
  INTERROMPIDA: 'interrompida',
};

// Fases observáveis de uma perna, para localizar onde uma falha ocorreu.
export const FASE = {
  PREPARACAO: 'preparacao',
  EMISSAO: 'emissao',
  DRENAGEM: 'drenagem',
  ENCERRAMENTO: 'encerramento',
};

// Classifica um erro de emissão quanto ao que se pode PROVAR sobre o destino
// da mensagem.
//
//   'nao-enviada'  o comando foi recusado antes de ir para o socket — o cliente
//                  já estava fechado. Pode-se afirmar que nada foi enviado.
//   'incerta'      o socket caiu durante ou depois da escrita (ECONNRESET, EPIPE,
//                  "Socket closed unexpectedly", "Disconnects client"). NÃO há
//                  como provar se os bytes chegaram ao Redis: o resultado é
//                  indeterminado e jamais pode ser contado como perda.
//
// Na dúvida, classifica como incerta: afirmar que não foi enviada exigiria
// evidência que o cliente não tem.
export function classificarErroDeEmissao(err) {
  const nome = String(err?.name ?? '');
  const msg = String(err?.message ?? '');
  if (nome === 'ClientClosedError' || /client is closed/i.test(msg)) return 'nao-enviada';
  return 'incerta';
}

// Falha de emissão que CARREGA o parcial já alcançado, para que o chamador
// possa preservar as evidências em vez de perder a corrida inteira.
export class BurstEmissionError extends Error {
  constructor({ emitterId, confirmadas, iniciadas, naoEnviadas = 0, incertas = 0, causa }) {
    super(`falha na emissão de ${emitterId}: ${causa?.message ?? 'causa desconhecida'}`);
    this.name = 'BurstEmissionError';
    this.emitterId = emitterId;
    this.confirmadas = confirmadas;
    this.iniciadas = iniciadas;
    // Comprovadamente não enviadas (recusa antes do socket).
    this.naoEnviadas = naoEnviadas;
    // Resultado indeterminado: não são falhas provadas nem confirmações.
    this.incertas = incertas;
    this.falhas = naoEnviadas + incertas;
    this.causa = causa;
  }
}

// Executa `total` tarefas com no máximo `concurrency` em voo simultaneamente.
// JavaScript é single-threaded: o incremento de `next` não precisa de trava.
//
// NUNCA lança e NUNCA deixa trilha pendente: um erro em uma tarefa faz as
// demais pararem de puxar trabalho novo, e todas são aguardadas antes do
// retorno. O chamador recebe a contabilidade e decide o que fazer — é isso que
// permite preservar o parcial quando a emissão falha no meio.
export async function runBounded(total, concurrency, task, { gate = null } = {}) {
  const limite = Math.max(1, Math.min(concurrency, total));
  let next = 0;
  let abortado = false;
  let interrompidoPorPortao = false;
  let iniciadas = 0;
  let concluidas = 0;
  // Ocupação de slots: quantas tarefas estão DENTRO do limite de concorrência
  // ao mesmo tempo. Evidência direta de que o teto declarado foi respeitado.
  // Em modo cadenciado o slot inclui a espera da cadência, não só a operação
  // no Redis — por isso EmissionMarks mede à parte o que está em voo no Redis.
  let ocupados = 0;
  let maxOcupados = 0;
  const erros = [];

  const trilhas = Array.from({ length: limite }, async () => {
    for (;;) {
      if (abortado) return;
      // Portão fechado (prazo da perna esgotado): para de puxar trabalho novo.
      if (gate && !gate.aberto) { interrompidoPorPortao = true; return; }
      const i = next++;
      if (i >= total) return;
      iniciadas++;
      ocupados++;
      if (ocupados > maxOcupados) maxOcupados = ocupados;
      try {
        await task(i);
        concluidas++;
      } catch (erro) {
        erros.push({ indice: i, erro });
        abortado = true;   // as outras trilhas param na próxima volta
        return;
      } finally {
        // `finally` roda também no caminho do `return` acima — a ocupação
        // nunca fica contabilizada a mais.
        ocupados--;
      }
    }
  });

  // allSettled garante que nenhuma trilha fica pendente após o retorno.
  await Promise.allSettled(trilhas);

  return {
    total,
    iniciadas,
    concluidas,
    falhas: erros.length,
    erros,
    abortado,
    interrompidoPorPortao,
    naoIniciadas: Math.max(0, total - iniciadas),
    limite,
    maxOcupados,
  };
}

// Marcos do lado emissor. Um único objeto é compartilhado por todos os
// emissores de uma perna; min/max resolvem a concorrência.
export class EmissionMarks {
  constructor() {
    this.firstSendStartedAt = null;
    this.lastSendStartedAt = null;
    this.lastConfirmedAt = null;
    this.confirmedCount = 0;
    // Operações de envio INICIADAS. Difere de confirmedCount: uma operação
    // iniciada cujo socket caiu antes da resposta não é nem confirmada nem
    // comprovadamente falha — é de resultado desconhecido.
    this.startedCount = 0;
    this.payloadBytesFirst = null;
    this.payloadBytesExactFirst = null;
    this.payloadBytesMin = null;
    this.payloadBytesMax = null;
    // Soma dos retornos de PUBLISH (nº de assinantes que o Redis informou ter
    // alcançado). Só é alimentada no Pub/Sub; fica null no Streams.
    this.publishAckSum = null;
    // Operações EM VOO NO REDIS: entre markSendStarted() e markConfirmed(),
    // isto é, entre o início do comando e a resposta do broker. Difere da
    // ocupação de slots de runBounded, que inclui a espera da cadência.
    this.inFlight = 0;
    this.maxInFlight = 0;
  }

  markSendStarted() {
    const t = performance.now();
    if (this.firstSendStartedAt === null || t < this.firstSendStartedAt) this.firstSendStartedAt = t;
    if (this.lastSendStartedAt === null || t > this.lastSendStartedAt) this.lastSendStartedAt = t;
    this.startedCount++;
    this.inFlight++;
    if (this.inFlight > this.maxInFlight) this.maxInFlight = this.inFlight;
    return t;
  }

  markConfirmed() {
    const t = performance.now();
    if (this.lastConfirmedAt === null || t > this.lastConfirmedAt) this.lastConfirmedAt = t;
    this.confirmedCount++;
    if (this.inFlight > 0) this.inFlight--;
    return t;
  }

  // Observa o tamanho do payload serializado. Usa String.length, que é O(1) e
  // coincide com o número de bytes para o payload deste experimento (ASCII:
  // mid alfanumérico, números e padding 'x'). Na PRIMEIRA mensagem também mede
  // Buffer.byteLength, que é exato, para registrar o valor de referência e
  // permitir conferir a equivalência — medir byteLength em todas as mensagens
  // custaria varrer todo o volume (1 GB numa rajada de 100.000 × 10 KB).
  observePayload(payload) {
    const len = payload.length;
    if (this.payloadBytesFirst === null) {
      this.payloadBytesFirst = len;
      this.payloadBytesExactFirst = Buffer.byteLength(payload);
    }
    if (this.payloadBytesMin === null || len < this.payloadBytesMin) this.payloadBytesMin = len;
    if (this.payloadBytesMax === null || len > this.payloadBytesMax) this.payloadBytesMax = len;
  }

  addPublishAck(n) {
    if (typeof n !== 'number' || !Number.isFinite(n)) return;
    this.publishAckSum = (this.publishAckSum ?? 0) + n;
  }

  // Janela usada para a taxa de emissão.
  get emissionMs() {
    if (this.firstSendStartedAt === null || this.lastConfirmedAt === null) return null;
    return Math.max(0, this.lastConfirmedAt - this.firstSendStartedAt);
  }

  get emissionRatePerSecond() {
    const ms = this.emissionMs;
    if (ms === null || ms <= 0) return null;
    return this.confirmedCount / (ms / 1000);
  }
}

// Marcos do lado receptor.
export class ReceptionMarks {
  constructor() {
    this.firstReceivedAt = null;
    this.lastReceivedAt = null;
  }

  mark() {
    const t = performance.now();
    if (this.firstReceivedAt === null || t < this.firstReceivedAt) this.firstReceivedAt = t;
    if (this.lastReceivedAt === null || t > this.lastReceivedAt) this.lastReceivedAt = t;
    return t;
  }
}

// Duração pós-emissão: da última confirmação de publicação ao último
// recebimento observado.
//
// Quando o último recebimento é ANTERIOR à última confirmação, os receptores
// drenaram enquanto o emissor ainda publicava — as janelas se sobrepõem. Nesse
// caso a duração pós-emissão é 0 e a sobreposição é reportada explicitamente;
// jamais se devolve um valor negativo.
export function computeDrain(emission, reception) {
  if (emission.lastConfirmedAt === null || reception.lastReceivedAt === null) {
    return { postEmissionMs: null, overlapped: false, overlapMs: null };
  }
  const delta = reception.lastReceivedAt - emission.lastConfirmedAt;
  if (delta >= 0) return { postEmissionMs: delta, overlapped: false, overlapMs: null };
  return { postEmissionMs: 0, overlapped: true, overlapMs: Math.abs(delta) };
}

// Aguarda a conclusão do lado Streams.
//
// Critério: processamentos ÚNICOS reconciliam com os envios confirmados E
// XPENDING está zerado. XPENDING=0 sozinho não prova leitura — uma mensagem
// nunca entregue também não está pendente —, por isso a reconciliação vem
// primeiro e a checagem de pendências é confirmação adicional.
//
// O limite de drenagem é explícito e independente do tempo de emissão.
export async function waitForStreamsCompletion({
  client, stream, group, ledger, expected, deadlineAt, pollMs = 50,
}) {
  for (;;) {
    if (ledger.unique >= expected) {
      const pending = await client.xPending(stream, group);
      if (pending.pending === 0) {
        return { reason: 'reconciliado-e-sem-pendencias', pending: 0 };
      }
      if (performance.now() >= deadlineAt) {
        return { reason: 'limite-de-drenagem', pending: pending.pending };
      }
    } else if (performance.now() >= deadlineAt) {
      const pending = await client.xPending(stream, group);
      return { reason: 'limite-de-drenagem', pending: pending.pending };
    }
    await sleep(pollMs);
  }
}

// Aguarda a conclusão do lado Pub/Sub.
//
// Termina quando TODOS os assinantes atingem a contagem esperada, ou quando o
// critério explícito de observação pós-emissão é alcançado: `quietMs` sem
// nenhuma entrega nova em nenhum assinante. O relógio de silêncio só começa a
// correr depois da emissão confirmada — por isso esta função deve ser chamada
// após o término dos publicadores.
export async function waitForPubSubCompletion({
  ledgers, expectedPerSubscriber, quietMs, deadlineAt, pollMs = 50,
}) {
  let ultimoTotal = ledgers.reduce((s, l) => s + l.unique, 0);
  let ultimaMudancaAt = performance.now();

  for (;;) {
    if (ledgers.every((l) => l.unique >= expectedPerSubscriber)) {
      return { reason: 'contagens-esperadas-atingidas' };
    }

    const agora = performance.now();
    const total = ledgers.reduce((s, l) => s + l.unique, 0);
    if (total !== ultimoTotal) {
      ultimoTotal = total;
      ultimaMudancaAt = agora;
    }

    if (agora - ultimaMudancaAt >= quietMs) {
      return { reason: 'silencio-pos-emissao', quietMs };
    }
    if (agora >= deadlineAt) {
      return { reason: 'limite-de-observacao' };
    }

    await sleep(pollMs);
  }
}

// Contabilidade de emissão que separa o que é conhecido do que não é.
//
//   planejadas      volume configurado no cenário
//   iniciadas       operações de envio efetivamente iniciadas
//   confirmadas     respostas de confirmação devolvidas pelo Redis
//   naoEnviadas     operações comprovadamente recusadas ANTES do socket
//   incertas        erro de conexão DEPOIS da tentativa de envio: subconjunto
//                   das desconhecidas, exposto à parte para transparência
//   desconhecidas   iniciadas sem confirmação e sem erro explícito — o
//                   resultado real é indeterminado (a mensagem pode ou não ter
//                   entrado). NUNCA contar como perda do modelo de mensageria.
//   naoIniciadas    nunca saíram do runner; idem, não são perda do modelo.
export function accountEmission({ planejadas, marks, naoEnviadas = 0, incertas = 0 }) {
  const iniciadas = marks.startedCount;
  const confirmadas = marks.confirmedCount;
  // Só o que é COMPROVADAMENTE não enviado sai do bolo do desconhecido. Erro de
  // conexão depois da escrita permanece desconhecido, nunca vira falha provada.
  const desconhecidas = Math.max(0, iniciadas - confirmadas - naoEnviadas);
  return {
    planejadas,
    iniciadas,
    confirmadas,
    naoEnviadas,
    incertas,
    desconhecidas,
    naoIniciadas: Math.max(0, planejadas - iniciadas),
  };
}

// Agrega marcos de recepção de vários receptores num único par primeiro/último,
// preservando os individuais no chamador. Usado para a drenagem global quando
// há mais de um assinante, sem perder o marco de cada um.
export function aggregateReception(listaDeMarcos) {
  const agg = new ReceptionMarks();
  for (const m of listaDeMarcos) {
    if (m.firstReceivedAt !== null && (agg.firstReceivedAt === null || m.firstReceivedAt < agg.firstReceivedAt)) {
      agg.firstReceivedAt = m.firstReceivedAt;
    }
    if (m.lastReceivedAt !== null && (agg.lastReceivedAt === null || m.lastReceivedAt > agg.lastReceivedAt)) {
      agg.lastReceivedAt = m.lastReceivedAt;
    }
  }
  return agg;
}

// Resumo dos marcos de recepção. Expõe o QUARTO marco da rajada (último
// processamento/entrega observado) como valor próprio, não apenas embutido na
// drenagem. Mesma base monotônica dos marcos de emissão.
export function summarizeReception(marks) {
  return {
    firstReceivedAt: marks.firstReceivedAt,
    lastReceivedAt: marks.lastReceivedAt,
    receptionSpanMs:
      marks.firstReceivedAt === null || marks.lastReceivedAt === null
        ? null
        : marks.lastReceivedAt - marks.firstReceivedAt,
  };
}

export function summarizeEmission(marks) {
  return {
    firstSendStartedAt: marks.firstSendStartedAt,
    lastSendStartedAt: marks.lastSendStartedAt,
    lastConfirmedAt: marks.lastConfirmedAt,
    confirmedCount: marks.confirmedCount,
    startedCount: marks.startedCount,
    emissionMs: marks.emissionMs,
    emissionRatePerSecond: marks.emissionRatePerSecond,
    sendStartSpanMs:
      marks.firstSendStartedAt === null || marks.lastSendStartedAt === null
        ? null
        : marks.lastSendStartedAt - marks.firstSendStartedAt,
    payloadBytesFirst: marks.payloadBytesFirst,
    payloadBytesExactFirst: marks.payloadBytesExactFirst,
    payloadBytesMin: marks.payloadBytesMin,
    payloadBytesMax: marks.payloadBytesMax,
    publishAckSum: marks.publishAckSum,
    maxInFlight: marks.maxInFlight,
  };
}
