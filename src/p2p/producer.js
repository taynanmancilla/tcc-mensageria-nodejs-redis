import { performance } from 'node:perf_hooks';
import { messagesSent } from '../common/metrics.js';
import { rateTicker, buildPadding } from '../load-runner/rate.js';
import { buildMessageId } from '../common/dedup.js';
import { runBounded, DEFAULT_BURST_CONCURRENCY, BurstEmissionError, classificarErroDeEmissao } from '../load-runner/burst.js';

export async function produce(client, streamName, count, opts = {}) {
  const {
    rate     = Infinity,
    scenario = 'prototype',
    messageSize = 0,
    runId     = 'run-local',
    emitterId = 'producer-1',
    burst     = false,
    burstConcurrency = DEFAULT_BURST_CONCURRENCY,
    marks     = null,
    gate      = null,
  } = opts;

  const isPrototype = rate === Infinity;
  // Padding dimensionado a partir do mid de maior índice desta perna, que é o
  // mais longo — mantém o payload dentro do messageSize declarado.
  const padding  = buildPadding(messageSize, buildMessageId(runId, emitterId, count));
  const logEvery = isPrototype ? 1 : Math.max(1, Math.floor(count / 10));
  let sent = 0;

  // Mesma construção de payload nos dois caminhos: a identidade (mid) e o
  // formato não mudam em rajada, preservando a reconciliação da Etapa 1.
  const buildPayload = (i) => JSON.stringify({
    mid: buildMessageId(runId, emitterId, i),
    seq: i,
    timestamp: performance.now(),
    p: padding,
  });

  // --- RAJADA: sem o intervalo artificial do rateTicker, concorrência limitada.
  // O caminho cadenciado, abaixo, permanece exatamente como estava.
  if (burst) {
    console.log(`[p2p:producer] rajada — ${count} msgs, até ${burstConcurrency} em voo`);
    const r = await runBounded(count, burstConcurrency, async (i) => {
      const payload = buildPayload(i);
      if (marks) {
        marks.observePayload(payload);
        marks.markSendStarted();
      }
      await client.xAdd(streamName, '*', { payload });
      // Portão fechado entre o envio e a resposta: a perna já foi encerrada,
      // então nada mais pode ser contabilizado — a operação fica como de
      // resultado DESCONHECIDO na contabilidade da perna.
      if (gate && !gate.aberto) return;
      if (marks) marks.markConfirmed();
      messagesSent.inc({ model: 'p2p', scenario });
      sent++;
    }, { gate });

    // runBounded já aguardou TODAS as trilhas — nada fica pendente. Só então
    // sinalizamos a falha, carregando o parcial para o chamador preservar.
    if (r.falhas > 0) {
      let naoEnviadas = 0, incertas = 0;
      for (const { erro } of r.erros) {
        if (classificarErroDeEmissao(erro) === 'nao-enviada') naoEnviadas++; else incertas++;
      }
      console.warn(`[p2p:producer] rajada INTERROMPIDA — ${sent} confirmadas de ${count} | ${naoEnviadas} não enviadas | ${incertas} de resultado incerto`);
      throw new BurstEmissionError({
        emitterId, confirmadas: sent, iniciadas: r.iniciadas, naoEnviadas, incertas, causa: r.erros[0]?.erro,
      });
    }

    console.log(`[p2p:producer] rajada concluída — ${sent} confirmadas pelo Redis`);
    return sent;
  }

  if (isPrototype) {
    console.log(`[p2p:producer] enviando ${count} mensagens → ${streamName}`);
  } else {
    console.log(`[p2p:producer] iniciando — ${count} msgs a ${rate} msg/s`);
  }

  for await (const i of rateTicker(rate, count)) {
    const mid = buildMessageId(runId, emitterId, i);
    const payload = JSON.stringify({ mid, seq: i, timestamp: performance.now(), p: padding });
    await client.xAdd(streamName, '*', { payload });
    messagesSent.inc({ model: 'p2p', scenario });
    sent++;

    if (isPrototype) {
      console.log(`[p2p:producer] enviada ${sent}/${count}`);
    } else if (sent % logEvery === 0 || sent === count) {
      console.log(`[p2p:producer] ${Math.round((sent / count) * 100)}% (${sent}/${count})`);
    }
  }

  return sent;
}
