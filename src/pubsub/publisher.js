import { performance } from 'node:perf_hooks';
import { messagesSent } from '../common/metrics.js';
import { rateTicker, buildPadding } from '../load-runner/rate.js';
import { buildMessageId } from '../common/dedup.js';
import { runBounded, DEFAULT_BURST_CONCURRENCY, BurstEmissionError, classificarErroDeEmissao } from '../load-runner/burst.js';

export async function publish(client, channel, count, opts = {}) {
  const {
    rate     = Infinity,
    scenario = 'prototype',
    messageSize = 0,
    runId     = 'run-local',
    emitterId = 'publisher-1',
    burst     = false,
    burstConcurrency = DEFAULT_BURST_CONCURRENCY,
    marks     = null,
    gate      = null,
  } = opts;

  const isPrototype = rate === Infinity;
  const padding  = buildPadding(messageSize, buildMessageId(runId, emitterId, count));
  const logEvery = isPrototype ? 1 : Math.max(1, Math.floor(count / 10));
  let sent = 0;

  // Mesma construção de payload nos dois caminhos — identidade preservada.
  const buildPayload = (i) => JSON.stringify({
    mid: buildMessageId(runId, emitterId, i),
    seq: i,
    timestamp: performance.now(),
    p: padding,
  });

  // --- RAJADA: sem o intervalo artificial do rateTicker, concorrência limitada.
  // O caminho cadenciado, abaixo, permanece exatamente como estava.
  if (burst) {
    console.log(`[pubsub:publisher] rajada — ${count} msgs, até ${burstConcurrency} em voo`);
    const r = await runBounded(count, burstConcurrency, async (i) => {
      const payload = buildPayload(i);
      if (marks) {
        marks.observePayload(payload);
        marks.markSendStarted();
      }
      // PUBLISH devolve quantos assinantes o Redis alcançou no instante da
      // publicação — evidência direta, registrada à parte das entregas que o
      // código assinante efetivamente processou.
      const alcancados = await client.publish(channel, payload);
      if (gate && !gate.aberto) return;
      if (marks) {
        marks.markConfirmed();
        marks.addPublishAck(alcancados);
      }
      messagesSent.inc({ model: 'pubsub', scenario });
      sent++;
    }, { gate });

    // runBounded já aguardou TODAS as trilhas — nada fica pendente.
    if (r.falhas > 0) {
      let naoEnviadas = 0, incertas = 0;
      for (const { erro } of r.erros) {
        if (classificarErroDeEmissao(erro) === 'nao-enviada') naoEnviadas++; else incertas++;
      }
      console.warn(`[pubsub:publisher] rajada INTERROMPIDA — ${sent} confirmadas de ${count} | ${naoEnviadas} não enviadas | ${incertas} de resultado incerto`);
      throw new BurstEmissionError({
        emitterId, confirmadas: sent, iniciadas: r.iniciadas, naoEnviadas, incertas, causa: r.erros[0]?.erro,
      });
    }

    console.log(`[pubsub:publisher] rajada concluída — ${sent} confirmadas pelo Redis`);
    return sent;
  }

  if (isPrototype) {
    console.log(`[pubsub:publisher] publicando ${count} mensagens → ${channel}`);
  } else {
    console.log(`[pubsub:publisher] iniciando — ${count} msgs a ${rate} msg/s`);
  }

  for await (const i of rateTicker(rate, count)) {
    const mid = buildMessageId(runId, emitterId, i);
    const payload = JSON.stringify({ mid, seq: i, timestamp: performance.now(), p: padding });
    await client.publish(channel, payload);
    messagesSent.inc({ model: 'pubsub', scenario });
    sent++;

    if (isPrototype) {
      console.log(`[pubsub:publisher] publicada ${sent}/${count}`);
    } else if (sent % logEvery === 0 || sent === count) {
      console.log(`[pubsub:publisher] ${Math.round((sent / count) * 100)}% (${sent}/${count})`);
    }
  }

  return sent;
}
