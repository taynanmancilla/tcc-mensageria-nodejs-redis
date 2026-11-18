import { performance } from 'node:perf_hooks';
import { messagesSent } from '../common/metrics.js';
import { rateTicker, buildPadding } from '../load-runner/rate.js';
import { buildMessageId } from '../common/dedup.js';

export async function produce(client, streamName, count, opts = {}) {
  const {
    rate     = Infinity,
    scenario = 'prototype',
    messageSize = 0,
    runId     = 'run-local',
    emitterId = 'producer-1',
  } = opts;

  const isPrototype = rate === Infinity;
  // Padding dimensionado a partir do mid de maior índice desta perna, que é o
  // mais longo — mantém o payload dentro do messageSize declarado.
  const padding  = buildPadding(messageSize, buildMessageId(runId, emitterId, count));
  const logEvery = isPrototype ? 1 : Math.max(1, Math.floor(count / 10));
  let sent = 0;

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
