import { performance } from 'node:perf_hooks';
import { messagesReceived, messageLatency, messagesDuplicate } from '../common/metrics.js';

export async function subscribe(mainClient, channel, expectedCount, opts = {}) {
  const {
    scenario  = 'prototype',
    timeoutMs = 0,
    ledger    = null,
    receptionMarks = null,
    gate      = null,
    // Handle de diagnóstico de conexão (src/common/connection.js). Sem ele, um
    // 'error' neste cliente duplicado não teria listener e derrubaria o processo.
    conn      = null,
  } = opts;

  const sub = mainClient.duplicate();
  if (conn) conn.attach(sub);
  await sub.connect();

  const isPrototype = timeoutMs === 0;
  const logEvery    = isPrototype ? 1 : Math.max(1, Math.floor(expectedCount / 10));

  let received = 0;
  let resolveP;
  const done = new Promise((res) => { resolveP = res; });

  let timeoutHandle;
  if (timeoutMs > 0) {
    timeoutHandle = setTimeout(() => {
      console.warn(`[pubsub:subscriber] timeout — ${received}/${expectedCount} recebidas`);
      resolveP(received);
    }, timeoutMs);
  }

  await sub.subscribe(channel, (message) => {
    // Entrega chegando depois do fechamento da perna não pode mexer em
    // ledger, marcos nem métricas — o relatório já foi fechado.
    if (gate && !gate.aberto) return;
    const data = JSON.parse(message);
    const latencySeconds = (performance.now() - data.timestamp) / 1000;

    messageLatency.observe({ model: 'pubsub', scenario }, latencySeconds);
    messagesReceived.inc({ model: 'pubsub', scenario });
    // Escopo do assinante: o mesmo mid chegando a outro assinante é fan-out e
    // tem ledger próprio. Repetição aqui é entrega repetida ao MESMO assinante.
    if (ledger && !ledger.record(data.mid)) {
      messagesDuplicate.inc({ model: 'pubsub', scenario });
    }
    // Marco de entrega observada (modo rajada). Opcional: o caminho cadenciado
    // não passa este objeto e nada muda para ele.
    if (receptionMarks) receptionMarks.mark();
    // Uma entrega efetivamente processada é a ÚNICA evidência por assinante de
    // que a assinatura voltou a funcionar após uma reconexão. O socket estar
    // aberto não basta: isOpen/isReady voltam a true sem que isso prove entrega.
    if (conn) conn.confirmFunctional('entrega-observada-no-callback');

    received++;

    if (isPrototype) {
      console.log(`[pubsub:subscriber] recebida ${received}/${expectedCount} — latência: ${(latencySeconds * 1000).toFixed(3)}ms`);
    } else if (received % logEvery === 0 || received === expectedCount) {
      console.log(`[pubsub:subscriber] ${Math.round((received / expectedCount) * 100)}% (${received}/${expectedCount})`);
    }

    if (received >= expectedCount) {
      if (timeoutHandle) clearTimeout(timeoutHandle);
      resolveP(received);
    }
  });

  const unsubscribe = async () => {
    if (timeoutHandle) clearTimeout(timeoutHandle);
    // Marca ANTES de fechar: distingue encerramento pedido pelo runner de
    // queda real da conexão.
    if (conn) conn.markIntentionalClose();
    try {
      await sub.unsubscribe(channel);
    } catch (err) {
      // Se a conexão já caiu, desinscrever falha — não é erro de experimento.
      if (conn) conn.noteCloseIssue('unsubscribe', err);
    }
    try {
      await sub.quit();
    } catch (err) {
      if (conn) conn.noteCloseIssue('quit', err);
    }
  };

  return { done, unsubscribe };
}
