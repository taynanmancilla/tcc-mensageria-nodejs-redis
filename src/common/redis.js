import { createClient } from 'redis';
import { config } from './config.js';

let client = null;

export async function connect() {
  client = createClient({
    socket: {
      host: config.redis.host,
      port: config.redis.port,
    },
    password: config.redis.password || undefined,
  });

  client.on('error', (err) => {
    console.error('[redis] error:', err.message);
  });

  await client.connect();
  console.log(`[redis] connected — ${config.redis.host}:${config.redis.port}`);
  return client;
}

export function getClient() {
  if (!client) {
    throw new Error('[redis] client not initialized — call connect() first');
  }
  return client;
}

// Encerramento do cliente principal COM PRAZO.
//
// quit() aguarda a fila de comandos drenar; com o Redis indisponível essa fila
// nunca drena e a chamada fica pendente para sempre — foi o que travou uma
// corrida inteira depois de o resumo já ter sido impresso. Aqui o quit() educado
// é tentado primeiro e, se não concluir dentro do prazo, o socket é destruído.
export async function disconnect({ graceMs = 2000 } = {}) {
  if (!client) return 'sem-cliente';

  const alvo = client;
  client = null;

  const quitP = alvo.quit().then(() => 'quit', () => 'quit-rejeitado');
  const espera = new Promise((resolve) => setTimeout(() => resolve('quit-travado'), graceMs));
  const resultado = await Promise.race([quitP, espera]);

  if (resultado === 'quit') {
    console.log('[redis] disconnected');
    return 'quit';
  }

  try {
    await alvo.disconnect();
    console.warn(`[redis] quit() não concluiu em ${graceMs}ms (${resultado}) — conexão destruída`);
    return 'disconnect-forcado';
  } catch {
    // disconnect() lança quando já está fechado: o estado final é o que importa.
    console.warn(`[redis] encerrado à força após ${resultado}`);
    return alvo.isOpen ? 'ainda-aberto' : 'ja-fechado';
  }
}
