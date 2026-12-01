import { runScenario } from './scenario-runner.js';
import { disconnect } from '../common/redis.js';
import { RUN_STATUS } from './burst.js';

const scenarioId = process.argv[2];

if (!scenarioId) {
  console.error('[runner] Erro: informe o ID do cenário como argumento.');
  console.error('[runner] Exemplo: node src/load-runner/run.js c1-baseline');
  process.exit(1);
}

// Uma falha fora do tratamento das pernas (ex.: cenário inexistente, Redis
// inacessível) não pode sumir sem explicação: o processo encerra com código de
// erro e a mensagem aparece. Falhas DENTRO de uma perna já são tratadas lá, com
// resumo parcial impresso e status INTERROMPIDA.
let resultado;
try {
  resultado = await runScenario(scenarioId);
} catch (err) {
  console.error('\n[runner] FALHA IRRECUPERÁVEL — nenhum resumo pôde ser produzido.');
  console.error(`[runner] ${err?.stack ?? err}`);
  try { await disconnect(); } catch { /* conexão já pode estar caída */ }
  process.exit(2);
}

const { server, status } = resultado;

if (status === RUN_STATUS.INTERROMPIDA) {
  // O resumo parcial JÁ foi impresso por printSummary(). Encerra com código de
  // erro em vez de aguardar Ctrl+C: a corrida não produziu resultado válido.
  console.error('\n[runner] Corrida INTERROMPIDA — o resumo acima é parcial.');
  console.error('[runner] Encerrando com código de erro; os números não valem como resultado experimental.');
  await disconnect();
  server.close();
  process.exit(1);
}

process.on('SIGINT', async () => {
  console.log('\n[runner] Encerrando...');
  await disconnect();
  server.close();
  process.exit(0);
});
