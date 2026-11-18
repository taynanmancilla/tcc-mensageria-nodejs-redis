// Tempo de permanência em fila — exclusivo do modelo P2P (Redis Streams).
//
// DEFINIÇÃO OPERACIONAL
//
//   tempo em fila inicial = t_processamento − t_inserção
//
//     t_inserção     = prefixo em milissegundos do ID da entrada do stream
//                      ("<ms>-<seq>"), atribuído pelo RELÓGIO DO REDIS no
//                      momento do XADD. É a inserção CONFIRMADA pelo broker.
//     t_processamento = Date.now() no RELÓGIO DO HOST, lido no instante em que
//                      o código consumidor começa a tratar a mensagem.
//
// Por que não usar o `timestamp` do payload: ele é capturado ANTES do XADD, no
// produtor, e portanto é instante de envio — não de inserção confirmada. Usá-lo
// reproduziria a latência ponta a ponta já coletada por tcc_message_latency_seconds,
// que é outra medida e permanece inalterada.
//
// DOIS RELÓGIOS, SEM SINCRONIZAÇÃO ASSUMIDA
//
// A subtração cruza dois relógios distintos. No ambiente do experimento o Redis
// roda em contêiner sobre o mesmo kernel do host, de modo que ambos leem a mesma
// fonte de tempo — mas isso é uma expectativa, não uma garantia. Por isso
// measureRedisClockOffset() mede o desvio com bracketing e devolve também a
// incerteza; o valor NÃO é usado para corrigir as amostras (corrigir embutiria
// uma estimativa dentro do observável), e sim reportado ao lado delas para que o
// erro sistemático possa ser limitado na leitura.
//
// TRUNCAMENTO
//
// O ID do stream tem resolução de 1 ms e é truncado, não arredondado: uma
// inserção real em t=1000,9 ms vira 1000. Isso ANTECIPA t_inserção e portanto
// SUPERESTIMA o tempo em fila em até 1 ms (≈0,5 ms em média). Para as faixas já
// observadas no experimento (unidades de milissegundos) esse viés não é
// desprezível e precisa constar da leitura dos resultados.
//
// SEPARAÇÃO ENTRE ESPERA INICIAL E RECUPERAÇÃO
//
// Mensagens processadas pelo caminho de recuperação (XAUTOCLAIM, após falha
// simulada) NUNCA entram no histograma de espera inicial: elas atravessaram uma
// janela de falha artificial e contaminariam a distribuição. Vão para um
// histograma próprio, de tempo até recuperação.
//
// Pub/Sub não tem fila persistente nem carimbo de ingestão exposto; nenhuma
// função deste módulo aceita outro modelo além de p2p — o rótulo é fixo.

import { performance } from 'node:perf_hooks';
import { queueTimeInitial, queueTimeToRecovery, queueTimeNegativeSamples } from './metrics.js';

const MODEL = 'p2p';
const CLOCK_SAMPLES = 5;

// Relógio de parede do host com resolução SUB-MILISSEGUNDO.
//
// Date.now() é quantizado em 1 ms, o que bastaria para dominar a medição: as
// esperas observadas no experimento estão na casa de poucos milissegundos, e
// com Date.now() toda amostra cai em milissegundo inteiro. performance.timeOrigin
// é o instante de parede do início do processo e performance.now() é monotônico
// com resolução de microssegundos; a soma dá um instante de parede fino o
// bastante para a faixa medida.
//
// Ressalva: por ser ancorado em timeOrigin, este relógio não acompanha ajustes
// do relógio do sistema feitos durante a corrida. Para execuções de minutos,
// como as do experimento, o desvio é desprezível.
export function hostNowMs() {
  return performance.timeOrigin + performance.now();
}

// Extrai o instante de inserção (ms, relógio do Redis) do ID da entrada.
// Devolve null se o ID não tiver o formato esperado.
export function entryIdToMs(entryId) {
  if (typeof entryId !== 'string' || entryId.length === 0) return null;
  const dash = entryId.indexOf('-');
  const msPart = dash === -1 ? entryId : entryId.slice(0, dash);
  if (!/^\d+$/.test(msPart)) return null;
  const ms = Number(msPart);
  return Number.isFinite(ms) && ms > 0 ? ms : null;
}

// Calcula o tempo em fila em segundos. Nunca lança: classifica a amostra.
//   ok=true                       → amostra válida, observável
//   ok=false, reason='negativo'   → desvio de relógio; seconds vem preenchido
//                                   para diagnóstico, mas não deve ser observado
//   ok=false, reason='id-invalido'→ ID fora do formato <ms>-<seq>
export function computeQueueTimeSeconds(entryId, processingStartMs) {
  const insertedMs = entryIdToMs(entryId);
  if (insertedMs === null) return { ok: false, reason: 'id-invalido', seconds: null };
  if (!Number.isFinite(processingStartMs)) return { ok: false, reason: 'id-invalido', seconds: null };

  const seconds = (processingStartMs - insertedMs) / 1000;
  if (seconds < 0) return { ok: false, reason: 'negativo', seconds };
  return { ok: true, reason: null, seconds };
}

// Agregado por corrida, mantido em processo. Permite reportar contagem, média,
// mínimo e máximo no resumo da execução sem depender de consulta posterior ao
// Prometheus. Percentis continuam vindo do histograma — calcular percentil em
// processo exigiria guardar todas as amostras, custo que esta etapa não assume.
export class QueueTimeAccumulator {
  constructor(label) {
    this.label = label;
    this.count = 0;
    this.sumSeconds = 0;
    this.minSeconds = null;
    this.maxSeconds = null;
    this.negatives = 0;            // amostras descartadas por serem negativas
    this.worstNegativeSeconds = null;
    this.invalid = 0;              // amostras descartadas por ID ilegível
  }

  observe(seconds) {
    this.count++;
    this.sumSeconds += seconds;
    if (this.minSeconds === null || seconds < this.minSeconds) this.minSeconds = seconds;
    if (this.maxSeconds === null || seconds > this.maxSeconds) this.maxSeconds = seconds;
  }

  recordNegative(seconds) {
    this.negatives++;
    if (this.worstNegativeSeconds === null || seconds < this.worstNegativeSeconds) {
      this.worstNegativeSeconds = seconds;
    }
  }

  recordInvalid() {
    this.invalid++;
  }

  get meanSeconds() {
    return this.count > 0 ? this.sumSeconds / this.count : null;
  }

  summary() {
    return {
      label: this.label,
      count: this.count,
      meanSeconds: this.meanSeconds,
      minSeconds: this.minSeconds,
      maxSeconds: this.maxSeconds,
      negatives: this.negatives,
      worstNegativeSeconds: this.worstNegativeSeconds,
      invalid: this.invalid,
    };
  }
}

// Estrutura passada adiante pelo runner, agrupando os dois acumuladores e a
// calibração de relógio — evita alongar duas vezes as listas de parâmetros.
export function createQueueMetrics(scenario) {
  return {
    scenario,
    initial: new QueueTimeAccumulator('espera inicial'),
    recovery: new QueueTimeAccumulator('até recuperação'),
    clock: null,
  };
}

function apply(accumulator, histogram, scenario, result) {
  if (!result.ok) {
    if (result.reason === 'negativo') {
      // Amostra negativa NUNCA entra no histograma: ela indica desvio entre os
      // relógios, não espera. Fica contada e visível no resumo.
      accumulator.recordNegative(result.seconds);
      queueTimeNegativeSamples.inc({ model: MODEL, scenario });
    } else {
      accumulator.recordInvalid();
    }
    return false;
  }
  accumulator.observe(result.seconds);
  histogram.observe({ model: MODEL, scenario }, result.seconds);
  return true;
}

// Registra a espera inicial. Deve ser chamada APENAS no primeiro processamento
// observado de um mid (o chamador decide, usando o retorno de Ledger.record),
// e nunca pelo caminho de recuperação.
export function recordInitialQueueTime(queueMetrics, entryId, processingStartMs) {
  if (!queueMetrics) return false;
  const result = computeQueueTimeSeconds(entryId, processingStartMs);
  return apply(queueMetrics.initial, queueTimeInitial, queueMetrics.scenario, result);
}

// Registra o tempo até recuperação, exclusivo do caminho XAUTOCLAIM.
export function recordRecoveryQueueTime(queueMetrics, entryId, processingStartMs) {
  if (!queueMetrics) return false;
  const result = computeQueueTimeSeconds(entryId, processingStartMs);
  return apply(queueMetrics.recovery, queueTimeToRecovery, queueMetrics.scenario, result);
}

// Mede o desvio entre o relógio do host e o do Redis, sem assumir sincronia.
//
// Para cada amostra: t0 = Date.now(); TIME; t1 = Date.now(). O instante do host
// correspondente à leitura do Redis está em algum ponto de [t0, t1]; a melhor
// estimativa pontual é o ponto médio, e a incerteza é metade do round-trip.
// Fica a amostra de menor round-trip, que é a de menor incerteza.
//
//   offsetMs > 0  → relógio do Redis adiantado em relação ao do host
//   offsetMs < 0  → relógio do Redis atrasado
export async function measureRedisClockOffset(client, samples = CLOCK_SAMPLES) {
  let best = null;

  for (let i = 0; i < samples; i++) {
    const t0 = hostNowMs();
    const redisTime = await client.time();
    const t1 = hostNowMs();

    // client.time() devolve um Date com a propriedade `microseconds` contendo os
    // microssegundos dentro do segundo; o resto sub-milissegundo refina a leitura.
    const subMs = typeof redisTime?.microseconds === 'number'
      ? (redisTime.microseconds % 1000) / 1000
      : 0;
    const redisMs = redisTime.getTime() + subMs;

    const roundTripMs = t1 - t0;
    const hostMidpointMs = t0 + roundTripMs / 2;
    const offsetMs = redisMs - hostMidpointMs;

    if (best === null || roundTripMs < best.roundTripMs) {
      best = { offsetMs, uncertaintyMs: roundTripMs / 2, roundTripMs, samples };
    }
  }

  return best;
}

export function formatClockCalibration(clock) {
  if (!clock) return 'calibração de relógio indisponível';
  const sinal = clock.offsetMs >= 0 ? '+' : '';
  return `offset Redis−host ${sinal}${clock.offsetMs.toFixed(3)} ms `
       + `(±${clock.uncertaintyMs.toFixed(3)} ms, round-trip ${clock.roundTripMs} ms, melhor de ${clock.samples})`;
}
