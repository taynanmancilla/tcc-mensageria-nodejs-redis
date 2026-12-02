// Cadência global de emissão — mecanismo do cenário C4C (controle pareado ao C4B).
//
// O QUE ESTE MÓDULO É, E O QUE NÃO É
//
// O C4B mede a taxa que o sistema ALCANÇA quando nada a limita. O C4C impõe
// uma taxa nominal e mede o sistema sob essa cadência. Tudo o mais — volume,
// payload, topologia, concorrência máxima, lote de leitura, critérios de
// conclusão, reconciliação, prazos — é idêntico. A cadência é a única variável
// experimental.
//
// Este módulo NÃO substitui o rateTicker de rate.js. Aquele é por emissor,
// sequencial (uma mensagem em voo), e continua servindo os cenários históricos
// C1–C5 sem nenhuma alteração. Este aqui é compartilhado, global, e convive com
// concorrência limitada.
//
// UM ÚNICO AGENDADOR PARA TRÊS EMISSORES CONCORRENTES — POR QUE FUNCIONA
//
// Os três emissores são tarefas assíncronas no MESMO processo Node.js, que é
// single-threaded. Não há paralelismo real entre elas: cada uma só cede o
// controle num `await`. Logo, um trecho SÍNCRONO de código executa inteiro sem
// interleaving — é exatamente o argumento já usado em runBounded() para
// incrementar o índice sem trava.
//
// A reserva do instante de liberação (#reservar) é um trecho síncrono: lê
// `ultimaReservaAt`, calcula o próximo instante e grava de volta, sem nenhum
// `await` no meio. Duas tarefas nunca podem receber o mesmo instante. É por
// isso que um único objeto Pacer coordena corretamente os três emissores.
//
// Consequência direta: a taxa nominal é do AGREGADO, não de cada emissor. Três
// emissores compartilhando um pacer de 1.000 msg/s produzem 1.000 msg/s no
// total, não 3.000. Se cada emissor tivesse o próprio agendador, a taxa seria
// multiplicada pelo número de emissores — é o erro que este desenho evita.
//
// A REGRA DE AGENDAMENTO (sem compensação)
//
//   liberacaoAt = max(agora, ultimaReservaAt + intervalo)
//
// Duas propriedades saem dessa única linha:
//
//   1. NUNCA COMPENSA. Quando o processo atrasa, `ultimaReservaAt + intervalo`
//      fica no passado e o `max` com `agora` DESCARTA a dívida acumulada. Uma
//      agenda do tipo `t0 + k × intervalo` faria o contrário: depois de uma
//      pausa de 500 ms, 500 mensagens estariam vencidas e sairiam em rajada
//      para "recuperar o atraso". Aqui o tempo perdido é perdido, medido e
//      reportado — jamais recuperado às custas da cadência.
//
//   2. NUNCA COMPRIME. Duas liberações consecutivas nunca ficam a menos de um
//      intervalo uma da outra, porque cada reserva parte da anterior.
//
// RELÓGIO MONOTÔNICO
//
// Todo o agendamento usa performance.now(), que é monotônico e imune a ajustes
// do relógio de parede. Date.now() daria saltos — e, com intervalo de 1 ms, sua
// quantização de 1 ms dominaria a decisão.
//
// REATRASO DEPOIS DE UMA PAUSA DO EVENT LOOP
//
// A regra acima governa as RESERVAS. As tarefas que já estavam dormindo com
// instante reservado acordam todas juntas no fim de uma pausa longa. Sem
// tratamento, isso seria uma rajada — pequena e limitada pela concorrência,
// mas ainda assim uma rajada de compensação.
//
// Por isso uma tarefa que acorda atrasada além de `rereservarAposMs` devolve o
// instante vencido e RESERVA OUTRO, no fim da fila. O lote acumulado volta a
// sair espaçado pelo intervalo nominal. A rereserva é feita no máximo uma vez
// por mensagem, o que impede qualquer laço de realimentação.

import { performance } from 'node:perf_hooks';

// Desvio relativo tolerado entre taxa nominal e taxa observada antes de a
// corrida ser declarada incapaz de sustentar a cadência.
export const CADENCE_TOLERANCE = 0.05;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class GlobalPacer {
  constructor({
    nominalRatePerSecond,
    gate = null,
    tolerance = CADENCE_TOLERANCE,
    // Limiar para devolver um instante vencido e reservar outro. Precisa ficar
    // bem acima do jitter normal de setTimeout (~1 ms), senão toda liberação
    // rereservaria. Padrão: 10 intervalos, nunca menos que 10 ms.
    rereservarAposMs = null,
    clock = () => performance.now(),
    sleepFn = sleep,
  } = {}) {
    if (!Number.isFinite(nominalRatePerSecond) || nominalRatePerSecond <= 0) {
      throw new Error(`taxa nominal inválida para a cadência: ${nominalRatePerSecond}`);
    }
    this.nominalRatePerSecond = nominalRatePerSecond;
    this.intervalMs = 1000 / nominalRatePerSecond;
    this.gate = gate;
    this.tolerance = tolerance;
    this.rereservarAposMs = rereservarAposMs ?? Math.max(10, this.intervalMs * 10);
    this.clock = clock;
    this.sleepFn = sleepFn;

    this.ultimaReservaAt = null;

    this.tickets = 0;              // liberações concedidas
    this.bloqueadosPeloPortao = 0; // acquire() recusado com a perna encerrada
    this.primeiraLiberacaoAt = null;
    this.ultimaLiberacaoAt = null;

    this.atrasados = 0;            // liberações que saíram depois do instante reservado
    this.atrasoSomaMs = 0;
    this.atrasoMaxMs = 0;
    this.rereservas = 0;
    this.tempoDescartadoMs = 0;    // dívida descartada pelo max(agora, ...)
  }

  // Reserva SÍNCRONA do próximo instante de liberação. Nenhum `await` entre a
  // leitura e a escrita de `ultimaReservaAt` — é isso que torna a coordenação
  // entre emissores concorrentes correta sem trava.
  #reservar() {
    const agora = this.clock();
    if (this.ultimaReservaAt === null) {
      this.ultimaReservaAt = agora;
      return agora;
    }
    const proximo = this.ultimaReservaAt + this.intervalMs;
    if (proximo <= agora) {
      // Atrasado: a dívida é DESCARTADA aqui, nunca recuperada em rajada.
      this.tempoDescartadoMs += agora - proximo;
      this.ultimaReservaAt = agora;
      return agora;
    }
    this.ultimaReservaAt = proximo;
    return proximo;
  }

  // Espera o instante nominal desta mensagem. Devolve 'liberado' ou
  // 'portao-fechado'.
  async acquire() {
    if (this.gate && !this.gate.aberto) {
      this.bloqueadosPeloPortao++;
      return 'portao-fechado';
    }

    let liberacaoAt = this.#reservar();
    let jaRereservou = false;

    for (;;) {
      const espera = liberacaoAt - this.clock();
      if (espera > 0) await this.sleepFn(espera);

      // O portão pode ter fechado durante a espera (prazo da perna esgotado).
      if (this.gate && !this.gate.aberto) {
        this.bloqueadosPeloPortao++;
        return 'portao-fechado';
      }

      const agora = this.clock();
      const atraso = agora - liberacaoAt;

      if (atraso > this.rereservarAposMs && !jaRereservou) {
        // Acordou muito depois do instante reservado: o event loop travou. Em
        // vez de sair agora junto com todas as outras tarefas acumuladas,
        // devolve o instante vencido e pega outro no fim da fila.
        jaRereservou = true;
        this.rereservas++;
        liberacaoAt = this.#reservar();
        continue;
      }

      if (atraso > 0) {
        this.atrasados++;
        this.atrasoSomaMs += atraso;
        if (atraso > this.atrasoMaxMs) this.atrasoMaxMs = atraso;
      }

      this.tickets++;
      if (this.primeiraLiberacaoAt === null) this.primeiraLiberacaoAt = agora;
      this.ultimaLiberacaoAt = agora;
      return 'liberado';
    }
  }

  get spanMs() {
    if (this.primeiraLiberacaoAt === null || this.ultimaLiberacaoAt === null) return null;
    return this.ultimaLiberacaoAt - this.primeiraLiberacaoAt;
  }

  // Taxa efetivamente imposta pelo agendador.
  //
  // N liberações espaçadas pelo intervalo cobrem (N−1) intervalos, não N: usar
  // N no numerador superestimaria a taxa. Com N grande a diferença é
  // irrelevante, mas num piloto curto não é.
  get observedRatePerSecond() {
    const span = this.spanMs;
    if (span === null || span <= 0 || this.tickets < 2) return null;
    return (this.tickets - 1) / (span / 1000);
  }

  get relativeDeviation() {
    const obs = this.observedRatePerSecond;
    if (obs === null) return null;
    return (obs - this.nominalRatePerSecond) / this.nominalRatePerSecond;
  }

  // Falso quando o agendador não conseguiu impor a taxa pedida. Um desvio
  // negativo além da tolerância significa que o processo não deu conta; um
  // desvio positivo além dela significaria liberação mais rápida que o nominal
  // e seria defeito do próprio mecanismo.
  get sustentou() {
    const desvio = this.relativeDeviation;
    if (desvio === null) return null;
    return Math.abs(desvio) <= this.tolerance;
  }

  snapshot() {
    return {
      nominalRatePerSecond: this.nominalRatePerSecond,
      intervalMs: this.intervalMs,
      tickets: this.tickets,
      primeiraLiberacaoAt: this.primeiraLiberacaoAt,
      ultimaLiberacaoAt: this.ultimaLiberacaoAt,
      spanMs: this.spanMs,
      observedRatePerSecond: this.observedRatePerSecond,
      relativeDeviation: this.relativeDeviation,
      tolerance: this.tolerance,
      sustentou: this.sustentou,
      atrasados: this.atrasados,
      fracaoAtrasada: this.tickets > 0 ? this.atrasados / this.tickets : null,
      atrasoMedioMs: this.atrasados > 0 ? this.atrasoSomaMs / this.atrasados : null,
      atrasoMaxMs: this.atrasados > 0 ? this.atrasoMaxMs : null,
      rereservas: this.rereservas,
      tempoDescartadoMs: this.tempoDescartadoMs,
      bloqueadosPeloPortao: this.bloqueadosPeloPortao,
    };
  }
}

// Decide, a partir do cenário, se a orquestração de VOLUME (a do C4B) deve ser
// usada. 'burst' e 'paced' compartilham exatamente o mesmo runner — é essa
// função que garante isso num ponto único.
export function usaOrquestracaoDeVolume(scenario) {
  return scenario?.pattern === 'burst' || scenario?.pattern === 'paced';
}

// Resolve a cadência declarada no cenário e RECUSA combinações ambíguas.
//
// O campo é `cadenceRatePerSecond`, deliberadamente distinto do `rate` dos
// cenários históricos: `rate` participa da derivação de volume (rate × duration)
// e do rateTicker por emissor. Nomes separados impedem que um cenário de volume
// caia por engano em qualquer um desses caminhos.
//
// Devolve null quando não há cadência (C4B). Lança quando a configuração é
// contraditória — é o que torna "o C4B não tem cadência" uma garantia
// estrutural, e não uma convenção.
export function resolveCadence(scenario) {
  const declarada = scenario?.cadenceRatePerSecond;
  const pattern = scenario?.pattern;

  if (pattern === 'burst') {
    if (declarada !== undefined && declarada !== null) {
      throw new Error(
        `cenário '${scenario.id}': pattern 'burst' é por definição SEM cadência, ` +
        `mas declara cadenceRatePerSecond=${declarada}. Use pattern 'paced' para o controle cadenciado.`,
      );
    }
    return null;
  }

  if (pattern === 'paced') {
    if (!Number.isFinite(declarada) || declarada <= 0) {
      throw new Error(
        `cenário '${scenario.id}': pattern 'paced' exige cadenceRatePerSecond numérico e positivo ` +
        `(recebido: ${JSON.stringify(declarada)}).`,
      );
    }
    return { ratePerSecond: declarada };
  }

  return null;
}

export function formatCadence(p) {
  if (!p) return 'sem cadência (rajada)';
  const obs = p.observedRatePerSecond;
  const dev = p.relativeDeviation;
  const partes = [
    `nominal ${p.nominalRatePerSecond} msg/s (intervalo ${p.intervalMs.toFixed(3)} ms)`,
    `observada ${obs === null ? '—' : obs.toFixed(1)} msg/s`,
    `desvio ${dev === null ? '—' : `${(dev * 100).toFixed(2)}%`}`,
  ];
  return partes.join(' | ');
}
