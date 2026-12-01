// Supervisor de perna experimental: prazo máximo e encerramento controlado.
//
// POR QUE UM PRAZO POR PERNA NÃO BASTA SER UM Promise.race
//
// Com a política de reconexão padrão do node-redis, um Redis permanentemente
// indisponível não faz os comandos falharem: eles ficam ENFILEIRADOS esperando
// uma reconexão que não vem. Medido na versão 4.7.1 deste projeto:
//
//   XADD .................. pendente indefinidamente
//   XREADGROUP (BLOCK) .... pendente indefinidamente
//   quit() ................ pendente indefinidamente (o próprio caminho de limpeza trava)
//   connect() ............. pendente indefinidamente (trava já na abertura)
//
// PUBLISH, XPENDING, XAUTOCLAIM e UNSUBSCRIBE passam pela mesma fila e se
// comportam igual. Um Promise.race com um timer devolveria o controle ao
// chamador, mas deixaria todas essas operações penduradas — e elas poderiam
// ressuscitar e mexer em contadores depois do relatório fechado.
//
// O desbloqueio real é disconnect(), que destrói o socket e REJEITA tudo que
// estava na fila (medido: 1 ms). É sobre isso que este supervisor é construído.
//
// O QUE ELE FAZ AO EXPIRAR
//
//   1. Fecha o portão (gate): nenhuma tarefa sobrevivente pode mais atualizar
//      marcos, ledgers ou métricas.
//   2. Destrói as conexões REGISTRADAS NESTA PERNA, desbloqueando o que estava
//      pendente. Conexões de outras pernas, do cliente principal da corrida ou
//      de qualquer serviço externo não são tocadas.
//   3. Deixa a corrida seguir para o relatório, que é montado só com estado em
//      memória — nenhuma consulta ao Redis é necessária para produzi-lo.
//
// Enquanto a perna está ativa, a política de reconexão permanece exatamente a
// padrão: o supervisor não a altera, só age quando o prazo termina.

import { performance } from 'node:perf_hooks';

export const DEFAULT_LEG_DEADLINE_MS = 300_000;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Encerra um cliente com prazo: tenta quit() educado e, se ele travar (o que
// acontece quando o Redis sumiu), força disconnect(). Nunca lança.
export async function encerrarCliente(client, conn, { graceMs = 1000 } = {}) {
  if (!client) return 'sem-cliente';
  if (conn) conn.markIntentionalClose();

  // O quit() pendente é capturado aqui mesmo: depois do disconnect() ele
  // rejeita, e sem este catch viraria rejeição não tratada.
  const quitP = client.quit().then(() => 'quit', () => 'quit-rejeitado');
  const resultado = await Promise.race([quitP, sleep(graceMs).then(() => 'quit-travado')]);

  if (resultado === 'quit') return 'quit';

  try {
    await client.disconnect();
    if (conn) conn.noteCloseIssue('quit-travado-forcando-disconnect', new Error(resultado));
    return 'disconnect-forcado';
  } catch (err) {
    // disconnect() lança quando o cliente JÁ está fechado — por exemplo porque
    // o quit() rejeitado já derrubou o socket. O contrato aqui é o estado
    // final, não o caminho: se terminou fechado, o encerramento deu certo.
    if (!client.isOpen) {
      if (conn) conn.noteCloseIssue('disconnect-redundante', err);
      return 'ja-fechado';
    }
    // Só isto é falha de verdade: o cliente continua aberto.
    if (conn) conn.noteCloseIssue('disconnect', err);
    return 'disconnect-falhou';
  }
}

export class LegSupervisor {
  constructor({ nome, model, scenario, deadlineMs = DEFAULT_LEG_DEADLINE_MS, diagnostics = null }) {
    this.nome = nome;
    this.model = model;
    this.scenario = scenario;
    this.deadlineMs = deadlineMs;
    this.diagnostics = diagnostics;

    this.legStartAt = null;
    this.deadlineAt = null;
    this.expiradoEm = null;
    this.motivo = null;
    this._aberto = true;
    this._timer = null;
    this._registrados = [];   // { component, client, conn }
    this._encerramentos = []; // resultado do fechamento forçado de cada cliente
  }

  // Portão: enquanto aberto, tarefas podem atualizar estado compartilhado.
  get aberto() { return this._aberto; }
  get expirado() { return this.expiradoEm !== null; }

  get decorridoMs() {
    return this.legStartAt === null ? null : performance.now() - this.legStartAt;
  }

  get restanteMs() {
    return this.deadlineAt === null ? null : Math.max(0, this.deadlineAt - performance.now());
  }

  // Arma o prazo ANTES de qualquer I/O da perna — inclusive antes do connect()
  // do primeiro cliente, que também pode travar.
  armar() {
    this.legStartAt = performance.now();
    this.deadlineAt = this.legStartAt + this.deadlineMs;
    this._timer = setTimeout(() => {
      this.encerrarForcado('prazo-da-perna-esgotado').catch(() => {});
    }, this.deadlineMs);
    if (typeof this._timer.unref === 'function') this._timer.unref();
    return this;
  }

  desarmar() {
    if (this._timer) {
      clearTimeout(this._timer);
      this._timer = null;
    }
  }

  // Registra um cliente como pertencente a ESTA perna. Só o que está aqui pode
  // ser destruído quando o prazo esgota.
  registrar(client, conn, component) {
    this._registrados.push({ component, client, conn });
    return client;
  }

  // Fecha o portão e destrói as conexões da perna, desbloqueando pendências.
  async encerrarForcado(motivo) {
    if (this.expirado) return;
    this.expiradoEm = performance.now();
    this.motivo = motivo;
    this._aberto = false;
    this.desarmar();

    console.warn(`\n[perna:${this.nome}] *** ${motivo} após ${(this.decorridoMs / 1000).toFixed(1)}s ***`);
    console.warn(`[perna:${this.nome}] fechando portão e destruindo ${this._registrados.length} conexão(ões) desta perna`);
    console.warn(`[perna:${this.nome}] (o cliente principal da corrida e outras pernas não são tocados)`);

    for (const { component, client, conn } of this._registrados) {
      try {
        // disconnect() direto: quit() travaria pelo mesmo motivo que travou a
        // operação original.
        if (conn) conn.markIntentionalClose();
        await client.disconnect();
        this._encerramentos.push({ component, resultado: 'disconnect' });
      } catch (err) {
        this._encerramentos.push({ component, resultado: 'falhou', mensagem: err?.message ?? String(err) });
        if (conn) conn.noteCloseIssue('disconnect-por-prazo', err);
      }
    }
  }

  // Fechamento normal: educado, com prazo, sem destruir à força sem necessidade.
  async encerrarNormal({ graceMs = 1000 } = {}) {
    this.desarmar();
    this._aberto = false;
    for (const { component, client, conn } of this._registrados) {
      const r = await encerrarCliente(client, conn, { graceMs });
      this._encerramentos.push({ component, resultado: r });
    }
  }

  snapshot() {
    return {
      nome: this.nome,
      deadlineMs: this.deadlineMs,
      decorridoMs: this.decorridoMs,
      expirado: this.expirado,
      motivo: this.motivo,
      conexoesRegistradas: this._registrados.length,
      encerramentos: this._encerramentos.slice(),
    };
  }
}
