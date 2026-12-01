// Diagnóstico de ciclo de vida das conexões Redis.
//
// PROBLEMA QUE ESTE MÓDULO RESOLVE
//
// Todo cliente criado por `client.duplicate()` é um EventEmitter novo: ele NÃO
// herda os listeners do cliente principal. Sem um listener de 'error', o Node
// transforma o evento em exceção não capturada e derruba o processo. Foi o que
// se verificou na revisão da Etapa 3: um `CLIENT KILL TYPE pubsub` contra um
// assinante ativo produzia "Socket closed unexpectedly" e encerrava a corrida.
//
// O QUE ESTE MÓDULO NÃO FAZ
//
//   - Não altera a política de reconexão. Os clientes continuam com a
//     estratégia padrão do node-redis, herdada do cliente principal.
//   - Não engole erros: cada ocorrência é registrada com contexto e contabilizada,
//     e o resumo da corrida mostra os totais.
//   - Não atribui causa. Uma desconexão é registrada como desconexão; dizer que
//     ela veio de limite de buffer exigiria evidência que o cliente não tem.
//
// CONFIRMAÇÃO FUNCIONAL
//
// O node-redis reconecta e re-assina sozinho, e tanto `isOpen` quanto `isReady`
// voltam a `true` — sem distinguir "o socket subiu" de "a assinatura voltou a
// entregar". Por isso, depois de uma reconexão o estado vai para
// RECONECTADA_NAO_CONFIRMADA e só avança para CONFIRMADA quando o componente
// apresenta evidência positiva (uma entrega observada, um comando bem-sucedido).
//
// RELÓGIOS
//
// Cada evento guarda `atMs` (monotônico, performance.now()) e `wallIso` (relógio
// de parede). São campos separados e NUNCA devem ser subtraídos entre si:
// durações saem de `atMs`, datas legíveis saem de `wallIso`.

import { performance } from 'node:perf_hooks';

export const CONN = {
  ABERTA: 'aberta',
  ERRO: 'erro',
  RECONECTANDO: 'reconectando',
  RECONECTADA_NAO_CONFIRMADA: 'reconectada-nao-confirmada',
  CONFIRMADA: 'confirmada',
  ENCERRADA_INTENCIONALMENTE: 'encerrada-intencionalmente',
  DESCONECTADA: 'desconectada',
};

const LOG_PRIMEIROS = 5;   // erros logados integralmente por componente
const LOG_A_CADA = 50;     // depois disso, loga 1 a cada N (nunca para de contar)

export class ConnectionDiagnostics {
  constructor() {
    this.components = new Map();
    this.events = [];
  }

  _ensure(component, meta) {
    if (!this.components.has(component)) {
      this.components.set(component, {
        component,
        ...meta,
        estado: CONN.ABERTA,
        erros: 0,
        reconexoes: 0,
        desconexoes: 0,
        encerramentoIntencional: false,
        confirmadaApos: null,     // atMs da confirmação funcional pós-reconexão
        evidenciaConfirmacao: null,
        primeiroErroAtMs: null,
        ultimoErroAtMs: null,
        ultimaMensagemErro: null,
      });
    }
    return this.components.get(component);
  }

  record(component, tipo, detalhe = {}, meta = {}) {
    const c = this._ensure(component, meta);
    const evento = {
      component,
      tipo,
      atMs: performance.now(),
      wallIso: new Date().toISOString(),
      ...detalhe,
    };
    this.events.push(evento);
    return { c, evento };
  }

  get totalErros() {
    let n = 0;
    for (const c of this.components.values()) n += c.erros;
    return n;
  }

  get totalDesconexoes() {
    let n = 0;
    for (const c of this.components.values()) n += c.desconexoes;
    return n;
  }

  // Componentes que terminaram em estado não confirmado — nem saudáveis nem
  // comprovadamente quebrados. É a categoria que não pode virar "perda".
  get componentesNaoConfirmados() {
    return [...this.components.values()].filter(
      (c) => c.estado === CONN.RECONECTANDO || c.estado === CONN.RECONECTADA_NAO_CONFIRMADA || c.estado === CONN.DESCONECTADA,
    );
  }

  snapshot() {
    return {
      totalErros: this.totalErros,
      totalDesconexoes: this.totalDesconexoes,
      componentes: [...this.components.values()].map((c) => ({ ...c })),
      eventos: this.events.slice(),
    };
  }
}

// Cria o handle de um componente ANTES do cliente existir (há pontos, como
// subscribe(), em que o cliente é criado lá dentro). O handle é então ligado ao
// cliente com handle.attach(client).
export function createConnectionHandle({ diagnostics, component, model, scenario }) {
  const meta = { model, scenario };
  const estado = diagnostics._ensure(component, meta);

  const handle = {
    component,
    get estado() { return estado.estado; },

    attach(client) {
      bindLifecycle(client, { diagnostics, estado, component, meta });
      return client;
    },

    // Evidência positiva de que o componente voltou a funcionar de fato.
    confirmFunctional(evidencia) {
      if (estado.estado === CONN.RECONECTADA_NAO_CONFIRMADA) {
        const { evento } = diagnostics.record(component, 'confirmacao-funcional', { evidencia }, meta);
        estado.estado = CONN.CONFIRMADA;
        estado.confirmadaApos = evento.atMs;
        estado.evidenciaConfirmacao = evidencia;
        console.log(`[conn:${component}] funcionamento confirmado por: ${evidencia}`);
      }
    },

    // Marcar ANTES de quit()/unsubscribe() para distinguir de queda real.
    markIntentionalClose() {
      estado.encerramentoIntencional = true;
      diagnostics.record(component, 'encerramento-intencional', {}, meta);
    },

    // Problema ao fechar uma conexão já caída: registrado, mas não contado
    // como erro de experimento.
    noteCloseIssue(operacao, err) {
      diagnostics.record(component, 'falha-no-encerramento', {
        operacao, mensagem: err?.message ?? String(err),
      }, meta);
    },

    snapshot() { return { ...estado }; },
  };

  return handle;
}

// Conveniência para quando o cliente já existe.
export function attachConnectionDiagnostics(client, opts) {
  const handle = createConnectionHandle(opts);
  handle.attach(client);
  return handle;
}

// Diagnóstico da corrida em andamento. O runner executa um cenário por
// processo, então um registro de nível de módulo é suficiente e evita costurar
// o objeto por dez assinaturas de função.
let diagnosticoDaCorrida = null;

export function setRunDiagnostics(diagnostics) {
  diagnosticoDaCorrida = diagnostics;
  return diagnostics;
}

export function getRunDiagnostics() {
  return diagnosticoDaCorrida;
}

// Supervisor da perna em andamento. Todo cliente duplicado enquanto houver um
// supervisor ativo é registrado NELE — e só esses podem ser destruídos quando o
// prazo da perna esgota. O cliente principal da corrida nunca é registrado,
// então nunca é destruído por prazo de perna.
let supervisorDaPerna = null;

export function setLegSupervisor(supervisor) {
  supervisorDaPerna = supervisor;
  return supervisor;
}

export function getLegSupervisor() {
  return supervisorDaPerna;
}

// Substitui `client.duplicate()` em todo o runner: duplica E liga os listeners
// de ciclo de vida. Todo cliente duplicado passa a ter listener de 'error',
// que é o que impede o processo de morrer numa queda de conexão.
export function trackedDuplicate(client, { component, model, scenario }) {
  const duplicado = client.duplicate();
  const diagnostics = diagnosticoDaCorrida;
  if (!diagnostics) {
    // Sem diagnóstico de corrida (ex.: uso direto em teste), ainda assim é
    // obrigatório ter um listener — caso contrário o processo cai.
    duplicado.on('error', (err) => {
      console.warn(`[conn:${component}] erro sem diagnóstico ativo: ${err?.message ?? err}`);
    });
    return { client: duplicado, conn: null };
  }
  const conn = createConnectionHandle({ diagnostics, component, model, scenario });
  conn.attach(duplicado);
  // Registra ANTES do connect(): se o próprio connect() travar com o Redis
  // fora, o prazo da perna ainda consegue destruir este cliente.
  if (supervisorDaPerna) supervisorDaPerna.registrar(duplicado, conn, component);
  return { client: duplicado, conn };
}

// O listener de 'error' é obrigatório: sem ele o processo morre.
function bindLifecycle(client, { diagnostics, estado, component, meta }) {
  const { model, scenario } = meta;

  client.on('error', (err) => {
    estado.erros++;
    estado.ultimaMensagemErro = err?.message ?? String(err);
    const { evento } = diagnostics.record(component, 'error', { mensagem: estado.ultimaMensagemErro }, meta);
    if (estado.primeiroErroAtMs === null) estado.primeiroErroAtMs = evento.atMs;
    estado.ultimoErroAtMs = evento.atMs;

    // Um 'error' isolado não é, por si, desconexão: o node-redis pode emitir
    // erro transitório e seguir. Só 'reconnecting'/'end' mudam o estado.
    if (estado.estado === CONN.ABERTA || estado.estado === CONN.CONFIRMADA) {
      estado.estado = CONN.ERRO;
    }

    if (estado.erros <= LOG_PRIMEIROS || estado.erros % LOG_A_CADA === 0) {
      console.warn(`[conn:${component}] erro #${estado.erros} (${model}/${scenario}): ${estado.ultimaMensagemErro}`);
    }
  });

  client.on('reconnecting', () => {
    estado.desconexoes++;
    estado.estado = CONN.RECONECTANDO;
    diagnostics.record(component, 'reconnecting', {}, meta);
    console.warn(`[conn:${component}] desconectado — reconectando (desconexão #${estado.desconexoes})`);
  });

  client.on('ready', () => {
    diagnostics.record(component, 'ready', {}, meta);
    if (estado.estado === CONN.RECONECTANDO || estado.estado === CONN.ERRO) {
      // O socket voltou. Isso NÃO prova que a assinatura/consumo voltou a
      // funcionar — só evidência positiva do componente promove a CONFIRMADA.
      estado.estado = CONN.RECONECTADA_NAO_CONFIRMADA;
      estado.reconexoes++;
      console.warn(`[conn:${component}] socket reconectado (#${estado.reconexoes}) — aguardando confirmação funcional`);
    }
  });

  client.on('end', () => {
    diagnostics.record(component, 'end', { intencional: estado.encerramentoIntencional }, meta);
    estado.estado = estado.encerramentoIntencional ? CONN.ENCERRADA_INTENCIONALMENTE : CONN.DESCONECTADA;
    if (!estado.encerramentoIntencional) {
      console.warn(`[conn:${component}] conexão encerrada SEM pedido do runner`);
    }
  });
}

// Verificação ativa, de fora do assinante: quantos assinantes o Redis enxerga
// no canal. É evidência de nível de canal, não por assinante — serve para
// corroborar, nunca para afirmar que um assinante específico está íntegro.
export async function countChannelSubscribers(client, channel) {
  try {
    const resposta = await client.sendCommand(['PUBSUB', 'NUMSUB', channel]);
    const n = Array.isArray(resposta) ? Number(resposta[1]) : null;
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}
