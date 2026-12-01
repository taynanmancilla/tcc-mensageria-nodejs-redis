// Identidade de mensagem, detecção de repetição e reconciliação de contagens.
//
// Escopos de deduplicação (fixados pelas regras de contagem do experimento):
//
//   - P2P (Redis Streams): o escopo é o GRUPO DE CONSUMIDORES. O mesmo mid
//     processado por worker-1 e, mais tarde, por worker-2 do mesmo grupo é
//     processamento repetido, independentemente de qual worker o registrou.
//
//   - Pub/Sub: o escopo é o ASSINANTE INDIVIDUAL. O mesmo mid entregue a quatro
//     assinantes são quatro entregas legítimas (fan-out), nunca duplicação.
//     Só a repetição para o MESMO assinante conta como entrega repetida.
//
// Nenhum identificador de mensagem, worker ou assinante vira label de métrica:
// o Ledger mantém o detalhe em memória e o expõe no resumo da execução.

const MAX_REPEATED_SAMPLE = 20;

// Identificador de corrida: entra no mid para que o mesmo cenário executado duas
// vezes nunca reaproveite identidades. Não usa ':' — é o separador do mid.
export function buildRunId() {
  return `r${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
}

// Identidade estável por mensagem. Vai dentro do payload, de modo que sobrevive
// ao caminho de recuperação do Redis Streams: XAUTOCLAIM reatribui a entrada sem
// alterar seu conteúdo, então a mensagem reclamada carrega o mesmo mid.
export function buildMessageId(runId, emitterId, seq) {
  return `${runId}:${emitterId}:${seq}`;
}

export class Ledger {
  constructor(scope) {
    this.scope = scope;
    this.seen = new Set();
    this.events = 0;        // eventos registrados (processamentos no P2P, entregas no Pub/Sub)
    this.repeats = 0;       // eventos cujo mid já havia sido registrado neste escopo
    this.repeatedIds = [];  // amostra para auditoria, limitada
    this.missingId = 0;     // eventos sem mid (payload de corrida anterior ao campo)
  }

  // Retorna true se este mid é inédito no escopo; false se é repetição.
  record(mid) {
    this.events++;
    if (mid === undefined || mid === null || mid === '') {
      this.missingId++;
      return true;
    }
    if (this.seen.has(mid)) {
      this.repeats++;
      if (this.repeatedIds.length < MAX_REPEATED_SAMPLE) this.repeatedIds.push(mid);
      return false;
    }
    this.seen.add(mid);
    return true;
  }

  has(mid) {
    return this.seen.has(mid);
  }

  get unique() {
    return this.seen.size;
  }
}

// Balanço do P2P, no escopo do grupo de consumidores.
//
//   enviadas = IDs únicos processados + perdas medidas + não reconciliadas
//
// `processed` é a contagem histórica de recebimento (um incremento por
// processamento registrado, inclusive os recuperados via XAUTOCLAIM), cujo
// significado não muda: é dela que sai a diferença para os IDs únicos.
// `abandoned*` é diagnóstico do caminho de falha e fica FORA do balanço: uma
// mensagem entregue e abandonada antes do processamento ainda será processada
// uma vez depois da recuperação.
export function reconcileP2P({ sent, processed, unique, repeats, lost = 0, missingId = 0, abandonedDeliveries = 0, abandonedUnique = 0, repeatedIds = [], conclusiva = true }) {
  const unreconciled = sent - unique - lost;
  return {
    model: 'p2p',
    sent,
    processed,
    unique,
    repeats,
    lost,
    // Processamentos cujo payload não trazia mid (ex.: corrida anterior ao
    // campo). Fica visível aqui, mas NUNCA é somado a `lost` nem a
    // `unreconciled`: é causa possível de inconsistência, não perda.
    missingId,
    unreconciled,
    abandonedDeliveries,
    abandonedUnique,
    repeatedIds,
    // A conta fecha quando nada sobra e quando toda a diferença entre
    // processamentos e IDs únicos está explicada pelas repetições detectadas.
    // processed - unique = repeats + missingId sempre que missingId > 0, então
    // esta fórmula já exigia implicitamente missingId === 0 — comportamento
    // preservado; só passamos a nomear a causa em vez de deixá-la muda.
    consistent: unreconciled === 0 && processed - unique === repeats,
    // Uma corrida interrompida ou com operações de resultado indeterminado não
    // produz balanço fechável: o saldo é INCONCLUSIVO, não uma inconsistência.
    conclusiva,
  };
}

// Balanço do Pub/Sub, por assinante. O denominador do agregado é a oportunidade
// de entrega: publicadas × assinantes. Nunca se compara entrega agregada com
// publicadas, porque fan-out torna received > sent por construção.
export function reconcilePubSub({ published, subscribers, conclusiva = true }) {
  const perSubscriber = subscribers.map(({ name, ledger, lost = 0 }) => {
    const unreconciled = published - ledger.unique - lost;
    return {
      name,
      deliveries: ledger.events,
      unique: ledger.unique,
      repeats: ledger.repeats,
      lost,
      // Entregas sem mid a este assinante — nunca contabilizadas como perda.
      missingId: ledger.missingId,
      unreconciled,
      // Amostra de IDs repetidos DESTE assinante (nunca de outro — fan-out
      // entre assinantes diferentes não é repetição e não entra aqui).
      repeatedIds: ledger.repeatedIds,
      consistent: unreconciled === 0,
    };
  });

  return {
    model: 'pubsub',
    published,
    subscriberCount: subscribers.length,
    deliveryOpportunities: published * subscribers.length,
    totalDeliveries: perSubscriber.reduce((sum, s) => sum + s.deliveries, 0),
    totalRepeats: perSubscriber.reduce((sum, s) => sum + s.repeats, 0),
    perSubscriber,
    consistent: perSubscriber.every((s) => s.consistent),
    conclusiva,
  };
}
