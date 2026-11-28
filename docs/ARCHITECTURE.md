# Architecture — Distributed Wagering Processor

## 1. Visão geral

Este projeto implementa um **Distributed Wagering Processor**, um backend responsável por processar operações financeiras relacionadas a carteiras e apostas em um ambiente distribuído.

O principal objetivo é garantir integridade financeira mesmo diante de concorrência, reprocessamento de mensagens, falhas de infraestrutura e execução simultânea em múltiplas instâncias.

O projeto prioriza:

- Consistência e integridade financeira.
- Idempotência de operações.
- Segurança em operações concorrentes.
- Processamento assíncrono e resiliente.
- Separação de responsabilidades e isolamento do domínio.
- Testabilidade e observabilidade.

A arquitetura será desenvolvida incrementalmente, começando pela fundação técnica e pelo domínio, antes da implementação dos fluxos de processamento.

## 2. Stack tecnológica

| Tecnologia     | Responsabilidade                              |
| -------------- | --------------------------------------------- |
| Bun 1.x        | Runtime e execução de testes                  |
| TypeScript     | Linguagem principal, com strict mode          |
| NestJS         | Framework e organização da aplicação          |
| PostgreSQL 17  | Persistência relacional                       |
| MikroORM 7     | Mapeamento objeto-relacional                  |
| Docker Compose | Ambiente local de infraestrutura              |
| LocalStack     | Emulação local de serviços AWS, incluindo SQS |
| decimal.js     | Aritmética decimal para valores financeiros   |
| Bun Test       | Testes automatizados                          |

### Decisões sobre o runtime

O Bun foi escolhido como runtime e test runner do projeto.

O Jest padrão do NestJS foi removido, e os testes utilizam a API nativa do Bun Test, com imports explícitos de `bun:test`.

O TypeScript utiliza `strict` mode, mantendo verificações rigorosas de tipos e inicialização de propriedades.

## 3. Organização arquitetural

O projeto segue princípios de Domain-Driven Design (DDD), separando o domínio das tecnologias e mecanismos externos.

A estrutura planejada é:

```text
src/
├── domain/
│   ├── shared/
│   │   ├── errors/
│   │   └── value-objects/
│   ├── wallet/
│   ├── wager/
│   └── ...
│
├── application/
│   └── ...
│
├── infrastructure/
│   ├── persistence/
│   ├── messaging/
│   └── ...
│
├── health/
│
├── app.module.ts
└── main.ts

test/
├── unit/
│   └── domain/
└── ...

docs/
├── ARCHITECTURE.md
└── CHALLENGE.md
```

A estrutura será expandida conforme os módulos forem implementados.

### Domain

Contém as regras de negócio e os conceitos fundamentais do sistema.

Não deve depender de NestJS, MikroORM, PostgreSQL ou serviços externos.

### Application

Responsável por orquestrar os casos de uso, coordenando o domínio e as abstrações necessárias para executar operações.

### Infrastructure

Implementa os detalhes técnicos, como persistência, integração com mensageria e comunicação com serviços externos.

### Presentation

A camada de entrada HTTP será implementada utilizando controllers e DTOs do NestJS, mantendo as regras de negócio fora dos controllers.

## 4. Infraestrutura e persistência

### PostgreSQL

O PostgreSQL é o banco de dados principal.

A persistência será utilizada para armazenar carteiras, transações, registros financeiros e informações necessárias à idempotência e ao processamento assíncrono.

Valores monetários persistidos utilizarão `NUMERIC(19,2)`, evitando os problemas de precisão associados a tipos de ponto flutuante.

O limite positivo desse tipo é:

```text
99999999999999999.99
```

### MikroORM

O MikroORM é utilizado como camada de persistência.

A integração com NestJS é realizada por meio de `@mikro-orm/nestjs`, com configuração centralizada no `AppModule`.

As configurações de conexão são carregadas por variáveis de ambiente:

```env
DB_HOST=
DB_PORT=
DB_NAME=
DB_USER=
DB_PASSWORD=
```

O domínio não deve importar entidades ou dependências do MikroORM.

### Docker Compose

O ambiente local utiliza Docker Compose para executar:

- PostgreSQL 17 Alpine.
- LocalStack 4.12.

O LocalStack é utilizado para simular serviços AWS durante o desenvolvimento, especialmente o SQS.

A versão 4.12 foi fixada para evitar problemas de autenticação encontrados com a imagem `latest` no ambiente local.

## 5. Domínio financeiro

### Money — Value Object

O primeiro componente implementado do domínio é o Value Object `Money`.

Ele representa um valor monetário associado a uma moeda e centraliza as regras de validação, comparação e operações aritméticas.

A implementação utiliza `decimal.js`, evitando erros de precisão comuns em operações com `number` do JavaScript.

A configuração utiliza uma instância isolada criada com `Decimal.clone()`, com precisão de 40 dígitos significativos.

#### API

A criação utiliza um objeto de propriedades:

```typescript
Money.from({
  amount: '25.00',
  currency: 'BRL',
});
```

O contrato é representado por `MoneyProps`, definido dentro do domínio.

A entrada monetária utiliza strings para evitar perda de precisão antes mesmo de chegar ao Value Object.

Também existe a factory `Money.zero(currency)`, utilizada para criar um valor monetário igual a zero na moeda informada.

#### Validações

O `Money` implementa as seguintes regras:

- `amount` deve ser uma string.
- Valores negativos não são permitidos na criação pública.
- São aceitos valores inteiros ou com até duas casas decimais.
- Notação científica não é permitida.
- Espaços e formatos monetários inválidos são rejeitados.
- A moeda deve conter exatamente três letras maiúsculas.
- O tamanho máximo da entrada monetária é de 64 caracteres.
- O valor não pode ultrapassar o limite de `NUMERIC(19,2)`.
- Zeros à esquerda são normalizados.
- Resultados iguais a zero são normalizados internamente, evitando a representação de zero negativo.

A representação serializada utiliza sempre duas casas decimais:

```json
{
  "amount": "25.00",
  "currency": "BRL"
}
```

#### Operações

O Value Object disponibiliza:

- `add()`
- `subtract()`
- `negate()`
- `equals()`
- `isLessThan()`
- `isZero()`
- `isPositive()`
- `isNegative()`
- `toString()`
- `toJSON()`

As operações retornam novas instâncias, preservando a imutabilidade do Value Object.

A comparação e as operações aritméticas entre moedas diferentes são tratadas como erros de domínio por meio de `CurrencyMismatchError`.

Valores negativos podem existir como resultados intermediários de operações aritméticas, mas não podem ser criados diretamente pela API pública de construção do `Money`.

O controle para impedir que uma carteira fique com saldo negativo é responsabilidade do domínio da carteira.

#### Encapsulamento e invariantes

O construtor da classe é privado, impedindo instanciação direta.

A criação pública ocorre por `Money.from()`, que valida as propriedades recebidas.

A factory interna `create()` também é privada e centraliza a verificação de overflow, garantindo que os resultados das operações aritméticas respeitem o limite financeiro definido.

O Value Object mantém o valor decimal encapsulado e expõe sua representação serializada por `toJSON()`.

#### Precisão e limites

O uso de `decimal.js` garante aritmética decimal adequada para valores financeiros.

A precisão interna de 40 dígitos não substitui a validação do limite de persistência. Os resultados também devem respeitar o intervalo suportado por `NUMERIC(19,2)`.

Valores que ultrapassarem esse limite, tanto positivos quanto negativos, devem gerar `MoneyOverflowError`.

### Wallet — Aggregate Root

A `Wallet` é o Aggregate Root responsável pelo saldo e pelas operações financeiras de uma carteira.

Sua implementação mantém o saldo encapsulado e centraliza as regras necessárias para preservar a integridade das movimentações.

#### Criação e recuperação

A abertura de uma carteira ocorre por meio de `Wallet.open()`, recebendo propriedades definidas por `OpenWalletProps`.

A abertura contempla:

- Identificação da carteira e do jogador.
- Saldo inicial igual a zero ou positivo.
- Validação dos identificadores e da data de criação.
- Criação de uma entrada de ledger de abertura quando o saldo inicial é positivo.
- Inicialização da versão da carteira.

Uma carteira aberta com saldo zero não gera uma movimentação financeira de abertura.

A recuperação de estado persistido é realizada por `Wallet.rehydrate()`, utilizando `WalletProps`.

A recuperação não reaplica as regras de criação, pois representa a reconstrução de um estado previamente persistido.

#### Propriedades

A carteira disponibiliza as seguintes propriedades de leitura:

- `id`
- `playerId`
- `balance`
- `currency`
- `version`
- `createdAt`
- `updatedAt`

A moeda é derivada do saldo atual, evitando manter estado duplicado.

As datas são expostas por cópias, impedindo que alterações externas modifiquem o estado interno da carteira.

#### Operações financeiras

A API disponibiliza:

- `credit()`
- `debit()`

As movimentações seguem as seguintes regras:

- O valor movimentado deve ser positivo.
- A moeda da movimentação deve corresponder à moeda da carteira.
- O débito não pode resultar em saldo negativo.
- Os identificadores da transação e da entrada do ledger devem ser válidos.
- A data da movimentação deve ser válida.
- Uma movimentação válida atualiza o saldo, a versão e a data de modificação.
- Uma movimentação inválida não deve modificar o estado da carteira.

A operação de movimentação cria uma `WalletLedgerEntry` correspondente, preservando a relação entre a alteração de saldo e seu registro financeiro.

#### Integridade e concorrência

As invariantes financeiras são verificadas dentro do domínio.

No processamento de apostas, a camada de persistência protege alterações concorrentes entre instâncias com lock pessimista (`SELECT ... FOR UPDATE`) na linha da wallet, dentro da transação PostgreSQL. Os detalhes estão documentados na etapa A1 abaixo.

### WalletLedgerEntry — Registro financeiro

`WalletLedgerEntry` representa uma movimentação financeira associada a uma carteira.

O ledger funciona como trilha de auditoria das operações, permitindo reconstruir e verificar as alterações de saldo.

#### Dados registrados

Cada entrada contém:

- Identificador da entrada.
- Identificador da carteira.
- Identificador da transação associada.
- Direção da movimentação (`CREDIT` ou `DEBIT`).
- Valor movimentado.
- Saldo anterior.
- Saldo posterior.
- Data de criação.

#### Validações

A criação por `WalletLedgerEntry.create()` verifica:

- Identificadores não vazios.
- Direção válida.
- Data válida.
- Valor movimentado positivo.
- Compatibilidade entre as moedas.
- Saldos anterior e posterior não negativos.
- Consistência aritmética entre a movimentação e os saldos.

A verificação aritmética considera a direção:

- `CREDIT`: saldo posterior deve ser igual ao saldo anterior somado ao valor movimentado.
- `DEBIT`: saldo posterior deve ser igual ao saldo anterior subtraído do valor movimentado.

#### Recuperação e integridade

A recuperação de entradas persistidas ocorre por `WalletLedgerEntry.rehydrate()`.

Assim como na recuperação da carteira, esse método não reaplica as validações de criação.

O método `isBalanced()` permite verificar a integridade do registro recuperado, considerando direção, moedas, valor, saldos e consistência aritmética.

Registros inconsistentes podem ser reconstruídos para posterior identificação, sem que a recuperação seja confundida com uma validação de integridade.

#### Proteção no PostgreSQL

O ledger é append-only para operações SQL comuns: triggers rejeitam `UPDATE`, `DELETE` e `TRUNCATE`, inclusive quando executados pelo usuário atualmente configurado em `DB_USER`; `INSERT` permanece permitido. A migration também revoga esses privilégios de `PUBLIC` e do papel indicado por `DB_USER`. Privilégios herdados de outros papéis precisam ser revisados pelo administrador; a trigger continua sendo a proteção contra DML concedido por outras vias.

No Compose atual, `DB_USER` e `POSTGRES_USER` identificam `wagering`, proprietário das tabelas e superusuário. Portanto, a revogação não elimina seus privilégios efetivos: a proteção contra comandos comuns foi testada sob esse próprio papel, mas ele pode desabilitar as triggers ou alterar o schema. Os testes também exercitam um papel temporário não proprietário e não superusuário, primeiro sem privilégios de alteração e depois com `UPDATE`/`DELETE` concedidos para verificar a trigger independentemente das permissões. Para produção, deve-se separar os papéis administrativo e de runtime, garantir que o runtime não seja proprietário nem superusuário e não herde privilégios de alteração; a configuração atual não automatiza essa separação.

As seis colunas monetárias persistidas (`wallets.balance`, `wager_transactions.amount`, `wager_transactions.result_balance_amount` e os três valores de `wallet_ledger_entries`) têm checks explícitos contra `NaN`, `Infinity` e `-Infinity`. A precisão `numeric(19,2)`, nulidade e constraints anteriores permanecem inalteradas; nessa precisão, o PostgreSQL também rejeita infinitos por overflow antes de avaliar o check. Antes de instalar as constraints, a migration bloqueia escritas nas tabelas e falha explicitamente se encontrar dados não finitos, sem alterá-los. A migration deve receber em `DB_USER` o papel efetivo da aplicação e ser executada com autoridade suficiente para alterar as tabelas e revogar seus privilégios.

Manutenção excepcional deve ser executada por administrador privilegiado, com autorização, auditoria, backup e procedimento de restauração da proteção. O rollback da migration remove apenas suas triggers, função e checks; ele **não restaura grants anteriores**, pois não há como reconstruí-los com segurança: o administrador deve revisar e conceder explicitamente os privilégios necessários. Um proprietário ou superusuário pode remover ou desabilitar essas proteções; elas não tornam o ledger inviolável contra administradores. Nos testes de integração, a limpeza de fixtures desabilita temporariamente apenas a trigger de linhas dentro de uma transação no banco de teste dedicado e volta a habilitá-la antes do commit; um rollback também desfaz a desativação.

## 6. Erros de domínio

Os erros específicos do domínio herdam de `DomainError`.

Estrutura atual:

```text
domain/shared/errors/
├── domain.error.ts
├── invalid-money.error.ts
├── currency-mismatch.error.ts
├── money-overflow.error.ts
├── invalid-wallet.error.ts
└── insufficient-funds.error.ts
```

`InvalidTransactionStateError` fica junto ao agregado em `domain/wager-transaction/`.

Cada erro possui um código identificador estável:

| Erro                           | Código                      |
| ------------------------------ | --------------------------- |
| `InvalidMoneyError`            | `INVALID_MONEY`             |
| `CurrencyMismatchError`        | `CURRENCY_MISMATCH`         |
| `MoneyOverflowError`           | `MONEY_OVERFLOW`            |
| `InvalidWalletError`           | `INVALID_WALLET`            |
| `InsufficientFundsError`       | `INSUFFICIENT_FUNDS`        |
| `InvalidTransactionStateError` | `INVALID_TRANSACTION_STATE` |

A hierarquia permite identificar erros de negócio sem acoplar o domínio a exceções HTTP ou mecanismos específicos do NestJS.

O tratamento e o mapeamento desses erros para respostas HTTP ou falhas de processamento serão responsabilidade das camadas externas.

## 7. Integridade financeira e processamento distribuído

Esta seção registra os componentes já implementados e as garantias previstas para as próximas etapas.

### WagerTransaction

`WagerTransaction` representa uma operação de aposta e seu ciclo de vida. A criação externa nasce em `PENDING`; operações `OPENING` só podem ser criadas pela factory interna `createOpening()`.

As transições permitidas são `PENDING → PENDING_REFERENCE`, `PENDING → PROCESSED | REJECTED | FAILED` e `PENDING_REFERENCE → PROCESSED | REJECTED | FAILED`. Os três últimos estados são terminais; tentar alterá-los lança `InvalidTransactionStateError`.

`REFUND` e `ROLLBACK` exigem referência externa e registram a referência interna ao serem processadas. `WIN` pode referenciar uma aposta e registra essa relação quando válida. `ledgerDirectionFor()` define a direção financeira conforme o tipo e a transação referenciada; `LOSS` não altera saldo. O agregado também guarda o snapshot imutável do saldo resultante usado para responder replays idempotentes.

### OpenWalletUseCase

O caso de uso valida o `playerId` como UUID e cria o `Money` antes de iniciar uma transação. Dentro de `TransactionManager.runInTransaction()`, verifica se já existe uma carteira para o jogador e a moeda e persiste a nova carteira.

Saldo inicial zero gera somente a carteira. Saldo inicial positivo também gera uma transação interna `OPENING`, marcada como `PROCESSED`, e uma entrada `CREDIT` no ledger. As três gravações participam da mesma transação PostgreSQL, implementada por `EntityManager.transactional()` do MikroORM. O caso de uso faz flush da carteira antes da transação e da transação antes do ledger para respeitar as foreign keys; depois do ledger, faz flush antes de persistir eventos Outbox. Esses flushes não confirmam a transação. Falhas são propagadas para provocar rollback.

A unicidade de `(playerId, currency)` também é garantida pelo índice único `uq_wallets_player_currency`, protegendo contra criações concorrentes em instâncias diferentes. O `OpenWalletModule` conecta o caso de uso aos repositórios e ao transaction manager e é importado pelo `AppModule`.

### API HTTP e reconciliação

- `POST /wallets` cria a carteira e retorna `201` com `id`, `playerId`, `balance` e `version`. Duplicidade por jogador e moeda retorna `409`, inclusive em disputas concorrentes.
- `GET /wallets/:walletId` retorna os mesmos campos; `GET /wallets/:walletId/ledger?cursor=...&limit=50` retorna `{ items, nextCursor }`. O limite padrão é 50 e o permitido é de 1 a 100. As entradas são ordenadas por `created_at` e `id` ascendentes; o cursor opaco preserva os microssegundos do PostgreSQL, inclui a carteira e não é um mecanismo de autorização. `nextCursor` é `null` na última página.
- `POST /wagering/transactions` exige exatamente um header `Idempotency-Key` não vazio, de até 255 caracteres. O header é a fonte da chave mesmo que o corpo contenha `idempotencyKey`. O endpoint usa o mesmo caso de uso do consumer SQS e retorna `transactionId`, `status`, `balance`, `idempotentReplay` e, quando aplicável, `failureCode`: `200` para processamento/replay concluído, `202` para pendência e `422` para rejeição de negócio. Conflitos de idempotência ou identidade externa retornam `409`.
- `GET /wagering/transactions/:transactionId` e `GET /providers/:providerId/wagering/transactions/:externalTransactionId` retornam a transação e seu snapshot; a segunda consulta usa ambos os identificadores e retorna `404` quando não há correspondência no provider.
- `POST /wallets/:walletId/reconciliation` retorna `200` com `walletId`, `storedBalance`, `calculatedBalance`, `difference`, `consistent` e `checkedEntries`. A diferença é saldo armazenado menos saldo reconstruído.

Na entrada HTTP, os valores monetários devem ser strings decimais não negativas com exatamente duas casas; as moedas aceitas são os códigos ISO-4217 suportados por `Intl.supportedValuesOf('currency')` no runtime. O domínio continua usando `Money` e as regras existentes.

IDs, limites, cursores e contratos inválidos retornam `400`; recursos ausentes retornam `404`; erros de conexão, deadlock ou timeout de lock reconhecidos retornam `503`. Outros erros inesperados retornam `500` genérico. Respostas de erro usam `{ code, message }` sem stack ou detalhes internos do banco; códigos de domínio existentes são preservados.

A reconciliação bloqueia a linha da wallet durante a leitura da carteira e do ledger na mesma transação, evitando comparar snapshots de operações concorrentes diferentes. Ela soma créditos e débitos com decimal exato, não altera registros e registra o evento JSON `wallet.reconciliation.divergence` e incrementa o contador de divergências quando há diferença.

### Execução, health e métricas

Os comandos `start`, `start:dev`, `start:debug` e `start:prod` executam `migration:up` antes de iniciar o servidor. A migration usa `DB_NAME` e `DB_USER` da aplicação, não o banco `INTEGRATION_DB_NAME`. A configuração de exemplo habilita o consumer SQS, o publisher Outbox e o worker de referências pendentes. Variáveis e instruções estão no README; migrations em múltiplas instâncias devem ser coordenadas.

`GET /health/live` verifica apenas o processo. `GET /health/ready` consulta PostgreSQL e os atributos da fila de entrada SQS, com timeout; retorna `503` se uma das dependências não estiver acessível. Não verifica saúde de workers ou backlog, que não devem tornar a API indisponível por falhas transitórias.

`GET /metrics` expõe JSON com contadores locais por processo de transições de status, duplicatas, retries, conflitos de lock/serialização, divergências e latência acumulada/quantidade. Replays não incrementam o contador de transição; uma pendência posteriormente resolvida conta ambas as transições. Esses contadores não são persistentes nem agregados entre instâncias e podem perder eventos em falhas entre commit e instrumentação. O lag da Outbox consulta a idade da mensagem não publicada mais antiga; a profundidade da DLQ é uma estimativa SQS de mensagens visíveis, invisíveis e atrasadas. A leitura dos gauges falha com `503` quando seus serviços não estão disponíveis.

### Processamento síncrono e idempotência — A1

O caso de uso processa apostas de forma síncrona e sem dependência de HTTP ou mensageria. Valida a entrada, proíbe `OPENING` externo, cria o agregado e calcula um SHA-256 sobre JSON com chaves em ordem fixa. O hash inclui todos os campos de negócio e valores `Money` normalizados, mas exclui a chave de idempotência.

`ProcessWagerTransactionModule` registra o caso de uso com os repositórios e o transaction manager da persistência MikroORM e é importado pelo `AppModule`.

Dentro de uma única transação PostgreSQL, o caso de uso consulta duplicidades por `(providerId, idempotencyKey)` e `(providerId, externalTransactionId)`, bloqueia a wallet com `PESSIMISTIC_WRITE` e repete as consultas após obter o lock. O lock por `walletId` serializa operações da mesma carteira sem bloquear carteiras distintas. As constraints únicas existentes continuam sendo a proteção final para solicitações concorrentes com identidade igual em wallets diferentes.

Uma chave reutilizada com payload diferente gera `IDEMPOTENCY_CONFLICT`; um `externalTransactionId` com payload diferente gera `EXTERNAL_TRANSACTION_CONFLICT`. Se uma constraint única vencer uma corrida, a transação perdedora é revertida antes de iniciar uma nova transação de leitura. Nunca se consulta dentro de uma transação PostgreSQL que já foi abortada. Replays devolvem o status e o snapshot do saldo persistidos originalmente, não o saldo atual da wallet.

`wager_idempotency_keys` reserva, por `(provider_id, idempotency_key)`, tanto a chave original quanto chaves alternativas aceitas como replay. Uma FK composta impede associar uma chave ao provider errado. A coluna original e sua constraint permanecem por compatibilidade, mas um trigger insere sua chave na tabela unificada na mesma transação de toda nova `wager_transactions`, inclusive `OPENING`; outra trigger impede trocar o provider ou a chave original. O replay bloqueia wallet e transação, confere o hash e reserva a chave na mesma transação; uma colisão é revalidada depois da arbitragem pela unique do PostgreSQL. O replay não cria ledger, contexto, job ou evento. Na integração SQS, a reserva confirma junto à Inbox e o ACK só ocorre após o commit externo.

A migration faz backfill exclusivamente das chaves originais existentes, detecta duplicatas explicitamente e não inventa aliases históricos. A reversão é recusada se houver aliases adicionais, para não perder reservas aceitas. A Inbox pode conter evidências históricas, mas `processed` isoladamente não comprova o vínculo financeiro; aliases anteriores não reconstruídos continuam uma limitação. Para implantação, parar ou atualizar todos os consumidores antigos antes de aceitar replays com aliases: embora o trigger proteja novas chaves originais até em escritores antigos, versões antigas não reservam chaves alternativas em replays. Chaves são retidas enquanto a transação existir; remoção administrativa das reservas exige controle de privilégios e não é realizada pela aplicação.

O fluxo aplica estas regras:

- `BET` debita e é rejeitada com `INSUFFICIENT_FUNDS` quando não há saldo.
- `WIN` credita e pode referenciar uma `BET` processada. Sem referência, é processada normalmente; com referência informada ainda ausente, fica pendente sem crédito ou ledger.
- `LOSS` é registrado como processado sem ledger, alteração de saldo ou incremento da versão.
- `REFUND` credita uma `BET` processada; `ROLLBACK` inverte `BET`, `WIN` ou `REFUND`. Ambos exigem valor igual ao da referência. Uma `BET` aceita no máximo uma reversão direta processada entre `REFUND` e `ROLLBACK`; um `ROLLBACK` que referencia o próprio `REFUND` continua permitido. O lock pessimista da wallet serializa as operações e um índice único parcial no PostgreSQL reforça a exclusividade.
- Referências são resolvidas exclusivamente por `(providerId, externalTransactionId)`: um ID igual de outro provider não prova incompatibilidade. Ausência de referência informada persiste `PENDING_REFERENCE`; uma referência encontrada, mas inválida, é registrada como `REJECTED`.
- Divergência de jogador/moeda da wallet, referência inválida, overflow e insuficiência em `ROLLBACK` são rejeições auditáveis com códigos estáveis.

O snapshot `resultBalanceAmount`/`resultBalanceCurrency` já existente no schema armazena o saldo observado após a operação (ou o saldo inalterado em rejeições e pendências). Wallet, transação e ledger são gravados atomicamente. Um flush intermediário insere a transação antes do ledger para respeitar a foreign key, sem confirmar a transação SQL.

Os códigos de rejeição definidos em `WagerTransactionFailureCode` incluem `INSUFFICIENT_FUNDS`, `ROLLBACK_INSUFFICIENT_FUNDS`, `MONEY_OVERFLOW`, `WALLET_PLAYER_MISMATCH`, `CURRENCY_MISMATCH`, `INVALID_REFERENCE`, `REFERENCE_NOT_PROCESSED`, `REFERENCE_NOT_FOUND_TIMEOUT`, `REFERENCE_CONTEXT_MISMATCH`, `REFERENCE_AMOUNT_MISMATCH` e `REFERENCE_ALREADY_REVERSED`.

**Fora do escopo de A1:** endpoints HTTP, Inbox/Outbox, SQS, retries/worker de `PENDING_REFERENCE`, observabilidade e política de DLQ. Uma repetição idempotente de uma operação ainda pendente retorna o estado pendente, sem iniciar a retomada.

### Retomada financeira de referência pendente

`resumePendingReference(transactionId)` é uma entrada interna, distinta de `execute()`: não cria uma identidade financeira, não recalcula o hash e não altera as regras de replay. Em uma transação PostgreSQL, consulta a wallet associada, bloqueia primeiro a wallet e depois a transação, relê seu estado e reaplica as mesmas validações e regras financeiras. Uma segunda retomada encontra o estado terminal sem duplicar ledger ou eventos. A referência ainda ausente retorna `still_missing`, sem outro evento de pendência; uma referência encontrada que não esteja processada é rejeitada com `REFERENCE_NOT_PROCESSED`, inclusive se estiver pendente. Não há cadeias de pendências.

Um `WIN` com referência ausente utiliza o mesmo worker e as mesmas garantias transacionais de uma reversão pendente. Após encontrar uma `BET` válida, credita uma única vez e remove o job junto ao ledger e à Outbox; após o TTL, se ainda ausente, registra `REFERENCE_NOT_FOUND_TIMEOUT` sem crédito. O snapshot terminal reflete a wallet no momento da conclusão. Um `ROLLBACK` que encontre um `WIN` ainda pendente é rejeitado com `REFERENCE_NOT_PROCESSED`, sem formar uma cadeia; rejeições terminais antigas não são reabertas. Na disputa pelo lock da wallet, se o worker vencer após o TTL e a referência ainda não estiver visível, a rejeição permanece terminal mesmo que a `BET` chegue depois.

Na implantação, atualize ou interrompa todos os workers antigos antes de permitir que consumidores criem pendências de `WIN`: versões antigas não reconhecem esse tipo na retomada e podem bloquear o job.

O agregado substitui o snapshot inicial apenas como parte indivisível da transição pendente para `PROCESSED` ou `REJECTED`; resultados terminais permanecem imutáveis. A wallet, a transação, o ledger e os eventos terminais Outbox compartilham a transação SQL; falhas propagam para rollback. O contexto de evento original é salvo na tabela `wager_pending_reference_contexts` junto à criação da pendência e reutilizado exatamente, inclusive quando não há `causationId`. Antes da retomada, o evento histórico único é comparado ao contexto e à transação persistida, incluindo identidade, referência, valores monetários e snapshot canônicos. Se estiver ausente ou inconsistente, a retomada falha sem efeito financeiro e o worker bloqueia o job para reparação operacional. A migration recupera contextos de pendências antigas apenas quando existe exatamente um evento original de pendência na Outbox; não inventa correlação.

Como a data de criação financeira ainda usa o relógio da aplicação, uma instância com relógio atrasado pode falhar na validação de `processedAt` e precisará ser corrigida antes de nova tentativa.

### Worker de recuperação de referência pendente

A criação de uma pendência grava seu contexto, evento Outbox e job na mesma transação. A migration de jobs faz backfill das pendências existentes: quando não há contexto original recuperável, o job nasce `BLOCKED`, sem inventar correlação ou rejeitar a operação financeira.

O worker é desabilitado por padrão e depende apenas do PostgreSQL. Ele usa lotes limitados e ciclos sem sobreposição. Na seleção usa `FOR UPDATE OF wallet SKIP LOCKED` e depois bloqueia transação e job, nessa ordem. O claim `RUNNING`, com `job_id`, `revision` e `lease_until`, é confirmado em transação curta; a execução usa outra transação e novamente bloqueia wallet → transação → job, verificando o fencing. Não há chamadas externas sob esses locks.

No shutdown, o scheduler cancela o próximo ciclo, impede novos claims e aguarda o trabalho ativo. Se o prazo configurado expirar ou a espera falhar, encerra o processo com código 1 para impedir que o Nest feche dependências sob uma operação em andamento. Um commit enviado antes do encerramento pode ter resultado incerto; a revisão e o estado persistidos resolvem a próxima tentativa.

Na retomada, o `TransactionManager` usa propagação `REQUIRED` para participar da transação externa. Wallet, ledger, snapshot, Outbox e remoção do job terminal confirmam ou revertem juntos. A referência é consultada antes da expiração: se encontrada, aplicam-se as regras financeiras usuais; se ausente após 24 horas, a transação é rejeitada com `REFERENCE_NOT_FOUND_TIMEOUT` e evento Outbox. Antes disso, a ausência apenas reagenda o job.

Ausência e falhas técnicas têm contadores separados; cada uma usa backoff exponencial configurável, por padrão de 1 segundo até 5 minutos. Uma tentativa concluída normalmente zera o contador de falhas técnicas, inclusive quando a referência continua ausente. Um claim vencido sem resultado é contabilizado uma vez como falha técnica. Após oito falhas consecutivas, ou ao constatar contexto ausente ou outro erro de domínio inesperado, o job fica `BLOCKED` e deixa de consumir ciclos. Datas operacionais usam `clock_timestamp()` do PostgreSQL.

Para reparar um contexto ausente, o operador deve recuperar o contexto original verificável e então executar `bun run scripts/unblock-pending-reference.ts <transaction-id>`. O desbloqueio é explícito, exige o contexto e reinicia o TTL de 24 horas; não substitui nem inventa valores. O comando utiliza a conexão PostgreSQL configurada em `.env`. Se o banco estiver indisponível, não é possível registrar contadores ou bloqueios até sua recuperação; a lease preservada permite retomar a contagem posteriormente. O timeout de transação usa `transaction_timeout`, disponível no PostgreSQL 17 ou superior.

O Consumer confirma a Inbox e dá ACK após o commit da pendência durável; a retomada continua independente da Inbox e do SQS. O worker precisa estar habilitado para resolver jobs automaticamente, e jobs `BLOCKED` exigem intervenção operacional.

### Inbox e Outbox

#### Persistência — A2.1

Os modelos `InboxMessage` e `OutboxMessage` e seus repositórios são independentes do MikroORM e do provedor de mensageria. As entidades PostgreSQL e os repositórios MikroORM ficam na infraestrutura; `MikroOrmPersistenceModule` registra as portas e ambas as implementações usam o `EntityManager` do contexto Nest.

- **Inbox:** a identidade persistida é única por `(consumerName, messageId)`. Cada registro mantém o hash SHA-256 em hexadecimal minúsculo, o payload original em JSONB, o recebimento e, quando aplicável, o processamento. Ao encontrar a identidade existente, o consumidor precisa comparar o hash: payload diferente é conflito, não replay válido. A constraint única também resolve corridas entre instâncias.
- **Outbox:** `eventId` é único; tipo/versão, aggregate, payload JSONB, correlation/causation, datas, tentativas, próxima tentativa, publicação, lease e último erro são persistidos. Checks protegem versão, tentativas, formato do payload e consistência do lease. Um índice parcial cobre mensagens não publicadas para consulta por vencimento.
- `OutboxRepository.save` é somente inserção: IDs existentes falham pela constraint, sem sobrescrever lease ou estado de publicação. Alterações em mensagens reivindicadas usam exclusivamente transições condicionais pelo token atual.
- `findDueUnpublished` permanece disponível como consulta, mas não reivindica linhas nem atribui lease. Publishers concorrentes devem usar o claim transacional, que seleciona mensagens vencidas com `FOR UPDATE SKIP LOCKED` e persiste leases UUID antes de retornar.
- Valores monetários em payloads de integração devem usar `MoneyProps` (`amount` decimal como string e `currency`), nunca `number`.
- As gravações dos repositórios participam da mesma transação PostgreSQL quando chamadas pelo mesmo `EntityManager` dentro de `TransactionManager.runInTransaction()`. A2.1 fornece essa persistência compartilhada, mas ainda não altera o caso de uso financeiro A1 nem grava eventos financeiros.

O escopo de A2.1 não incluía publisher, polling, worker, consumer SQS, retries automáticos, DLQ ou claim concorrente; o claim concorrente e as transições de lease/retry foram adicionados em A2.3.1. A publicação externa continua fora do escopo atual e só deve ocorrer após a reivindicação persistida, fora da transação do claim.

#### Eventos financeiros e Transactional Outbox — A2.2

Os eventos de integração são classes versionadas que estendem `IntegrationEvent`. Cada classe define seu `eventType` e `version`, serializa `occurredAt` como ISO-8601 e mantém valores monetários em `MoneyProps`, com `amount` decimal como string. O envelope completo é armazenado no payload JSONB; `eventType`, versão, aggregate, correlation e causation da linha Outbox correspondem aos metadados do envelope.

`ProcessWagerTransactionUseCase` e `OpenWalletUseCase` persistem a Outbox pela porta `OutboxRepository` dentro do mesmo `TransactionManager.runInTransaction()` das gravações financeiras. Não há transação adicional nem publicação externa. Uma falha ao salvar qualquer evento propaga e reverte wallet, transação, ledger e Outbox em conjunto.

Todos os caminhos descarregam (`flush`) as gravações financeiras antes da primeira tentativa de persistência Outbox. Assim, conflitos de unicidade financeiros — incluindo os da `WagerTransaction` em `LOSS`, pendências e rejeições sem ledger — são detectados enquanto a recuperação de idempotência A1 ainda pode ocorrer. O caminho com ledger faz flush após salvar o lançamento; `flush` não confirma a transação SQL. Depois de iniciada a persistência Outbox, suas falhas propagam para rollback, sem serem tratadas como replay financeiro.

| Resultado persistido                                  | Eventos                                              |
| ----------------------------------------------------- | ---------------------------------------------------- |
| `BET`, `WIN`, `REFUND` ou `ROLLBACK` processado       | `WagerTransactionProcessed` e `WalletBalanceChanged` |
| `LOSS` processada                                     | `WagerTransactionProcessed`                          |
| Rejeição de regra de negócio persistida               | `WagerTransactionRejected`                           |
| Referência obrigatória ainda ausente                  | `WagerTransactionPendingReference`                   |
| `OPENING` positiva com transação e ledger persistidos | `WagerTransactionProcessed` e `WalletBalanceChanged` |
| `OPENING` com saldo zero                              | Nenhum evento; não há transação ou lançamento        |

`WalletBalanceChanged` usa direção e valores do lançamento efetivamente criado no ledger; não infere a direção a partir do tipo da operação. Replays idempotentes retornam a transação existente sem criar novos eventos. Falhas de validação anteriores à persistência também não produzem eventos.

`EventContext` é recebido pelos casos de uso quando o chamador possui contexto de requisição; se omitido, `createEventContext` gera um `correlationId` UUID no limite do caso de uso. Adaptadores futuros devem encaminhar o correlation ID de entrada quando existente e podem fornecer o identificador da mensagem/ comando como `causationId`. Nenhum dos dois campos é derivado de `idempotencyKey` ou de referência financeira.

Os eventos não publicam diretamente no SQS. A entrega e o claim concorrente continuam fora desta etapa.

#### Claim, lease e retry da Outbox — A2.3.1

`MikroOrmOutboxRepository.claimDue` reivindica mensagens vencidas e não publicadas em uma transação PostgreSQL curta. O `clock_timestamp()` do banco determina tanto a elegibilidade quanto o início do lease, evitando decisões dependentes do relógio das instâncias. O lock `FOR UPDATE SKIP LOCKED` evita que instâncias concorrentes selecionem as mesmas linhas; cada mensagem recebe um token UUID próprio e um prazo de lease antes do commit. A publicação externa deve acontecer somente depois que esse método retornar, portanto fora da transação do claim.

As transições de domínio para claim, publicação e retry são explícitas. As operações de publicação e falha só persistem quando o `leaseToken` ainda corresponde à reivindicação atual, usando atualização condicional no banco para impedir que um publisher obsoleto sobrescreva o dono atual. Uma lease expirada torna a mensagem reivindicável novamente; mensagens publicadas permanecem excluídas do claim.

Falhas incrementam `attempts`, armazenam `last_error`, liberam o lease e calculam `next_attempt_at` com backoff exponencial iniciado em 1 segundo e limitado pelo máximo informado na operação. O contador satura em `2_147_483_647`, limite do tipo PostgreSQL `integer`, sem interromper os retries; `last_error` é truncado com segurança a 4.096 code points. Não há limite de tentativas nesta etapa. O estado, índice e constraints de lease existentes são suficientes; nenhuma migration é necessária. Esta etapa não inclui SQS, worker, polling ou scheduler.

#### Publisher de eventos — A2.3.2

A aplicação define a porta `IntegrationEventPublisher`, cujo método recebe a mensagem persistida `OutboxMessage`. A infraestrutura registra `SqsIntegrationEventPublisher` no token da porta e envia `message.payload` diretamente como JSON. O adapter não reconstrói o envelope nem altera a mensagem: o corpo mantém `eventId`, `eventType`, `aggregateId`, `correlationId`, `causationId` quando presente, `occurredAt`, `version` e `data`.

O adapter usa AWS SDK for JavaScript v3 (`@aws-sdk/client-sqs`) e configura cada envio com `SQS_EVENTS_QUEUE_URL`, `MessageGroupId = aggregateId` e `MessageDeduplicationId = eventId`. A fila `wager-events.fifo` é a saída da Outbox; `wager-transactions.fifo` é a fila de entrada de solicitações e não é usada por este publisher. O Docker Compose mantém um único LocalStack e provisiona a fila de saída como FIFO por um script de inicialização.

`AWS_REGION` configura a região do SDK; se omitida, o módulo usa `AWS_DEFAULT_REGION` e, na ausência de ambas, deixa o mecanismo padrão do SDK resolver a região. `SQS_ENDPOINT_URL` é opcional e deve ser definido para o endpoint LocalStack; sem ele, o SDK usa o endpoint AWS padrão. Credenciais não são configuradas no código: o SDK usa sua cadeia padrão, incluindo variáveis de ambiente, profile ou role. Os valores `test` do `.env.example` são somente credenciais locais do LocalStack e devem ser omitidos ao usar AWS.

A URL da fila é validada quando `publish()` é chamado, não na inicialização do NestJS. Assim, ausência de configuração não impede a aplicação de iniciar sem um worker; a tentativa de publicação falha com mensagem clara. O adapter só considera sucesso quando `SendMessageCommand` termina com resposta bem-sucedida e propaga erros do SDK. Ele não reivindica a Outbox, não confirma publicação no banco e não incrementa tentativas nem agenda retries; isso cabe ao worker da A2.3.3.

O envio usa FIFO e seus IDs de grupo/deduplicação, mas a janela de deduplicação do broker não é uma garantia permanente de idempotência. A entrega continua sendo at-least-once e o consumidor deverá deduplicar com Inbox persistente. Também não se promete preservar a ordem causal original entre eventos concorrentes publicados por publishers diferentes.

#### Worker e processamento em lote — A2.3.3

`OutboxPublisherWorker.runOnce()` executa um ciclo invocável de forma independente do timer. Ele chama `claimDue` com tamanho do lote e duração do lease configurados; o claim confirma sua transação curta antes de retornar. Só então o worker envia cada mensagem ao `IntegrationEventPublisher`, sequencialmente, sem manter transação PostgreSQL aberta durante a chamada ao SQS.

Após confirmação do SQS, o worker chama `markPublished` com o ID e o token exato do claim. Um retorno `false` é registrado como lease obsoleto e não há tentativa de atualizar a mensagem por `save`. Falhas de publicação chamam `scheduleRetry` com o mesmo token, horário do relógio injetado e o teto de backoff configurado; não há retry imediato. Falhas ao confirmar ou agendar retry são registradas e não interrompem as demais mensagens do lote. Erros de claim são logados e propagados por `runOnce`.

O lote é sequencial para limitar concorrência. O timeout de cada envio SQS é aplicado por `AbortSignal` na chamada do SDK; ao exceder o prazo, o handler HTTP do SDK aborta a requisição e o adapter lança `SqsPublishTimeoutError`, que segue o fluxo normal de `scheduleRetry`. O cliente SQS faz uma única tentativa por chamada para que o deadline seja previsível; retentativas são persistidas e agendadas pela Outbox. A duração do lease é validada para exceder `batchSize × (publishTimeout + margem por mensagem) + margem por claim`, cobrindo cada publicação, sua confirmação/retry no banco e uma margem final. Com os defaults, o orçamento é `10 × (10s + 5s) + 5s = 155s` e o lease é 180s. Essa margem é um orçamento operacional para latência e operações PostgreSQL; o lease não é renovado. Chamadas concorrentes a `runOnce` na mesma instância compartilham o ciclo ativo. Entre instâncias, `FOR UPDATE SKIP LOCKED` e as atualizações condicionais pelo lease token continuam sendo a proteção, sem promessa de ordenação global ou por aggregate.

A publicação é at-least-once. Se o SQS aceitar a mensagem e o processo cair antes de `markPublished`, o lease expirará e outra execução poderá publicá-la novamente. Uma lease que expire durante uma chamada também pode permitir duplicata; o token obsoleto impede que a execução antiga confirme ou agende retry sobre o estado do novo proprietário.

O agendador usa um timeout nativo de uma única execução, sem dependência adicional. Quando habilitado, o primeiro ciclo começa após o intervalo configurado e o intervalo é contado novamente após o fim do ciclo. No shutdown, o timer é cancelado, o worker aborta a publicação SQS ativa e não inicia outras mensagens do lote. A execução é aguardada até `OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS`; se excedido, o evento `outbox.scheduler.shutdown_timeout` é registrado e a aplicação pode prosseguir sem declarar a mensagem publicada. `main.ts` habilita os hooks de sinais do NestJS.

| Variável                                    |                                     Default | Validação                                                                       |
| ------------------------------------------- | ------------------------------------------: | ------------------------------------------------------------------------------- |
| `OUTBOX_WORKER_ENABLED`                     |                                     `false` | Somente `true` ou `false`; requer `SQS_EVENTS_QUEUE_URL` quando habilitado      |
| `OUTBOX_WORKER_POLL_INTERVAL_MS`            |                                      `5000` | Inteiro positivo até `2147483647`                                               |
| `OUTBOX_WORKER_BATCH_SIZE`                  |                                        `10` | Inteiro de `1` a `100`                                                          |
| `SQS_PUBLISH_TIMEOUT_MS`                    |                                     `10000` | Inteiro positivo até `2147483647`; a chamada do SDK recebe abort signal         |
| `OUTBOX_WORKER_LEASE_MARGIN_PER_MESSAGE_MS` |                                      `5000` | Margem por publicação e transição PostgreSQL, inteiro positivo até `2147483647` |
| `OUTBOX_WORKER_LEASE_DURATION_MS`           |                                    `180000` | Deve ser maior que o orçamento calculado para lote, timeout e margens           |
| `OUTBOX_WORKER_MAX_BACKOFF_MS`              |                                    `300000` | Inteiro positivo até `2147483647`                                               |
| `OUTBOX_WORKER_SHUTDOWN_TIMEOUT_MS`         | `20000` derivado; `30000` no `.env.example` | Deve cobrir timeout de publicação e transição PostgreSQL                        |

O `.env.example` habilita o worker para o ambiente local. Na configuração da aplicação, ele permanece desabilitado se a variável não for definida. Os logs estruturados registram ciclos, contagens, duração, IDs de evento/tipo/aggregate e erros sem incluir o payload financeiro; ciclos vazios usam nível debug para evitar ruído.

### SQS e workers

O SQS será utilizado para desacoplar a entrada de operações do processamento assíncrono.

Os workers deverão considerar:

- Processamento idempotente.
- Retries controlados.
- Tratamento de falhas.
- Dead Letter Queue (DLQ).
- Concorrência entre múltiplas instâncias.
- Observabilidade do processamento.

## 8. Estratégia de testes

O projeto utiliza Bun Test.

Os testes são organizados por responsabilidade, com foco em manter o domínio independente da infraestrutura.

### Testes unitários — Money

O `Money` possui cobertura para:

- Criação de valores inteiros e decimais.
- Normalização de valores e zeros à esquerda.
- Validação de moeda.
- Rejeição de valores inválidos.
- Limites de magnitude e tamanho da entrada.
- Tipos inválidos em runtime.
- Operações de adição, subtração e negação.
- Precisão em operações decimais.
- Resultados negativos intermediários.
- Detecção de overflow.
- Comparações e igualdade entre valores.
- Rejeição de operações entre moedas diferentes.
- Imutabilidade dos operandos.
- Serialização e conversão de volta para `Money`.

### Testes unitários — Wallet

Os testes da carteira cobrem:

- Abertura com saldo inicial zero ou positivo.
- Validação dos identificadores e datas.
- Rejeição de saldo inicial negativo.
- Exigência de identificadores para abertura com saldo positivo.
- Criação da movimentação inicial.
- Recuperação de carteiras persistidas.
- Exposição das propriedades da carteira.
- Operações de crédito e débito.
- Rejeição de valores inválidos.
- Prevenção de saldo negativo.
- Validação de compatibilidade de moedas.
- Preservação do estado em operações inválidas.
- Atualização de saldo, versão e data de modificação.
- Detecção de overflow.

### Testes unitários — WalletLedgerEntry

Os testes do ledger cobrem:

- Criação de entradas de crédito e débito.
- Validação de identificadores e direção.
- Validação de datas.
- Rejeição de valores não positivos.
- Validação de compatibilidade entre moedas.
- Rejeição de saldos negativos na criação.
- Consistência aritmética entre saldos e movimentações.
- Recuperação de registros persistidos.
- Identificação de registros inconsistentes por `isBalanced()`.
- Proteção contra alterações externas nas datas.

### Testes de integração

Os testes PostgreSQL de A1 validam o lock concorrente com duas apostas disputando saldo, replay idempotente concorrente, recuperação de conflito de unicidade após rollback e rollback integral quando a gravação do ledger falha depois do flush da wallet e da transação. A2.2 também valida persistência atômica de eventos Outbox em operações financeiras e `OPENING`, ausência de eventos para abertura com saldo zero, conflitos concorrentes de idempotência em `LOSS`, referências pendentes e rejeições, rollback após falha do primeiro ou segundo evento e um único conjunto de eventos para requisições idempotentes concorrentes.

#### Integração Outbox Publisher — A2.3.4

`bun run test:integration` executa um preflight obrigatório antes dos testes. Ele exige PostgreSQL e LocalStack locais, credenciais explícitas de desenvolvimento para o SQS, região e `INTEGRATION_DB_NAME` dedicado. O nome do banco de integração deve terminar em `_test` e ser diferente de `DB_NAME` e `POSTGRES_DB`; o preflight recusa hosts PostgreSQL não locais. Os testes reutilizam essas validações antes de abrir conexão, inclusive quando executados diretamente por `bun test`: qualquer variável reconhecida de banco ou SQS presente exige uma configuração de banco completa, e os testes que usam SQS também exigem a configuração completa do LocalStack. Uma configuração parcial ou insegura falha explicitamente. Sem qualquer variável reconhecida de integração, esses testes podem ser ignorados na execução geral, mas `test:integration` falha no preflight em vez de aceitar skips. Se o banco ainda não existir, o preflight cria somente esse banco de teste e aplica as migrations existentes. Criações concorrentes toleram apenas o erro PostgreSQL `42P04` ou a violação específica `23505` da constraint `pg_database_datname_index` (banco criado pela outra execução); outros erros são propagados.

A checagem de host reduz erros de configuração comuns, mas não consegue identificar um túnel SSH ou encaminhamento de porta que apresente um servidor remoto como `localhost`. Confirme que `DB_HOST` e `DB_PORT` apontam para a instância local esperada antes de executar os testes.

Para configurar um checkout existente, preserve o `.env` e acrescente `INTEGRATION_DB_NAME=wagering_test`. Mantenha as variáveis PostgreSQL existentes (`DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `POSTGRES_DB`) e, se ainda não estiverem definidas, acrescente `SQS_ENDPOINT_URL=http://localhost:4566`, `AWS_DEFAULT_REGION=us-east-1`, `AWS_ACCESS_KEY_ID=test` e `AWS_SECRET_ACCESS_KEY=test`. O endpoint e as credenciais `test` são somente para o LocalStack local; não use essas credenciais na AWS.

```powershell
docker compose up -d postgres localstack
docker compose ps
bun run test/integration/preflight.ts
bun run test:integration
```

O preflight confirma conectividade PostgreSQL, aplica migrations no banco dedicado e consulta o serviço SQS do LocalStack. A resolução da região é igual no preflight e nos testes: usa `AWS_REGION` quando preenchida e, caso contrário, `AWS_DEFAULT_REGION`. Como o preflight valida todas as configurações necessárias antes de iniciar a suíte, `test:integration` não pode concluir com sucesso por um skip do teste end-to-end. O próprio teste cria e consulta sua fila FIFO temporária com `CreateQueue` e `GetQueueUrl`, sem depender da fila compartilhada `wager-events.fifo`. O cenário end-to-end em `test/integration/outbox-publisher.test.ts` persiste um envelope real `WalletBalanceChanged` no PostgreSQL, confirma o commit antes de executar `OutboxPublisherWorker.runOnce()` e usa `MikroOrmOutboxRepository`, `SqsIntegrationEventPublisher` e AWS SDK reais. O teste recebe e compara o envelope JSON completo, lê diretamente `published_at`, lease e metadados no PostgreSQL e confirma que um segundo ciclo não reivindica a mensagem já publicada.

Cada execução cria uma fila FIFO temporária com UUID e `ContentBasedDeduplication=false`, busca sua URL com `GetQueueUrl` e a exclui no cleanup; não usa `PurgeQueue` nem a fila compartilhada para isolar o teste. Se a resposta de criação se perder, o cleanup tenta resolver a fila pelo nome. Erros de cleanup são registrados; quando o teste já falhou, o erro original é preservado, e, sem falha anterior, o cleanup falho também falha o teste. Os testes removem somente as linhas Outbox identificadas pelos `eventId` que criaram. Os testes de integração PostgreSQL usam a configuração validada de `INTEGRATION_DB_NAME`, sem fallback para `DB_NAME`.

Os cenários de recuperação em `test/integration/outbox-publisher-recovery.test.ts` exercitam o publisher, worker, AWS SDK, LocalStack e PostgreSQL reais. O retry usa um URL FIFO inexistente no endpoint LocalStack para provocar erro real de `SendMessage`, verifica `attempts`, `last_error`, `next_attempt_at` e o lease diretamente no banco, torna o retry elegível com `clock_timestamp()` e confirma a publicação posterior em uma fila temporária válida. Outro cenário deixa o SQS aceitar a mensagem e injeta falha somente na chamada de `markPublished`; após expirar o lease por SQL, um worker real republica o mesmo evento e confirma a Outbox. Esse cenário não exige duas mensagens recebidas: SQS FIFO pode suprimir a segunda entrega do mesmo `MessageDeduplicationId` durante sua janela de deduplicação, embora a chamada de publicação e a recuperação da Outbox ocorram. A semântica continua sendo at-least-once; uma falha depois da aceitação pode gerar publicação duplicada e o consumidor precisa deduplicar persistentemente.

A disputa concorrente é executada por três processos Bun filhos independentes, cada um com contexto MikroORM e pool PostgreSQL próprios. Uma barreira de teste delega o claim ao repositório real e pausa cada processo após o commit do lease; o teste compara os PIDs reportados pelo PostgreSQL e `pg_stat_activity`, comprova claims/tokens distintos, libera os processos e verifica as publicações e estados finais diretamente no banco. No cenário de reinicialização, o primeiro processo é encerrado depois do claim commitado e antes da publicação; o lease é expirado por SQL e um segundo processo independente reivindica e publica a mensagem persistida.

Os testes existentes em `wager-transaction-processing.test.ts` já forçam falha depois de gravar/flushar eventos Outbox e comprovam rollback financeiro e ausência das linhas Outbox. Não se duplica esse teste com um cenário sem evento; sem registro persistido, o worker não tem mensagem elegível para publicar.

O consumer da fila de entrada `wager-transactions.fifo` desserializa o envelope `WagerTransactionRequested`, valida o contrato e converte o payload no comando `ProcessWagerTransactionInput`. O Inbox usa `(consumerName, messageId)`, hash SHA-256 do payload e estados `pending`, `processing` e `processed`. No fluxo do consumer, `received_at` e `processed_at` são gerados pelo `clock_timestamp()` do PostgreSQL, sem depender do relógio da aplicação. A claim, o processamento financeiro, o ledger, os eventos Outbox e a confirmação do Inbox participam da mesma transação MikroORM. Somente após o retorno confirmado pelo PostgreSQL o consumer executa `DeleteMessage`. Uma falha antes do commit mantém o recibo elegível, uma falha após o commit mas antes do ACK gera redelivery e o estado `processed` evita reexecução, e uma falha no ACK permite o novo recebimento seguro.

Mensagens malformadas, conflitos de payload e outras exceções de entrada inválida não são ACKadas; o redrive FIFO as encaminha automaticamente à `wager-transactions-dlq.fifo` após `SQS_CONSUMER_MAX_RECEIVE_COUNT` recebimentos. Não há envio manual à DLQ. Rejeições de negócio retornadas e persistidas pelo use case são terminais e recebem ACK após commit. A exceção de carteira inexistente também é terminal: após rollback financeiro, a Inbox é marcada `processed` em transação separada e somente então ocorre o ACK; se esse registro falhar, a mensagem é reenviada. Enquanto uma mensagem falha permanece na fila, ela bloqueia seu grupo FIFO; ao chegar à DLQ, mensagens posteriores do grupo podem avançar, alterando a ordem relativa em relação à mensagem removida. A data aceita usa calendário válido e formato `YYYY-MM-DDTHH:mm:ss[.fração](Z|±HH:mm)`, com offset de até ±14:00.

A serialização canônica preserva e ordena todas as propriedades JSON, inclusive `__proto__`, recursivamente antes do SHA-256. Registros antigos cujo payload contém essa propriedade podem ter um hash diferente do novo cálculo: um redelivery será tratado como conflito e exigirá reconciliação operacional, sem alterar silenciosamente a Inbox existente.

Uma nova `PENDING_REFERENCE` é aceita quando transação, contexto original, job, evento Outbox e Inbox `processed` confirmam juntos na transação externa do Consumer. O `execute()` aninhado usa savepoint, não commit independente. O ACK após commit libera o grupo FIFO para a referência posterior; a resolução e a expiração ficam a cargo do worker, sem depender da mensagem original. O `messageId` aceita até 255 caracteres PostgreSQL.

Um replay financeiro pendente bloqueia wallet → transação → job e relê o estado; se o worker já concluiu, aceita o resultado terminal. Enquanto pendente, exige job, contexto e exatamente um evento original íntegro na Outbox, mesmo publicado, usando a mesma verificação financeira da retomada. Isso também se aplica à confirmação de duplicatas e de commit incerto enquanto a transação estiver pendente. O contexto original não é comparado ao ID da nova mensagem nem substituído. Um job `BLOCKED` com contexto e evento íntegros pode ser aceito, mas sua execução requer desbloqueio; registros ausentes ou inconsistentes causam retry técnico, sem ACK. A aplicação não remove eventos publicados: políticas externas de retenção devem preservar o evento original enquanto a pendência existir, ou o replay e a retomada não poderão ser aceitos.

Se o retorno do commit externo for ambíguo, o Consumer consulta a Inbox em nova transação: somente `processed` com hash correspondente permite ACK. A ausência, estado não processado ou indisponibilidade impede ACK. O retry separado usa claim e nunca sobrescreve uma Inbox já processada.

Falhas transitórias e outros resultados não terminais usam backoff exponencial calculado a partir de `ApproximateReceiveCount`, entre `SQS_CONSUMER_RETRY_BASE_MS` e `SQS_CONSUMER_RETRY_MAX_MS`, arredondado para cima em segundos (limite SQS de 12 horas). O Inbox fica `pending`, com `next_attempt_at` definido pelo relógio PostgreSQL; redelivery antecipado não executa o caso de uso e ajusta a visibilidade ao tempo restante. Quando ocorre rollback da operação financeira, uma transação separada tenta registrar o retry, protegida pelo mesmo lock da Inbox; caso o banco também esteja indisponível, a falha é logada e apenas a visibilidade SQS regula a próxima entrega. Se `ChangeMessageVisibility` falhar, o registro persistido ainda impede processamento antecipado, embora recebimentos extras possam contar para o redrive. Falhas técnicas repetidas também podem chegar à DLQ.

O Compose passa `SQS_CONSUMER_MAX_RECEIVE_COUNT` ao LocalStack; seu script de inicialização cria ou atualiza a política de redrive da fila. Alterações na configuração exigem reinicializar o serviço de forma coordenada.

O lock transacional da Inbox e seu lease coordenam instâncias; após expiração ou reinicialização, outro processo pode reivindicar o estado persistido em PostgreSQL. O resultado financeiro continua protegido pelas constraints e idempotência persistida do use case, não pela deduplicação FIFO. Cada ciclo recebe no máximo `SQS_CONSUMER_MAX_BATCH_SIZE` mensagens, uma por receive: o primeiro usa long polling e os demais não aguardam. Assim, o SQS bloqueia o grupo enquanto sua mensagem está invisível, sem consumir tentativas de mensagens posteriores no mesmo lote; grupos distintos podem ser processados em paralelo. Não há receives simultâneos e chamadas concorrentes compartilham o ciclo. A visibilidade deve cobrir o tempo de processamento, pois não há renovação automática; expiração durante o processamento pode permitir redelivery.

Durante SIGTERM/SIGINT ou fechamento programático, o consumer cancela o receive pendente, não inicia novos ciclos e aguarda as mensagens já recebidas por até `SQS_CONSUMER_SHUTDOWN_TIMEOUT_MS`. Se o prazo terminar com trabalho ativo, registra o timeout e encerra **todo o processo com código 1**, inclusive quando chamado por `app.close()`: nesta versão, o Nest registra e absorve erros dos hooks, portanto lançar uma exceção não impediria o fechamento das dependências enquanto o trabalho continua. O encerramento forçado não garante que um `COMMIT` já enviado ao PostgreSQL tenha sido revertido; após reinício, a Inbox e a idempotência financeira protegem o redelivery, e mensagens sem ACK reaparecem após a visibilidade. É necessário configurar o prazo de shutdown e o grace period do ambiente operacional para permitir o término normal.

Execute toda a suíte de integração (preflight obrigatório) ou apenas os cenários do publisher:

```powershell
bun run test:integration
bun test test/integration/outbox-publisher-recovery.test.ts
```

### Testes de concorrência e idempotência

Os testes unitários de A1 cobrem as regras de débito/crédito, `LOSS`, referências, reversões, snapshot, conflitos de payload, normalização monetária, códigos de rejeição e rollback simulado. Os cenários com várias conexões são exercitados pelos testes PostgreSQL de integração, incluindo a disputa do Outbox Publisher entre três processos independentes.

### Testes do módulo Health

Os testes do módulo Health utilizam mocks para isolar suas dependências.

O controller recebe um `HealthService` simulado, enquanto o service recebe um `EntityManager` simulado.

Dessa forma, os testes unitários não precisam de uma conexão real com PostgreSQL.

### Estado atual da suíte

A suíte completa deve ser executada com `bun test`; a contagem depende dos testes adicionados e do ambiente de integração habilitado.

## 9. Estado atual do desenvolvimento

### Fase 1 — Fundação técnica

**Concluída.**

- [x] Projeto NestJS criado.
- [x] Bun configurado como runtime.
- [x] TypeScript strict habilitado.
- [x] Jest removido e Bun Test configurado.
- [x] Docker Compose configurado.
- [x] PostgreSQL disponível no ambiente local.
- [x] LocalStack disponível no ambiente local.
- [x] MikroORM integrado ao NestJS.
- [x] Configuração do banco via variáveis de ambiente.
- [x] Endpoint de health check do banco implementado.
- [x] Testes do módulo Health adaptados ao Bun Test.

### Fase 2 — Domínio puro

**Concluída.**

- [x] Hierarquia inicial de erros de domínio.
- [x] `MoneyProps`.
- [x] `Money` Value Object.
- [x] Integração com `decimal.js`.
- [x] Validação de valores e moedas.
- [x] Normalização e serialização monetária.
- [x] Tratamento de overflow.
- [x] Operações aritméticas do Money.
- [x] Comparações e igualdade do Money.
- [x] Testes unitários do Money.
- [x] `WalletProps` e `OpenWalletProps`.
- [x] `Wallet` Aggregate Root.
- [x] Abertura e recuperação de carteiras.
- [x] Operações de crédito e débito.
- [x] Validação das invariantes financeiras da carteira.
- [x] `WalletLedgerEntry`.
- [x] Recuperação e validação de integridade do ledger.
- [x] Testes unitários de Wallet e WalletLedgerEntry.
- [x] `WagerTransaction` e transições de estado.
- [x] Testes das regras de negócio de WagerTransaction.

**Ao fim desta fase: 155 testes passando e nenhum teste falhando.**

### Fase 3 — Caso de uso Open Wallet

**Concluída.**

- [x] Validação de entrada e prevenção de carteira duplicada.
- [x] Abertura com saldo zero e saldo positivo.
- [x] Transação `OPENING` e lançamento `CREDIT` atômicos com a carteira.
- [x] Registro do caso de uso e das dependências no módulo NestJS.
- [x] Testes de sucesso, duplicidade e rollback em falhas de persistência.

**Ao fim desta fase: 155 testes passando e nenhum teste falhando.**

### Fase 4 — Processamento financeiro síncrono (A1)

**Concluída.**

- [x] Processamento de BET, WIN, LOSS, REFUND e ROLLBACK em caso de uso único.
- [x] Lock pessimista por wallet e revalidação de idempotência após o lock.
- [x] Hash SHA-256 canônico, replay com snapshot original e conflitos explícitos.
- [x] Referências, exclusividade de reversões diretas de `BET`, rejeições auditáveis e `PENDING_REFERENCE`.
- [x] Persistência atômica de wallet, transação e ledger.
- [x] Testes unitários e integração PostgreSQL para concorrência, idempotência e rollback.
- [x] Documentação das decisões e dos limites desta etapa.

**Suíte atual: 205 testes passando e nenhum teste falhando.**

### Próximas fases

- API HTTP e mapeamento consistente de erros para respostas.
- Cenários restantes de A2.3.4: concorrência entre publishers, retries, falha após aceitação e recuperação após reinicialização.
- DLQ e política de retentativas de mensagens.
- Reconciliação e consultas.
- Observabilidade.

## 10. Princípios de implementação

Durante o desenvolvimento, serão mantidos os seguintes princípios:

1. Regras financeiras pertencem ao domínio.
2. O domínio não depende de frameworks ou infraestrutura.
3. Valores monetários não utilizam `number` como representação principal.
4. Operações financeiras devem ser seguras contra duplicidade.
5. Alterações de saldo devem preservar invariantes mesmo sob concorrência.
6. Persistência e publicação de eventos devem ser coordenadas de maneira confiável.
7. Testes devem validar comportamento, não apenas instanciação de classes.
8. Decisões arquiteturais relevantes devem ser documentadas conforme o projeto evolui.
