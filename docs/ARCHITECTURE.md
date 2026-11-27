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

| Tecnologia | Responsabilidade |
|---|---|
| Bun 1.x | Runtime e execução de testes |
| TypeScript | Linguagem principal, com strict mode |
| NestJS | Framework e organização da aplicação |
| PostgreSQL 17 | Persistência relacional |
| MikroORM 7 | Mapeamento objeto-relacional |
| Docker Compose | Ambiente local de infraestrutura |
| LocalStack | Emulação local de serviços AWS, incluindo SQS |
| decimal.js | Aritmética decimal para valores financeiros |
| Bun Test | Testes automatizados |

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

O controle para impedir que uma carteira fique com saldo negativo será responsabilidade do domínio da carteira.

#### Encapsulamento e invariantes

O construtor da classe é privado, impedindo instanciação direta.

A criação pública ocorre por `Money.from()`, que valida as propriedades recebidas.

A factory interna `create()` também é privada e centraliza a verificação de overflow, garantindo que os resultados das operações aritméticas respeitem o limite financeiro definido.

O Value Object mantém o valor decimal encapsulado e expõe sua representação serializada por `toJSON()`.

#### Precisão e limites

O uso de `decimal.js` garante aritmética decimal adequada para valores financeiros.

A precisão interna de 40 dígitos não substitui a validação do limite de persistência. Os resultados também devem respeitar o intervalo suportado por `NUMERIC(19,2)`.

Valores que ultrapassarem esse limite, tanto positivos quanto negativos, devem gerar `MoneyOverflowError`.

## 6. Erros de domínio

Os erros específicos do domínio herdam de `DomainError`.

Estrutura atual:

```text
domain/shared/errors/
├── domain.error.ts
├── invalid-money.error.ts
├── currency-mismatch.error.ts
└── money-overflow.error.ts
```

Cada erro possui um código identificador estável:

| Erro | Código |
|---|---|
| `InvalidMoneyError` | `INVALID_MONEY` |
| `CurrencyMismatchError` | `CURRENCY_MISMATCH` |
| `MoneyOverflowError` | `MONEY_OVERFLOW` |

A hierarquia permite identificar erros de negócio sem acoplar o domínio a exceções HTTP ou mecanismos específicos do NestJS.

O tratamento e o mapeamento desses erros para respostas HTTP ou falhas de processamento serão responsabilidade das camadas externas.

## 7. Integridade financeira e processamento distribuído

As próximas etapas do domínio e da aplicação deverão implementar os seguintes conceitos:

### Wallet

Aggregate Root responsável pelo saldo e pelas operações financeiras de uma carteira.

Deverá garantir invariantes como:

- Impedir saldo negativo.
- Validar moeda das operações.
- Coordenar alterações de saldo.
- Preservar a consistência das operações concorrentes.

### WagerTransaction

Representa uma operação de aposta e seu ciclo de vida.

Deverá controlar estados e transições válidas, evitando processamento duplicado ou transições inconsistentes.

### WalletLedgerEntry

Representa os registros financeiros imutáveis das movimentações de uma carteira.

O ledger será a trilha de auditoria das operações financeiras, permitindo rastrear alterações de saldo.

### Idempotência

Operações financeiras devem ser idempotentes.

Uma mesma solicitação não pode produzir múltiplas movimentações financeiras quando for recebida ou processada repetidamente.

A estratégia deverá utilizar persistência de chaves de idempotência e validação de payloads.

Valores monetários deverão ser normalizados antes da geração de hashes de payload. Assim, representações equivalentes como `25`, `25.0` e `25.00` não serão interpretadas como operações diferentes.

### Inbox e Outbox

O padrão Inbox/Outbox será utilizado para aumentar a confiabilidade do processamento assíncrono.

- **Inbox:** registra mensagens recebidas e auxilia no controle de duplicidade.
- **Outbox:** registra eventos que precisam ser publicados, permitindo coordenar alterações no banco e publicação de mensagens.

A implementação deverá considerar o padrão Transactional Outbox, evitando inconsistências entre transações no banco e publicação no SQS.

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

### Testes unitários

Testam regras de negócio isoladamente, sem banco de dados ou serviços externos.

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

A suíte atual possui **73 testes passando e nenhum teste falhando**.

### Testes de integração

Serão utilizados para validar componentes que dependem de infraestrutura, especialmente persistência e mensageria.

### Testes de concorrência e idempotência

Deverão validar cenários com múltiplas solicitações simultâneas, reprocessamento de mensagens e consistência do saldo.

### Testes do módulo Health

Os testes do módulo Health utilizam mocks para isolar suas dependências.

O controller recebe um `HealthService` simulado, enquanto o service recebe um `EntityManager` simulado.

Dessa forma, os testes unitários não precisam de uma conexão real com PostgreSQL.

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

**Em andamento.**

- [x] Hierarquia inicial de erros de domínio.
- [x] `MoneyProps`.
- [x] `Money` Value Object.
- [x] Integração com `decimal.js`.
- [x] Validação de valores e moedas.
- [x] Normalização e serialização monetária.
- [x] Tratamento de overflow.
- [x] Operações aritméticas do Money.
- [x] Comparações e igualdade do Money.
- [x] Testes unitários do Money — 73 testes passando.
- [ ] Wallet Aggregate Root.
- [ ] WagerTransaction.
- [ ] WalletLedgerEntry.
- [ ] Testes das regras de negócio dos agregados.

### Próximas fases

- Implementação dos casos de uso.
- Persistência das entidades e mapeamentos do MikroORM.
- Concorrência e integridade transacional.
- Idempotência persistente.
- Inbox e Outbox.
- Integração com SQS.
- Workers e processamento assíncrono.
- Retries e DLQ.
- Testes de integração, concorrência e resiliência.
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