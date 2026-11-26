# Architecture Decisions

Este documento registra as principais decisões técnicas e arquiteturais tomadas durante o desenvolvimento do Distributed Wagering Processor, incluindo suas justificativas e os trade-offs considerados.

O objetivo é manter um histórico das decisões que orientam a implementação, facilitando a manutenção, a evolução do sistema e a compreensão das escolhas técnicas.

---

## 1. Runtime — Bun

Foi escolhido o Bun como runtime e gerenciador de pacotes, conforme os requisitos do desafio.

O projeto utiliza Bun para instalação de dependências, execução da aplicação e execução dos testes.

**Justificativa:** utilizar o runtime exigido pelo desafio e aproveitar suas ferramentas nativas, reduzindo a dependência de ferramentas externas.

O arquivo `bun.lock` deve ser versionado para garantir maior consistência na instalação das dependências.

## 2. TypeScript — Strict Mode

Foi mantida a opção `"strict": true` no `tsconfig.json`, habilitando as verificações estritas do TypeScript, incluindo `strictNullChecks`, `noImplicitAny` e `strictPropertyInitialization`.

A configuração explícita `"strictPropertyInitialization": false`, presente no template original do NestJS, foi removida para preservar todas as verificações do modo estrito.

**Justificativa:** garantir maior segurança de tipos, evitar propriedades não inicializadas e reduzir a possibilidade de estados inválidos, especialmente nas entidades e Value Objects do domínio.

## 3. Testing — Bun Test

O Jest foi substituído pelo Bun Test, utilizando o próprio runner de testes do Bun.

Scripts configurados:

- `test`: execução dos testes.
- `test:watch`: execução em modo watch.
- `test:cov`: execução com cobertura.

O funcionamento foi validado com os testes existentes do NestJS e um teste simples utilizando `bun:test`.

**Justificativa:** utilizar o runner nativo do Bun e manter a stack de desenvolvimento alinhada ao runtime exigido pelo desafio.

A substituição do Jest não significa abandonar testes de integração ou E2E. Esses testes serão implementados utilizando Bun Test e ferramentas adequadas para validar o comportamento real da aplicação e de suas dependências externas.

## 4. ORM — MikroORM

Foi escolhido o MikroORM em vez do TypeORM para a persistência de dados.

Os principais critérios considerados foram:

- **Unit of Work e Identity Map explícitos:** facilitam o controle das entidades gerenciadas e das alterações realizadas durante uma transação.
- **EntityManager.transactional():** oferece uma abordagem explícita para delimitar transações.
- **LockMode:** disponibiliza mecanismos de bloqueio pessimista e otimista importantes para cenários de concorrência.
- **Familiaridade com JPA/Hibernate:** seu modelo conceitual é próximo ao utilizado no ecossistema Java, facilitando a compreensão e a aplicação dos padrões de persistência.

O TypeORM é uma alternativa popular, com ampla disponibilidade de tutoriais e exemplos. Entretanto, sua abordagem e suas abstrações de persistência foram consideradas menos alinhadas às necessidades deste domínio.

Para um modelo de domínio mais rico, com encapsulamento, construtores controlados e métodos de reidratação de entidades, o MikroORM foi considerado uma opção mais adequada.

**Justificativa:** priorizar controle transacional, gerenciamento de entidades e mecanismos explícitos de concorrência, considerando que o sistema precisa garantir consistência financeira mesmo com múltiplas instâncias processando operações simultaneamente.

## 5. Dependency Injection — NestJS + Bun

Foi realizado um spike para validar a injeção de dependências do NestJS executando sobre Bun.

A injeção de `HealthService` no `HealthController` por meio do tipo do construtor funcionou corretamente, sem necessidade de tokens explícitos.

**Decisão:** manter o mecanismo convencional de injeção de dependências do NestJS, utilizando classes como tokens.

O teste foi realizado por meio do endpoint `GET /health/live`, que retornou corretamente o estado da aplicação.

## 6. Local Infrastructure — Docker Compose

Foi configurado um ambiente local utilizando Docker Compose, com PostgreSQL 17 e LocalStack.

- **PostgreSQL:** banco de dados relacional utilizado para persistência das operações.
- **LocalStack:** ambiente local para simulação de serviços AWS, inicialmente com SQS habilitado.

As configurações são externalizadas por meio de variáveis de ambiente, utilizando `.env` local e `.env.example` versionado.

O PostgreSQL utiliza um volume nomeado para persistência dos dados, e ambos os serviços possuem healthchecks para verificar sua disponibilidade.

Foi utilizada a imagem `localstack/localstack:4.12`, correspondente à antiga Community Edition, evitando a necessidade de autenticação por licença no ambiente local.

**Decisão:** utilizar Docker Compose para fornecer dependências reproduzíveis durante o desenvolvimento e os testes de integração.

**Escopo atual:** os serviços estão em execução e saudáveis. A criação das filas SQS e a integração com a aplicação serão realizadas em etapas posteriores.

---

## 7. Princípios arquiteturais e invariantes

As seguintes diretrizes orientarão a implementação do domínio e da infraestrutura:

### 7.1. Precisão financeira

Valores monetários não serão representados utilizando `number`, `float` ou `double` para operações financeiras.

Será utilizado um Value Object `Money`, com representação decimal exata, escala de duas casas e identificação de moeda.

### 7.2. Consistência transacional

As alterações de saldo, os registros no ledger, os registros de Inbox e os eventos de Outbox deverão respeitar as fronteiras transacionais definidas pelo domínio.

Eventos não poderão ser publicados antes da confirmação da transação no banco de dados.

### 7.3. Idempotência persistente

A idempotência deverá ser garantida por mecanismos persistentes no banco de dados, utilizando restrições de unicidade e registros de processamento.

Não será utilizada memória local como mecanismo de garantia de idempotência.

### 7.4. Concorrência

O sistema deverá garantir a integridade dos saldos mesmo quando múltiplas instâncias processarem operações simultaneamente.

A implementação deverá utilizar mecanismos de concorrência no banco de dados, evitando atualizações perdidas e saldos negativos.

### 7.5. Ledger imutável

O ledger será append-only: entradas financeiras registradas não deverão ser alteradas ou removidas.

Correções e reversões deverão ocorrer por meio de novas transações e novos lançamentos, preservando o histórico financeiro.

### 7.6. Processamento assíncrono

O processamento de mensagens deverá considerar entrega at-least-once, permitindo reentregas sem duplicar efeitos financeiros.

Os mecanismos de Inbox e Outbox serão utilizados para garantir a consistência entre o banco de dados e a comunicação assíncrona.

