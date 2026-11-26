# Decisões de Arquitetura

## 1. Visão Geral do Projeto

Este projeto consiste em um processador distribuído de apostas (*Distributed Wagering Processor*), desenvolvido para gerenciar operações de carteira e transações de apostas com garantias de consistência.

As principais prioridades arquiteturais são:

- Precisão e integridade financeira.
- Consistência transacional entre saldos e registros do ledger.
- Idempotência persistente.
- Processamento concorrente seguro.
- Processamento assíncrono de mensagens.
- Tratamento confiável de falhas e novas tentativas.
- Separação clara entre domínio e infraestrutura.

O desenvolvimento será realizado incrementalmente, validando a infraestrutura e as decisões técnicas antes da implementação das regras de negócio.

## 2. Runtime e Linguagem

### Bun

O Bun foi escolhido como runtime JavaScript/TypeScript, gerenciador de pacotes e executor de testes.

Motivos:
- Instalação e execução rápidas.
- Suporte nativo a TypeScript.
- Test runner integrado.
- Menor complexidade de ferramentas.

As dependências são gerenciadas pelo Bun, e o arquivo `bun.lock` é versionado para preservar a reprodutibilidade das dependências.

### TypeScript

O projeto utiliza TypeScript com o modo `strict` habilitado.

A tipagem estrita ajuda a prevenir operações inseguras e torna os contratos do domínio mais explícitos.

A opção `strictPropertyInitialization` permanece habilitada, em vez de ser desativada para acomodar o código gerado pelo framework.

## 3. Framework Backend

### NestJS

O NestJS foi escolhido como framework backend devido à sua arquitetura modular e ao seu sistema de injeção de dependências.

Sua organização baseada em módulos permite separar responsabilidades de maneira clara conforme o sistema cresce.

A integração inicial foi validada com Bun, incluindo:
- Inicialização da aplicação.
- Registro de controllers e services.
- Injeção de dependências por construtor.
- Execução de endpoints HTTP.

## 4. Testes

### Bun Test

O test runner nativo do Bun foi escolhido em substituição ao Jest.

Motivos:
- Integração nativa com o runtime escolhido.
- Menos configurações e dependências.
- Suporte a TypeScript.
- Possibilidade de executar testes unitários e de integração.

A suíte inicial de testes foi executada com sucesso utilizando `bun test`.

Os testes automatizados serão utilizados para validar regras de negócio, comportamento transacional, concorrência e integração com a infraestrutura.

## 5. Banco de Dados e ORM

### PostgreSQL

O PostgreSQL foi escolhido como banco de dados relacional principal.

Ele será responsável por persistir:
- Carteiras (*Wallets*).
- Transações de apostas.
- Registros financeiros do ledger.
- Registros de Inbox.
- Registros de Outbox.

As transações e os mecanismos de lock do PostgreSQL serão fundamentais para manter a consistência durante operações concorrentes sobre uma mesma carteira.

### MikroORM

O MikroORM foi escolhido como ORM do projeto.

Os principais motivos foram:
- Abstrações explícitas de Unit of Work e Identity Map.
- Gerenciamento de transações por meio de `em.transactional()`.
- Suporte a locks pessimistas e otimistas.
- Familiaridade conceitual com JPA/Hibernate.
- Maior alinhamento com o modelo de domínio e as necessidades de persistência do projeto.

O TypeORM também foi considerado. Embora ofereça suporte a transações e mecanismos de lock, as abstrações do MikroORM foram consideradas mais alinhadas aos requisitos arquiteturais do projeto.

### Validação da integração

A integração inicial do MikroORM foi validada utilizando:

- MikroORM Core 7.2.12.
- MikroORM PostgreSQL Driver 7.2.12.
- MikroORM Decorators 7.2.12.
- MikroORM NestJS 7.1.0.
- Configuração do NestJS por meio de variáveis de ambiente.

A aplicação conseguiu estabelecer uma conexão com o PostgreSQL através do MikroORM e executar a consulta:

```sql
SELECT 1 AS result;
```

O `EntityManager` também foi injetado com sucesso em um service do NestJS.

O mapeamento dos metadados de entidades foi validado utilizando uma entidade temporária chamada `OrmProbe`. A aplicação identificou corretamente o nome da entidade, o nome da tabela e as propriedades mapeadas.

Essa validação confirmou o funcionamento dos decorators e do metadata provider no ambiente Bun + NestJS.

O pacote CLI do MikroORM foi instalado como dependência de desenvolvimento. A configuração atual da conexão está centralizada no `MikroOrmModule.forRootAsync()` dentro do módulo principal do NestJS, em vez de utilizar um arquivo de configuração independente para o CLI.

As migrations e as entidades reais do domínio ainda não foram implementadas.

## 6. Infraestrutura Local

O Docker Compose é utilizado para disponibilizar a infraestrutura necessária ao desenvolvimento e aos testes de integração.

### PostgreSQL

- Imagem: `postgres:17-alpine`.
- Banco de dados: `wagering`.
- Volume Docker para persistência dos dados.
- Health check utilizando `pg_isready`.

### LocalStack

- Imagem: `localstack/localstack:4.12`.
- Serviço: SQS.
- Utilizado para emular o AWS SQS localmente.
- Disponibilizado na porta 4566.

A versão 4.12 do LocalStack foi escolhida para evitar a exigência de autenticação encontrada durante a utilização da imagem `latest`. Ela está sendo utilizada como dependência de desenvolvimento local, não como recomendação para produção.

### Variáveis de ambiente

As configurações são fornecidas por variáveis de ambiente.

- `.env` contém os valores locais de desenvolvimento e é ignorado pelo Git.
- `.env.example` documenta as variáveis necessárias e é versionado no repositório.

## 7. Princípios Arquiteturais e do Domínio

O domínio principal será desenvolvido em torno de conceitos e invariantes explícitos.

### Dinheiro

Valores monetários nunca devem depender de operações com ponto flutuante.

A implementação utilizará uma representação decimal exata para evitar erros de precisão em cálculos financeiros.

### Wallet

A Wallet atuará como Aggregate Root, protegendo suas próprias invariantes de negócio.

O saldo de uma carteira nunca poderá ficar negativo.

### Ledger

Os registros do ledger serão somente de inclusão (*append-only*).

O ledger fornecerá um histórico auditável das operações financeiras e servirá como base para reconciliação dos saldos.

### Idempotência

A idempotência deverá ser persistente e não depender de estado armazenado em memória.

O padrão Inbox será utilizado para impedir o processamento duplicado de mensagens.

### Consistência transacional

Atualizações de carteiras, registros do ledger e registros relevantes de Inbox/Outbox deverão ser persistidos atomicamente na mesma transação do banco de dados, sempre que exigido pela operação de negócio.

### Concorrência

O sistema deverá lidar com segurança com operações concorrentes, incluindo múltiplas instâncias da aplicação processando operações sobre a mesma carteira.

A integridade deverá depender de garantias do banco de dados, e não de locks locais ao processo.

### Processamento assíncrono

O SQS será utilizado para entrega assíncrona de mensagens.

O fluxo de processamento deverá considerar entrega *at-least-once*, mensagens duplicadas, novas tentativas e tratamento de mensagens em Dead Letter Queue (DLQ).

O padrão Outbox garantirá a consistência entre as alterações no banco de dados e a intenção de publicar mensagens.

## 8. Direcionamento Arquitetural

O projeto evoluirá para uma estrutura modular com separação clara entre:

- **Domain:** entidades, Value Objects, Aggregates, contratos de repositório e regras de negócio.
- **Application:** casos de uso, orquestração e limites transacionais.
- **Infrastructure:** persistência, mapeamentos ORM, integração com SQS e serviços externos.
- **Web:** controllers HTTP, DTOs de entrada e saída e responsabilidades relacionadas à API.

A implementação priorizará a correção do domínio e as garantias transacionais, evitando abstrações prematuras.

## 9. Estado Atual da Implementação

A fundação técnica do projeto foi estabelecida:

- Runtime Bun e gerenciamento de dependências.
- Aplicação NestJS executando com Bun.
- TypeScript com modo strict habilitado.
- Bun Test em substituição ao Jest.
- Injeção de dependências do NestJS validada.
- Docker Compose com PostgreSQL e LocalStack.
- MikroORM integrado ao NestJS.
- Conexão com PostgreSQL validada através do MikroORM.
- Mapeamento de metadados de entidades validado no Bun.

As próximas etapas serão voltadas à implementação do modelo de domínio, mapeamentos de persistência, migrations e fluxo de processamento de apostas.