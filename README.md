<p align="center">
  <a href="http://nestjs.com/" target="blank"><img src="https://nestjs.com/img/logo-small.svg" width="120" alt="Nest Logo" /></a>
</p>

[circleci-image]: https://img.shields.io/circleci/build/github/nestjs/nest/master?token=abc123def456
[circleci-url]: https://circleci.com/gh/nestjs/nest

  <p align="center">A progressive <a href="http://nodejs.org" target="_blank">Node.js</a> framework for building efficient and scalable server-side applications.</p>
    <p align="center">
<a href="https://www.npmjs.com/~nestjscore" target="_blank"><img src="https://img.shields.io/npm/v/@nestjs/core.svg" alt="NPM Version" /></a>
<a href="https://www.npmjs.com/~nestjscore" target="_blank"><img src="https://img.shields.io/npm/l/@nestjs/core.svg" alt="Package License" /></a>
<a href="https://www.npmjs.com/~nestjscore" target="_blank"><img src="https://img.shields.io/npm/dm/@nestjs/common.svg" alt="NPM Downloads" /></a>
<a href="https://circleci.com/gh/nestjs/nest" target="_blank"><img src="https://img.shields.io/circleci/build/github/nestjs/nest/master" alt="CircleCI" /></a>
<a href="https://discord.gg/G7Qnnhy" target="_blank"><img src="https://img.shields.io/badge/discord-online-brightgreen.svg" alt="Discord"/></a>
<a href="https://opencollective.com/nest#backer" target="_blank"><img src="https://opencollective.com/nest/backers/badge.svg" alt="Backers on Open Collective" /></a>
<a href="https://opencollective.com/nest#sponsor" target="_blank"><img src="https://opencollective.com/nest/sponsors/badge.svg" alt="Sponsors on Open Collective" /></a>
  <a href="https://paypal.me/kamilmysliwiec" target="_blank"><img src="https://img.shields.io/badge/Donate-PayPal-ff3f59.svg" alt="Donate us"/></a>
    <a href="https://opencollective.com/nest#sponsor"  target="_blank"><img src="https://img.shields.io/badge/Support%20us-Open%20Collective-41B883.svg" alt="Support us"></a>
  <a href="https://twitter.com/nestframework" target="_blank"><img src="https://img.shields.io/twitter/follow/nestframework.svg?style=social&label=Follow" alt="Follow us on Twitter"></a>
</p>
  <!--[![Backers on Open Collective](https://opencollective.com/nest/backers/badge.svg)](https://opencollective.com/nest#backer)
  [![Sponsors on Open Collective](https://opencollective.com/nest/sponsors/badge.svg)](https://opencollective.com/nest#sponsor)-->

## Execução local

Requisitos: Bun, Docker Compose e portas PostgreSQL, LocalStack e HTTP disponíveis.

1. Copie `.env.example` para `.env` e ajuste as portas e credenciais locais.
2. Execute `bun install` e `docker compose up -d --wait`.
3. Execute `bun run start`. O comando aplica as migrations ao banco `DB_NAME` **antes** de iniciar a aplicação; se a migration falhar, a aplicação não inicia. Também é possível aplicar apenas as migrations com `bun run migration:up`.
4. Verifique `GET http://localhost:3000/health/live`, `GET http://localhost:3000/health/ready` e `GET http://localhost:3000/metrics`.

`bun run start:dev`, `start:debug` e `start:prod` também aplicam migrations antes de iniciar. Para `start:prod`, execute `bun run build` primeiro. Os comandos de migration usam o CLI e a configuração MikroORM instalados com as dependências de desenvolvimento; não remova essas dependências antes de executar a migration. Em ambientes com múltiplas instâncias, execute as migrations de forma coordenada antes de liberar as instâncias.

As variáveis completas estão em `.env.example`:

- `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`: conexão e papel efetivo do PostgreSQL. O papel que executa as migrations precisa de privilégios para alterar o schema e aplicar as revogações do ledger. `POSTGRES_*` configura o container local; use credenciais apropriadas fora de desenvolvimento.
- `AWS_REGION` ou `AWS_DEFAULT_REGION`, `SQS_ENDPOINT_URL` e credenciais AWS configuram o cliente SQS. As credenciais de exemplo são apenas para LocalStack.
- `SQS_TRANSACTIONS_QUEUE_URL`, `SQS_TRANSACTIONS_DLQ_URL` e `SQS_EVENTS_QUEUE_URL` identificam as filas de entrada, DLQ e eventos.
- `SQS_CONSUMER_ENABLED`, `OUTBOX_WORKER_ENABLED` e `PENDING_REFERENCE_WORKER_ENABLED` estão como `true` no exemplo. Seus demais parâmetros de polling, lease, retry e shutdown estão documentados no próprio arquivo.
- `INTEGRATION_DB_NAME` identifica um banco **separado** cujo nome termina em `_test`; somente os testes de integração o criam e migram. Ele não substitui `DB_NAME`.
- `PORT` é opcional e tem padrão `3000`.

O Compose fornece PostgreSQL e LocalStack; a aplicação é iniciada no host. O script do LocalStack provisiona as filas. Caso uma fila ou o PostgreSQL não esteja acessível, readiness retorna `503`, mas liveness continua independente.

`GET /metrics` retorna JSON: contadores locais ao processo de transições por status, duplicatas, retries, conflitos de lock, divergências e duração acumulada/quantidade de processamentos; `outboxLagSeconds` é a idade da mensagem não publicada mais antiga, consultada no PostgreSQL; `dlqMessages` é a soma aproximada de mensagens visíveis, invisíveis e atrasadas retornadas pelo SQS. Contadores reiniciam com o processo e não são agregados entre instâncias; os gauges refletem os serviços compartilhados. Se não for possível consultar os gauges, o endpoint retorna `503` em vez de um valor fictício.

Logs dos fluxos financeiros são JSON e incluem os identificadores de correlação disponíveis, sem registrar o payload financeiro completo. O header opcional `X-Correlation-Id` é propagado aos eventos HTTP; se ausente ou inválido, é gerado um novo.

## Project setup

```bash
$ bun install
```

## Run tests

```bash
# unit tests
$ bun run test

# PostgreSQL + LocalStack integration (requires .env and running containers)
$ bun run test:integration

# test coverage
$ bun run test:cov
```

## Deployment

When you're ready to deploy your NestJS application to production, there are some key steps you can take to ensure it runs as efficiently as possible. Check out the [deployment documentation](https://docs.nestjs.com/deployment) for more information.

If you are looking for a cloud-based platform to deploy your NestJS application, check out [Mau](https://mau.nestjs.com), our official platform for deploying NestJS applications on AWS. Mau makes deployment straightforward and fast, requiring just a few simple steps:

```bash
$ bun install -g @nestjs/mau
$ mau deploy
```

With Mau, you can deploy your application in just a few clicks, allowing you to focus on building features rather than managing infrastructure.

## Observability

In production applications, observability is essential for understanding how your system behaves, detecting issues early, and maintaining reliable performance.

[NestJS Observe](https://observe.nestjs.com) automatically instruments your NestJS application, giving you deep visibility into your system with minimal setup:

- **Distributed tracing:** Follow requests across services and understand how they flow through your system.
- **Waterfall analysis:** Visualize request execution and identify slow operations, bottlenecks, and unexpected delays.
- **Performance analysis:** Analyze application performance in real time and quickly pinpoint areas that need optimization.
- **Metrics:** Track key application and infrastructure metrics to understand system health and performance trends.
- **Logging:** Centralize and correlate logs with traces and other telemetry to make debugging easier.
- **Error tracking:** Detect errors quickly and investigate their root causes with the surrounding context.
- **SLA monitoring:** Track service-level objectives and identify when your application is approaching or exceeding defined thresholds.
- **Alarms and alerts:** Set up alerts for critical errors, performance degradation, SLA violations, and other anomalies so your team can react quickly.

To add it to this project, run this and approve the code it prints at [observe.nestjs.com/link](https://observe.nestjs.com/link) - signing up for free if you have no account:

```bash
$ npx @nestjs/observe link
```

It installs `@nestjs/observe`, wires it into `AppModule` and `main.ts`, and writes the app key and secret into `.env`, which every `nest start` script (`start`, `start:dev`, `start:debug`) then loads. In production, set `OBSERVE_APP_KEY` and `OBSERVE_APP_SECRET` in the environment instead.

Or do it by hand:

```bash
$ bun install @nestjs/observe
```

Then follow the [setup guide](https://docs.nestjs.com/observability/sdk) - it takes a single import and an app key.

The free plan needs no payment details and covers 300,000 events a month. You can also browse the [live demo](https://www.observe-demo.nestjs.com/dashboard) first - the whole dashboard over a busy service's data, with nothing to install.

## Resources

Check out a few resources that may come in handy when working with NestJS:

- Visit the [NestJS Documentation](https://docs.nestjs.com) to learn more about the framework.
- For questions and support, please visit our [Discord channel](https://discord.gg/G7Qnnhy).
- To dive deeper and get more hands-on experience, check out our official video [courses](https://courses.nestjs.com/).
- Deploy your application to AWS with the help of [NestJS Mau](https://mau.nestjs.com) in just a few clicks.
- Auto-instrument your application with [NestJS Observe](https://observe.nestjs.com). Distributed tracing, metrics, and logging made easy. Error tracking and performance monitoring for your NestJS applications.
- Visualize your application graph and interact with the NestJS application in real-time using [NestJS Devtools](https://devtools.nestjs.com).
- Need help with your project (part-time to full-time)? Check out our official [enterprise support](https://enterprise.nestjs.com).
- To stay in the loop and get updates, follow us on [X](https://x.com/nestframework) and [LinkedIn](https://linkedin.com/company/nestjs).
- Looking for a job, or have a job to offer? Check out our official [Jobs board](https://jobs.nestjs.com).

## Support

Nest is an MIT-licensed open source project. It can grow thanks to the sponsors and support by the amazing backers. If you'd like to join them, please [read more here](https://docs.nestjs.com/support).

## Stay in touch

- Author - [Kamil Myśliwiec](https://twitter.com/kammysliwiec)
- Website - [https://nestjs.com](https://nestjs.com/)
- Twitter - [@nestframework](https://twitter.com/nestframework)

## License

Nest is [MIT licensed](https://github.com/nestjs/nest/blob/master/LICENSE).
