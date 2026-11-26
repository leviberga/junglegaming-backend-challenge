import { Injectable } from '@nestjs/common';
import { EntityManager } from '@mikro-orm/postgresql';

@Injectable()
export class HealthService {
    constructor(private readonly em: EntityManager) {}

    live() {
        return {
            status: 'ok',
        };
    }

    async database() {
        const result = await this.em.getConnection().execute(
            'SELECT 1 AS result',
        );
        return {
            database: result[0].result === 1 ? 'connected' : 'error',
        };
    }
}
