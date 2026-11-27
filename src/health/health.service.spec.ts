import { Test, TestingModule } from '@nestjs/testing';
import { EntityManager } from '@mikro-orm/postgresql';
import { beforeEach, describe, expect, it, mock } from 'bun:test';

import { HealthService } from './health.service';

describe('HealthService', () => {
    let service: HealthService;

    const entityManagerMock = {
        getConnection: mock(() => ({
            execute: mock(async () => [{ result: 1 }]),
        })),
    };

    beforeEach(async () => {
        const module: TestingModule = await Test.createTestingModule({
            providers: [
                HealthService,
                {
                    provide: EntityManager,
                    useValue: entityManagerMock,
                },
            ],
        }).compile();

        service = module.get<HealthService>(HealthService);
    });

    it('should be defined', () => {
        expect(service).toBeDefined();
    });

    it('should return ok for liveness check', () => {
        expect(service.live()).toEqual({
            status: 'ok',
        });
    });

    it('should return connected when database query succeeds', async () => {
        await expect(service.database()).resolves.toEqual({
            database: 'connected',
        });
    });
});
