import { Controller, Get } from '@nestjs/common';
import { HealthService } from './health.service';

@Controller('health')
export class HealthController {
  constructor(private readonly healthService: HealthService) {}

  @Get('live')
  live() {
    return this.healthService.live();
  }

  @Get('database')
  database() {
    return this.healthService.database();
  }

  @Get('ready')
  ready() {
    return this.healthService.ready();
  }
}
