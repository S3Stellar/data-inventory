import { Body, Controller, Get, HttpCode, Param, ParseUUIDPipe, Post, Query } from '@nestjs/common';
import { AssetsService } from './assets.service';
import { DiscoverAssetDto, DiscoverBatchDto, ListAssetsQuery } from './dto';

@Controller('assets')
export class AssetsController {
  constructor(private readonly assets: AssetsService) {}

  /** Submit one piece of content. Returns 202: classification is asynchronous. */
  @Post()
  @HttpCode(202)
  discover(@Body() dto: DiscoverAssetDto) {
    return this.assets.discover(dto);
  }

  @Post('batch')
  @HttpCode(202)
  async discoverBatch(@Body() dto: DiscoverBatchDto) {
    const results = [];
    for (const a of dto.assets) results.push(await this.assets.discover(a));
    return { results };
  }

  @Get()
  list(@Query() q: ListAssetsQuery) {
    return this.assets.list(q);
  }

  @Get('stats')
  stats() {
    return this.assets.stats();
  }

  @Get(':id')
  get(@Param('id', new ParseUUIDPipe()) id: string) {
    return this.assets.get(id);
  }
}
