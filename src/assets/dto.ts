import { Type } from 'class-transformer';
import {
  ArrayMaxSize,
  ArrayMinSize,
  IsIn,
  IsInt,
  IsOptional,
  IsString,
  Matches,
  Max,
  MaxLength,
  Min,
  MinLength,
  ValidateNested,
} from 'class-validator';

export class DiscoverAssetDto {
  /** Where the content lives, e.g. "laptop", "s3:prod-exports", "gdrive:finance". */
  @IsString()
  @Matches(/^[a-zA-Z0-9:._-]{1,100}$/)
  source: string;

  /** Stable identifier inside the source (path, object key, document id). */
  @IsString()
  @MinLength(1)
  @MaxLength(2000)
  uri: string;

  /** Text content to classify. Production systems would pass a reference instead. */
  @IsString()
  content: string;
}

export class DiscoverBatchDto {
  @ValidateNested({ each: true })
  @Type(() => DiscoverAssetDto)
  @ArrayMinSize(1)
  @ArrayMaxSize(500)
  assets: DiscoverAssetDto[];
}

export class ListAssetsQuery {
  @IsOptional()
  @IsIn(['none', 'low', 'medium', 'high'])
  sensitivity?: 'none' | 'low' | 'medium' | 'high';

  @IsOptional()
  @IsIn(['pending', 'classified', 'failed'])
  status?: 'pending' | 'classified' | 'failed';

  @IsOptional()
  @IsString()
  source?: string;

  /** Only assets that contain this finding type, e.g. credit_card. */
  @IsOptional()
  @Matches(/^[a-z0-9_]{1,30}$/)
  type?: string;

  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(1)
  @Max(200)
  limit = 50;

  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(0)
  offset = 0;
}
