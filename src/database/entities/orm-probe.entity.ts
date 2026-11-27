import { Entity, PrimaryKey, Property } from '@mikro-orm/decorators/legacy';

@Entity({ tableName: 'orm_probe' })
export class OrmProbe {
  @PrimaryKey()
  id!: number;

  @Property()
  name!: string;
}
