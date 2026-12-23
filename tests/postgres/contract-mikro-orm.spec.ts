/**
 * The OutboxStore and OutboxInboxStore contracts (`@nestjs/outbox/testing`) on PostgresOutboxStore through
 * fromMikroOrm() on PostgreSQL, races included, with the EntityManager em.transactional() hands its callback as the
 * application's transaction.
 */
import { describeContract, mikroOrmClient, testDatabase } from './support.js';

const { database, reason } = await testDatabase('store_contract_mikro_orm');

describeContract(`PostgresOutboxStore through ${mikroOrmClient.name} on PostgreSQL`, async () => (database ? mikroOrmClient.open(database.url) : null), 'nest_outbox', reason);
