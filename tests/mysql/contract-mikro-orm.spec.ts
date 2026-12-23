/**
 * The OutboxStore and OutboxInboxStore contracts (`@nestjs/outbox/testing`) on MySqlOutboxStore through fromMikroOrm()
 * on MySQL, races included, with the EntityManager em.transactional() hands its callback as the application's
 * transaction.
 */
import { describeContract, mikroOrmClient, testDatabase } from './support.js';

const { database, reason } = await testDatabase('contract_mikro_orm');

describeContract(`MySqlOutboxStore through ${mikroOrmClient.name} on MySQL`, async () => (database ? mikroOrmClient.open(database.url) : null), 'nest_outbox', reason);
