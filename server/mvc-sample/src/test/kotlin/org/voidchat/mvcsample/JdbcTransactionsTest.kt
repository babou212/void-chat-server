package org.voidchat.mvcsample

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionSynchronizationManager
import javax.sql.DataSource
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * `@Transactional` in a servlet service that also has the outbox relay's R2DBC pool: the chassis's JDBC transaction
 * manager is the one it finds, with no exclusion in the service's configuration, and the R2DBC one stays for whatever
 * runs reactively.
 */
@SpringBootTest(classes = [MvcSampleApplication::class, JdbcTransactionsTest.TransactionProbe::class])
class JdbcTransactionsTest
    @Autowired
    constructor(
        private val probe: TransactionProbe,
        private val reactiveTransactionManagers: List<ReactiveTransactionManager>,
    ) {
        /** What a method saw of its transaction. */
        data class Seen(
            val active: Boolean,
            val onServiceDataSource: Boolean,
        )

        /** A bean with a `@Transactional` method, as a service has. */
        @Transactional
        class TransactionProbe(
            private val dataSource: DataSource,
        ) {
            fun seen(): Seen =
                Seen(
                    active = TransactionSynchronizationManager.isActualTransactionActive(),
                    onServiceDataSource = TransactionSynchronizationManager.hasResource(dataSource),
                )
        }

        @Test
        fun `a Transactional method runs in a JDBC transaction on the service's DataSource`() {
            assertEquals(Seen(active = true, onServiceDataSource = true), probe.seen())
        }

        @Test
        fun `the relay's pool keeps its reactive transaction manager`() {
            assertEquals(1, reactiveTransactionManagers.size)
        }

        companion object {
            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerInfra(registry)
        }
    }
