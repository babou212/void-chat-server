package org.voidchat.common.idempotency

import arrow.core.getOrElse
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitSingle
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.kafka.CONSUMER_TEST_MIGRATIONS
import org.voidchat.common.kafka.ConsumerTestApplication
import org.voidchat.common.kafka.NO_OUTBOX_RELAY
import org.voidchat.common.testing.TestInfra
import java.util.UUID
import kotlin.test.assertEquals

/** The versioned upsert against Postgres, on the consumer tests' versioned_entity table. */
@SpringBootTest(classes = [ConsumerTestApplication::class], properties = [CONSUMER_TEST_MIGRATIONS, NO_OUTBOX_RELAY])
class VersionedUpsertTest
    @Autowired
    constructor(
        private val db: DatabaseClient,
    ) {
        private val upsert =
            versionedUpsert("versioned_entity", keys = listOf("id"), columns = listOf("name")).getOrElse { error(it) }

        @Test
        fun `an older version does not overwrite a newer one, and a newer one does`() =
            runBlocking<Unit> {
                val id = UUID.randomUUID()

                val written =
                    listOf(
                        2L to "two",
                        1L to "one",
                        2L to "two again",
                        3L to "three",
                    ).map { (version, name) -> write(id, version, name) }

                assertEquals(listOf(true, false, false, true), written)
                assertEquals("three" to 3L, db.read(id))
            }

        @Test
        fun `events applied in any order leave the newest state`() =
            runBlocking<Unit> {
                val id = UUID.randomUUID()

                listOf(3L, 1L, 4L, 2L).forEach { version -> write(id, version, "v$version") }

                assertEquals("v4" to 4L, db.read(id))
            }

        private suspend fun write(
            id: UUID,
            version: Long,
            name: String,
        ): Boolean = db.upsertIfNewer(upsert, mapOf("id" to id, "name" to name, "version" to version))

        private suspend fun DatabaseClient.read(id: UUID): Pair<String, Long> =
            sql("SELECT name, version FROM versioned_entity WHERE id = :id")
                .bind("id", id)
                .map { row ->
                    checkNotNull(row.get("name", String::class.java)) to checkNotNull(row.get("version", Long::class.javaObjectType))
                }.awaitSingle()

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun infra(registry: DynamicPropertyRegistry) = TestInfra.register(registry, database = "versioned_upsert")
        }
    }
