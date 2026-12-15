package org.voidchat.common.idempotency

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.awaitRowsUpdated

/** Why a versioned upsert cannot be built from its table description. */
sealed interface UpsertError {
    /** Names are plain lower-case SQL identifiers, which need no quoting. */
    data class InvalidIdentifier(
        val name: String,
    ) : UpsertError

    /** A row is found by its keys; there must be at least one. */
    data object NoKeys : UpsertError

    /** A column is named twice among the keys, the columns and the version. */
    data class RepeatedColumn(
        val name: String,
    ) : UpsertError
}

private val identifier = Regex("[a-z_][a-z0-9_]{0,62}")

/**
 * SQL that writes a row only if it is newer than the one stored, which is how a consumer applies an event that
 * carries its entity's full state and version: a stale or repeated event changes nothing, whatever order events
 * arrive in. Preferred to `ProcessedEvents.once` whenever the event carries a version.
 *
 * The row is inserted when no row has its [keys]; otherwise [columns] and [version] are overwritten only if the
 * stored version is lower. Parameters are named after the columns (`:name`), keys and version included; see
 * [upsertIfNewer].
 */
fun versionedUpsert(
    table: String,
    keys: List<String>,
    columns: List<String>,
    version: String = "version",
): Either<UpsertError, String> =
    either {
        val all = keys + columns + version
        (listOf(table) + all).forEach { name -> ensure(identifier.matches(name)) { UpsertError.InvalidIdentifier(name) } }
        ensure(keys.isNotEmpty()) { UpsertError.NoKeys }
        all
            .groupingBy { it }
            .eachCount()
            .filterValues { it > 1 }
            .keys
            .firstOrNull()
            ?.let { raise(UpsertError.RepeatedColumn(it)) }
        val updated = columns + version
        "INSERT INTO $table (${all.joinToString()}) VALUES (${all.joinToString { ":$it" }}) " +
            "ON CONFLICT (${keys.joinToString()}) DO UPDATE SET ${updated.joinToString { "$it = EXCLUDED.$it" }} " +
            "WHERE $table.$version < EXCLUDED.$version"
    }

/**
 * Runs a [versionedUpsert] with [values] by column name, and returns whether it wrote the row: false when the stored
 * row's version was the same or higher. A null value is given as `Parameter.empty(type)`.
 */
suspend fun DatabaseClient.upsertIfNewer(
    sql: String,
    values: Map<String, Any>,
): Boolean = sql(sql).bindValues(values).fetch().awaitRowsUpdated() > 0
