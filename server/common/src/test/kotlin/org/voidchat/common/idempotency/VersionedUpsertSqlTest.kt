package org.voidchat.common.idempotency

import arrow.core.left
import arrow.core.right
import kotlin.test.Test
import kotlin.test.assertEquals

class VersionedUpsertSqlTest {
    @Test
    fun `the upsert inserts, or overwrites only an older version`() {
        assertEquals(
            (
                "INSERT INTO member (guild_id, user_id, nick, roles, version) " +
                    "VALUES (:guild_id, :user_id, :nick, :roles, :version) " +
                    "ON CONFLICT (guild_id, user_id) " +
                    "DO UPDATE SET nick = EXCLUDED.nick, roles = EXCLUDED.roles, version = EXCLUDED.version " +
                    "WHERE member.version < EXCLUDED.version"
            ).right(),
            versionedUpsert("member", keys = listOf("guild_id", "user_id"), columns = listOf("nick", "roles")),
        )
    }

    @Test
    fun `the version column can be named, and there may be no other column`() {
        assertEquals(
            (
                "INSERT INTO seen (id, rev) VALUES (:id, :rev) ON CONFLICT (id) DO UPDATE SET rev = EXCLUDED.rev " +
                    "WHERE seen.rev < EXCLUDED.rev"
            ).right(),
            versionedUpsert("seen", keys = listOf("id"), columns = emptyList(), version = "rev"),
        )
    }

    @Test
    fun `names that would need quoting, a missing key and a repeated column are refused`() {
        assertEquals(
            listOf(
                UpsertError.InvalidIdentifier("Member").left(),
                UpsertError.InvalidIdentifier("nick; DROP TABLE member").left(),
                UpsertError.NoKeys.left(),
                UpsertError.RepeatedColumn("id").left(),
                UpsertError.RepeatedColumn("version").left(),
            ),
            listOf(
                versionedUpsert("Member", listOf("id"), listOf("nick")),
                versionedUpsert("member", listOf("id"), listOf("nick; DROP TABLE member")),
                versionedUpsert("member", emptyList(), listOf("nick")),
                versionedUpsert("member", listOf("id"), listOf("id", "nick")),
                versionedUpsert("member", listOf("id"), listOf("version")),
            ),
        )
    }
}
