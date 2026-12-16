package org.voidchat.common.events

/**
 * The Kafka topics: the spec's topic table ("Kafka topics"), plus the canary's. The key of each is given below;
 * payloads are the protobuf messages in shared/proto. Topics are declared, never created by a produce.
 */
object Topics {
    /** Key: user id. Written by identity, through the outbox. */
    const val IDENTITY_EVENTS = "identity.events"

    /** Key: user id. Written by user, through the outbox. */
    const val USER_EVENTS = "user.events"

    /** Key: guild id. Written by guild, through the outbox. */
    const val GUILD_EVENTS = "guild.events"

    /** Key: channel id. Written by messaging, through the outbox. */
    const val MESSAGE_EVENTS = "message.events"

    /** Key: guild id, or channel id for calls. Written by voice directly: it has no database. */
    const val VOICE_EVENTS = "voice.events"

    /** Key: upload id. Written by media, through the outbox. */
    const val MEDIA_EVENTS = "media.events"

    /** Key: guild id. Written by moderation, through the outbox. */
    const val MODERATION_EVENTS = "moderation.events"

    /** Key: app id. Written by apps, through the outbox. */
    const val APPS_EVENTS = "apps.events"

    /** Key: user id. Written by gateway directly. */
    const val GATEWAY_SESSIONS = "gateway.sessions"

    /** No key: fanout picks the partition, one per gateway node. */
    const val GATEWAY_INBOX = "gateway.inbox"

    /** Key: user id. Written by presence directly; may lose records. */
    const val PRESENCE_EVENTS = "presence.events"

    /** Key: channel or user id. Written directly by messaging and voice; may lose records. */
    const val EPHEMERAL_EVENTS = "ephemeral.events"

    /**
     * Key: user id. Written by the canary service, through the outbox. Not in the spec's table: it carries the step-0
     * spine's ping and, later, the send-to-deliver probe.
     */
    const val CANARY_EVENTS = "canary.events"
}
