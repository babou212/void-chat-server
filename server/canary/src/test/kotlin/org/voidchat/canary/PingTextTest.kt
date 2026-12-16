package org.voidchat.canary

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import org.junit.jupiter.api.DynamicTest
import org.junit.jupiter.api.DynamicTest.dynamicTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestFactory
import kotlin.test.assertEquals

class PingTextTest {
    /** One row of the table: [raw] text, and the trimmed text it is accepted as or the reason it is refused. */
    private data class Case(
        val name: String,
        val raw: String,
        val expected: Either<InvalidPingText, String>,
    )

    private val cases =
        listOf(
            Case("one character", "a", "a".right()),
            Case("surrounding whitespace is trimmed", "  \t hello \r\n ", "hello".right()),
            Case("a newline inside is kept", "line one\nline two", "line one\nline two".right()),
            Case("exactly 200 code points", "a".repeat(200), "a".repeat(200).right()),
            Case("200 code points once trimmed", "  " + "a".repeat(200) + "\n", "a".repeat(200).right()),
            Case("an emoji is one code point, so 200 fit", WAVE.repeat(200), WAVE.repeat(200).right()),
            Case("a zero-width joiner is a format character, not a control", TECHNOLOGIST, TECHNOLOGIST.right()),
            Case("empty", "", InvalidPingText.Empty.left()),
            Case("only whitespace", " \t\r\n ", InvalidPingText.Empty.left()),
            Case("201 code points", "a".repeat(201), InvalidPingText.TooLong(201).left()),
            Case("201 emoji", WAVE.repeat(201), InvalidPingText.TooLong(201).left()),
            Case("a carriage return inside", "line one\r\nline two", InvalidPingText.ControlCharacter(0x0D).left()),
            Case("a tab inside", "a\tb", InvalidPingText.ControlCharacter(0x09).left()),
            Case("NUL", "a\u0000b", InvalidPingText.ControlCharacter(0x00).left()),
            Case("a trailing NUL, which is not whitespace", "hello\u0000", InvalidPingText.ControlCharacter(0x00).left()),
            Case("DEL", "a\u007Fb", InvalidPingText.ControlCharacter(0x7F).left()),
            Case("a C1 control", "a\u0085b", InvalidPingText.ControlCharacter(0x85).left()),
        )

    @TestFactory
    fun `validatePingText`(): List<DynamicTest> =
        cases.map { case ->
            dynamicTest(case.name) { assertEquals(case.expected.map(::PingText), validatePingText(case.raw)) }
        }

    @Test
    fun `every refusal is a 400 invalid_text problem that says what is wrong`() {
        val refusals = listOf(InvalidPingText.Empty, InvalidPingText.TooLong(201), InvalidPingText.ControlCharacter(0x09))

        assertEquals(
            refusals.map { 400 to CanaryErrorCodes.INVALID_TEXT },
            refusals.map { it.toProblem().problem }.map { it.status to it.code },
        )
        assertEquals(
            listOf(
                "The text is empty or only whitespace.",
                "The text has 201 characters; at most 200 are allowed.",
                "The text contains the control character U+0009; only newlines are allowed.",
            ),
            refusals.map { it.toProblem().problem.detail },
        )
    }

    private companion object {
        /** Woman, zero-width joiner, laptop: three code points that render as one emoji. */
        const val TECHNOLOGIST = "\uD83D\uDC69\u200D\uD83D\uDCBB"
    }
}
