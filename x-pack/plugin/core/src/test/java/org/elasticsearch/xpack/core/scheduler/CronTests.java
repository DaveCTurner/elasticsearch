/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.scheduler;

import org.elasticsearch.test.ESTestCase;

import java.time.Instant;

import static org.hamcrest.Matchers.hasItem;

/** Tests cron field validation and UTC firing times. */
public class CronTests extends ESTestCase {

    public void testNearestWeekday() {
        var cron = new Cron("0 0 0 15W * ?");

        // February 15 is a Sunday, so the schedule fires the following Monday.
        assertNextTime(cron, "2026-02-01T00:00:00Z", "2026-02-16T00:00:00Z");
        assertNextTime(cron, "2026-02-15T23:59:59.999Z", "2026-02-16T00:00:00Z");
        assertNextTime(cron, "2026-02-16T00:00:00Z", "2026-03-16T00:00:00Z");
        assertNextTime(cron, "2026-02-17T00:00:00Z", "2026-03-16T00:00:00Z");

        // August 15 is a Saturday, so the schedule fires the preceding Friday.
        assertNextTime(cron, "2026-08-01T00:00:00Z", "2026-08-14T00:00:00Z");
    }

    public void testNearestWeekdaySkipsShortMonth() {
        assertNextTime(new Cron("0 0 0 31W * ?"), "2026-02-01T00:00:00Z", "2026-03-31T00:00:00Z");
    }

    public void testNearestWeekdayRejectsDayOfMonthLists() {
        assertInvalidExpressions("0 0 0 15W,20 * ?", "0 0 0 1W,15W * ?");
        assertTrue(Cron.isValid("0 0 0 15W * ?"));
        assertNextTime(new Cron("0 0 0 15,20 * ?"), "2026-02-15T00:00:00Z", "2026-02-20T00:00:00Z");
    }

    public void testNthWeekdayRejectsDayOfWeekLists() {
        assertInvalidExpressions("0 0 0 ? * MON#2,FRI", "0 0 0 ? * FRI,MON#2", "0 0 0 ? * MON#2,FRI#3");
        assertNextTime(new Cron("0 0 0 ? * MON#2"), "2026-02-03T00:00:00Z", "2026-02-09T00:00:00Z");
        assertNextTime(new Cron("0 0 0 ? * MON,FRI"), "2026-02-03T00:00:00Z", "2026-02-06T00:00:00Z");
    }

    public void testDayNumbersWithModifiersMustBeInRange() {
        assertInvalidExpressions("0 0 0 0W * ?", "0 0 0 32W * ?", "0 0 0 ? * 0#2", "0 0 0 ? * 8#2");
        assertNextTime(new Cron("0 0 0 15W * ?"), "2026-02-01T00:00:00Z", "2026-02-16T00:00:00Z");
        assertNextTime(new Cron("0 0 0 ? * 2#2"), "2026-02-03T00:00:00Z", "2026-02-09T00:00:00Z");
        assertNextTime(new Cron("0 0 0 ? * MON#2"), "2026-02-03T00:00:00Z", "2026-02-09T00:00:00Z");
    }

    public void testUnspecifiedDayRejectsLists() {
        assertInvalidExpressions("0 0 0 * * ?,MON", "0 0 0 ?,15 * MON");
        assertNextTime(new Cron("0 0 0 ? * MON"), "2026-02-01T00:00:00Z", "2026-02-02T00:00:00Z");
        assertNextTime(new Cron("0 0 0 15 * ?"), "2026-02-01T00:00:00Z", "2026-02-15T00:00:00Z");
    }

    public void testBareLRequiresADayField() {
        assertInvalidExpressions("L 0 0 * * ?", "0 L 0 * * ?", "0 0 L * * ?", "0 0 0 * L ?", "0 0 0 * * ? L");
        assertNextTime(new Cron("0 0 0 L * ?"), "2026-02-01T00:00:00Z", "2026-02-28T00:00:00Z");
        assertNextTime(new Cron("0 0 0 ? * L"), "2026-02-01T00:00:00Z", "2026-02-07T00:00:00Z");
    }

    public void testLastDayOffsetRequiresDigits() {
        assertInvalidExpressions("0 0 0 L-W * ?", "0 0 0 L- * ?");
        assertTrue(Cron.isValid("0 0 0 LW * ?"));
        assertTrue(Cron.isValid("0 0 0 L-3W * ?"));
        assertTrue(Cron.isValid("0 0 0 L-0W * ?"));
        assertNextTime(new Cron("0 0 0 L-0 * ?"), "2026-02-01T00:00:00Z", "2026-02-28T00:00:00Z");
    }

    public void testImpossibleDateHasNoNextTime() {
        var cron = new Cron("0 0 0 31 FEB ?");
        assertEquals(-1L, cron.getNextValidTimeAfter(Instant.parse("2026-01-01T00:00:00Z").toEpochMilli()));
    }

    public void testLeapDaySkipsNonLeapYears() {
        assertNextTime(new Cron("0 0 0 29 FEB ?"), "2026-01-01T00:00:00Z", "2028-02-29T00:00:00Z");
    }

    public void testRejectsUnrecognizedNumericSuffix() {
        assertFalse(Cron.isValid("5abc 0 0 * * ?"));
        assertNextTime(new Cron("5 0 0 * * ?"), "2026-02-01T00:00:00Z", "2026-02-01T00:00:05Z");
    }

    public void testNumericValuesCannotActAsSpecialTokens() {
        assertInvalidExpressions("99-200 0 0 * * ?", "0 0 0 1 99-40 ?", "0 0 0 98 * *", "0 0 0 * * 98", "0 0 0 98 * ?");
        assertNextTime(new Cron("* 0 0 * * ?"), "2026-02-01T00:00:00Z", "2026-02-01T00:00:01Z");
        assertNextTime(new Cron("0 0 0 ? * *"), "2026-02-01T00:00:00Z", "2026-02-02T00:00:00Z");
    }

    public void testYears98And99AreLiteralYears() {
        assertNextTime(new Cron("0 0 0 1 JAN ? 98-99"), "0097-01-01T00:00:00Z", "0098-01-01T00:00:00Z");
        for (int year : new int[] { 98, 99 }) {
            var cron = new Cron("0 0 0 1 JAN ? " + year);
            assertNextTime(cron, "0097-01-01T00:00:00Z", "00" + year + "-01-01T00:00:00Z");
            assertThat(cron.getExpressionSummary().lines().toList(), hasItem("years: " + year));
        }
    }

    public void testYearFieldSpecialTokens() {
        assertNextTime(new Cron("0 0 0 1 JAN ? *"), "0097-01-01T00:00:00Z", "1970-01-01T00:00:00Z");
        assertInvalidExpressions("0 0 0 1 JAN ? ?");
    }

    public void testRejectsNonAsciiLetters() {
        assertInvalidExpressions("0 0 0 ? * ſun");
        assertTrue(Cron.isValid("0 0 0 ? * sun"));
    }

    public void testRejectsNonAsciiDigits() {
        assertInvalidExpressions("*/٥ 0 0 * * ?", "5-٩ 0 0 * * ?");
        assertTrue(Cron.isValid("*/5 0 0 * * ?"));
        assertTrue(Cron.isValid("5-9 0 0 * * ?"));
    }

    public void testLargeStepDoesNotOverflow() {
        var cron = new Cron("1/2147483647 0 0 * * ?");
        assertNextTime(cron, "2026-02-01T00:00:00Z", "2026-02-01T00:00:01Z");
        assertNextTime(cron, "2026-02-01T00:00:01Z", "2026-02-02T00:00:01Z");
    }

    public void testReversedSecondsRangeWrapsAround() {
        var cron = new Cron("5-3 * * * * ?");
        Instant minute = Instant.parse("2026-02-01T00:00:00Z");
        Instant after = minute.minusSeconds(1);
        for (int second = 0; second <= 60; second++) {
            if (second == 4) {
                continue;
            }
            Instant expected = minute.plusSeconds(second);
            assertEquals("next firing after " + after, expected, Instant.ofEpochMilli(cron.getNextValidTimeAfter(after.toEpochMilli())));
            after = expected;
        }
    }

    public void testRejectsEmptyListEntries() {
        assertInvalidExpressions(", 0 0 * * ?", "5,,10 0 0 * * ?", ",5 0 0 * * ?", "5, 0 0 * * ?", "0 0 0 * * ? ,");
        assertNextTime(new Cron("5,10 0 0 * * ?"), "2026-02-01T00:00:05Z", "2026-02-01T00:00:10Z");
        assertTrue(Cron.isValid("0 0 0 ? * MON,FRI"));
    }

    public void testBareWildcardRejectsLists() {
        assertInvalidExpressions("*,5 0 0 * * ?", "5,* 0 0 * * ?", "0 0 0 ? * *,MON");
        assertNextTime(new Cron("* 0 0 * * ?"), "2026-02-01T00:00:00Z", "2026-02-01T00:00:01Z");
        assertNextTime(new Cron("*/5 0 0 * * ?"), "2026-02-01T00:00:00Z", "2026-02-01T00:00:05Z");
        assertNextTime(new Cron("/5 0 0 * * ?"), "2026-02-01T00:00:00Z", "2026-02-01T00:00:05Z");
        assertNextTime(new Cron("*/5,3 0 0 * * ?"), "2026-02-01T00:00:00Z", "2026-02-01T00:00:03Z");
    }

    public void testRejectsExtraFields() {
        assertInvalidExpressions("0 0 0 * * ? 2030 extra", "0 0 0 * * ? 2030 extra junk");
        assertTrue(Cron.isValid("0 0 0 * * ?"));
        assertTrue(Cron.isValid("0 0 0 * * ? 2030 \t"));
    }

    public void testRejectsTrailingDataInFieldEntries() {
        assertInvalidExpressions("0 0 0 ? * MONX", "5-10-15 0 0 * * ?", "0 0 0 15W/2 * ?", "0 0 0 1-5W * ?", "0 0 0 ? * FRI,MONX");
    }

    public void testValidFieldEntriesWithModifiers() {
        for (String expression : new String[] {
            "0 0 0 ? * MON",
            "0 0 0 ? JAN-MAR MON-FRI",
            "0 0 0 ? * FRIL",
            "0 0 0 ? * FRI#02",
            "0 0 0 ? * 6#02",
            "0 0 0 L-10 * ?",
            "0 0 0 L-10W * ?",
            "0 0 0 15W * ?",
            "0 0 0 1-5 * ?",
            "5-10,15 0 0 * * ?",
            "*/010 0 0 * * ?",
            "5-25/10 0 0 * * ?" }) {
            assertTrue(expression, Cron.isValid(expression));
        }
    }

    public void testRejectsNonPositiveSteps() {
        assertInvalidExpressions(
            "*/-5 0 0 * * ?",
            "*/0 0 0 * * ?",
            "/0 0 0 * * ?",
            "5/0 0 0 * * ?",
            "5-10/0 0 0 * * ?",
            "0 0 0 ? * MON-FRI/0",
            "0 0 0 * * ? */0"
        );
        assertTrue(Cron.isValid("* 0 0 * * ?"));
        assertTrue(Cron.isValid("*/5 0 0 * * ?"));
        assertTrue(Cron.isValid("5/2 0 0 * * ?"));
        assertTrue(Cron.isValid("5-10/2 0 0 * * ?"));
    }

    private static void assertNextTime(Cron cron, String after, String expected) {
        long nextTime = cron.getNextValidTimeAfter(Instant.parse(after).toEpochMilli());
        assertEquals(cron.expression() + " after " + after, Instant.parse(expected), Instant.ofEpochMilli(nextTime));
    }

    private static void assertInvalidExpressions(String... expressions) {
        for (String expression : expressions) {
            assertFalse(expression, Cron.isValid(expression));
        }
    }
}
