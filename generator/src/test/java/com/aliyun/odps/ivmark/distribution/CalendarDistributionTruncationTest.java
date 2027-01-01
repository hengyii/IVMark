// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.distribution;

import com.aliyun.odps.ivmark.random.RandomNumberStreamImpl;
import org.testng.annotations.Test;

import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.SALES;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.UNIFORM;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class CalendarDistributionTruncationTest
{
    @Test
    public void testTruncatedSamplingStaysInWindow()
    {
        RandomNumberStreamImpl stream = new RandomNumberStreamImpl(1, 100000);
        for (int i = 0; i < 100000; i++) {
            int day = CalendarDistribution.pickRandomDayOfYear(SALES, stream, 89);
            assertTrue(day >= 1 && day <= 89, "day out of window: " + day);
        }
    }

    @Test
    public void testWeightSumForDayRange()
    {
        int full = CalendarDistribution.getWeightSumForDayRange(UNIFORM, 1, 366);
        int q1 = CalendarDistribution.getWeightSumForDayRange(UNIFORM, 1, 90);
        int rest = CalendarDistribution.getWeightSumForDayRange(UNIFORM, 91, 366);
        assertEquals(q1 + rest, full);
        assertTrue(q1 > 0);
    }

    @Test
    public void testTruncatedSamplingPreservesSeasonalShape()
    {
        // within the window, relative weights must match the distribution file
        RandomNumberStreamImpl stream = new RandomNumberStreamImpl(2, 200000);
        int[] counts = new int[90];
        int samples = 200000;
        for (int i = 0; i < samples; i++) {
            counts[CalendarDistribution.pickRandomDayOfYear(SALES, stream, 89) - 1]++;
        }
        int total = CalendarDistribution.getWeightSumForDayRange(SALES, 1, 89);
        for (int day = 1; day <= 89; day += 11) {
            double expected = (double) CalendarDistribution.getWeightSumForDayRange(SALES, day, day) / total;
            double actual = (double) counts[day - 1] / samples;
            assertTrue(Math.abs(actual - expected) < 0.01,
                    "day " + day + " expected " + expected + " actual " + actual);
        }
    }
}
