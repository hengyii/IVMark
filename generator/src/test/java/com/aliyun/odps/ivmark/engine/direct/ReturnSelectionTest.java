// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.engine.direct;

import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.CancellationException;

import static org.testng.Assert.*;

/** Independent combinatorial references; statistical moments are NOT certification. */
public class ReturnSelectionTest
{
    private static final String IDENTITY = "store/channel/cohort:2026-01-01T00:00";

    @Test
    public void exhaustiveSmallRankSelectAndCache()
    {
        for (int n = 0; n <= 10; n++) {
            for (int k = 0; k <= n; k++) {
                for (long seed = 0; seed < 5; seed++) {
                    assertTree(ReturnSelection.conditional(n, k, seed, IDENTITY, 0), n);
                    assertTree(ReturnSelection.conditional(n, k, seed, IDENTITY, 3), n);
                }
            }
        }
        for (int n : new int[] {31, 63, 64, 65, 127, 128, 129, 257, 1000}) {
            assertTree(new ReturnSelection(n, -17, IDENTITY), n);
        }
    }

    private static void assertTree(ReturnSelection tree, int n)
    {
        List<Long> returned = new ArrayList<>(), available = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            assertEquals(tree.rankReturned(i), (long) returned.size());
            assertEquals(tree.rankAvailable(i), (long) available.size());
            if (tree.selected(i)) { returned.add((long) i); }
            else { available.add((long) i); }
        }
        assertEquals(tree.size(), (long) n);
        assertEquals(tree.totalReturns(), (long) returned.size());
        assertEquals(tree.rankReturned(n), (long) returned.size());
        assertEquals(tree.rankAvailable(n), (long) available.size());
        for (int q = 0; q < returned.size(); q++) {
            long i = tree.selectReturned(q);
            assertEquals(i, returned.get(q).longValue());
            assertEquals(tree.rankReturned(i), (long) q);
            assertEquals(tree.rankReturned(i + 1), q + 1L);
        }
        for (int q = 0; q < available.size(); q++) {
            long i = tree.selectAvailable(q);
            assertEquals(i, available.get(q).longValue());
            assertEquals(tree.rankAvailable(i), (long) q);
            assertEquals(tree.rankAvailable(i + 1), q + 1L);
        }
        assertEquals(collect(tree.returnedIterator(0, n)), returned);
        assertEquals(collect(tree.availableIterator(0, n)), available);
        fails(IndexOutOfBoundsException.class, () -> tree.selectReturned(-1));
        fails(IndexOutOfBoundsException.class, () -> tree.selectAvailable(-1));
        fails(IndexOutOfBoundsException.class, () -> tree.selectReturned(tree.totalReturns()));
        fails(IndexOutOfBoundsException.class, () -> tree.selectAvailable(n - tree.totalReturns()));
    }

    @Test
    public void exactBinomialTickets()
    {
        // Every equiprobable ticket, not empirical frequencies over pseudorandom seeds.
        for (int n = 0; n <= 4; n++) {
            int domain = BigInteger.TEN.pow(n).intValueExact();
            int[] count = new int[n + 1];
            for (int ticket = 0; ticket < domain; ticket++) {
                count[(int) ReturnSelection.binomialTicket(n, BigInteger.valueOf(ticket))]++;
            }
            for (int k = 0; k <= n; k++) {
                assertEquals(BigInteger.valueOf(count[k]), choose(n, k).multiply(BigInteger.valueOf(9).pow(n - k)));
            }
        }
        for (int n : new int[] {64, 127, 128}) {
            BigInteger prefix = BigInteger.ZERO;
            for (int k = 0; k <= n; k++) {
                BigInteger weight = choose(n, k).multiply(BigInteger.valueOf(9).pow(n - k));
                assertEquals(ReturnSelection.binomialTicket(n, prefix), (long) k);
                assertEquals(ReturnSelection.binomialTicket(n, prefix.add(weight).subtract(BigInteger.ONE)), (long) k);
                prefix = prefix.add(weight);
            }
            assertEquals(prefix, BigInteger.TEN.pow(n));
        }
    }

    @Test
    public void exactHypergeometricTickets()
    {
        for (int n = 0; n <= 10; n++) {
            int l = n / 2;
            for (int k = 0; k <= n; k++) {
                int[] count = new int[k + 1];
                int denominator = choose(n, l).intValueExact();
                for (int ticket = 0; ticket < denominator; ticket++) {
                    count[(int) ReturnSelection.hypergeometricTicket(n, k, l, BigInteger.valueOf(ticket))]++;
                }
                for (int x = 0; x <= k; x++) {
                    assertEquals(BigInteger.valueOf(count[x]), choose(k, x).multiply(choose(n - k, l - x)));
                }
            }
        }
        // Near-long margins exercise overflow-free n-k-l+x and exact support inversion.
        long n = Long.MAX_VALUE, k = n - 2, l = n - 3;
        BigInteger prefix = BigInteger.ZERO;
        for (long x = n - 5; x <= n - 3; x++) {
            BigInteger weight = choose(k, x).multiply(choose(n - k, l - x));
            assertEquals(ReturnSelection.hypergeometricTicket(n, k, l, prefix), x);
            assertEquals(ReturnSelection.hypergeometricTicket(n, k, l, prefix.add(weight).subtract(BigInteger.ONE)), x);
            prefix = prefix.add(weight);
        }
        assertEquals(prefix, choose(n, l));
    }

    @Test
    public void exactUniformLeafMasks()
    {
        for (int n = 0; n <= 6; n++) {
            int possibilities = factorial(n).intValueExact();
            final int length = n;
            for (int k = 0; k <= n; k++) {
                Map<Long, Integer> frequency = new HashMap<>();
                for (int ticket = 0; ticket < possibilities; ticket++) {
                    final int encoded = ticket;
                    ReturnSelection.RandomStream random = new ReturnSelection.RandomStream(0) {
                        private int value = encoded;
                        private int remaining = length;
                        @Override
                        long bounded(long bound)
                        {
                            // Consume mixed-radix choices for skipped forced decisions too.
                            while (remaining > bound) { value /= remaining--; }
                            long result = value % bound;
                            value /= (int) bound;
                            remaining--;
                            return result;
                        }
                    };
                    long mask = ReturnSelection.leafMask(n, k, random);
                    assertEquals(Long.bitCount(mask), k);
                    assertEquals(mask & ~ReturnSelection.lowMask(n), 0L);
                    frequency.put(mask, frequency.containsKey(mask) ? frequency.get(mask) + 1 : 1);
                }
                assertEquals(frequency.size(), choose(n, k).intValueExact());
                int expected = possibilities / choose(n, k).intValueExact();
                for (int actual : frequency.values()) { assertEquals(actual, expected); }
            }
        }
    }

    @Test
    public void certifiedIntervalsAgainstExactPmfAndEnvelope()
    {
        for (int n = 1; n <= 36; n++) {
            ReturnSelection.Distribution d = ReturnSelection.Distribution.binomial(n);
            BigInteger modeWeight = choose(n, d.mode).multiply(BigInteger.valueOf(9).pow(n - (int) d.mode));
            for (int x = 0; x <= n; x++) {
                BigInteger weight = choose(n, x).multiply(BigInteger.valueOf(9).pow(n - x));
                assertDoubleContains(d.doubleLogRatio(x).expProbability(), weight, modeWeight);
                assertEnvelope(d, x, weight, modeWeight);
            }
        }
        for (int n = 1; n <= 18; n++) {
            for (int k = 0; k <= n; k++) {
                for (int l = 0; l <= n; l++) {
                    ReturnSelection.Distribution d = ReturnSelection.Distribution.hypergeometric(n, k, l);
                    BigInteger modeWeight = choose(k, d.mode).multiply(choose(n - k, l - d.mode));
                    for (long x = d.lo; x <= d.hi; x++) {
                        BigInteger weight = choose(k, x).multiply(choose(n - k, l - x));
                        assertDoubleContains(d.doubleLogRatio(x).expProbability(), weight, modeWeight);
                        assertEnvelope(d, x, weight, modeWeight);
                    }
                }
            }
        }
    }

    private static void assertEnvelope(ReturnSelection.Distribution d, long x, BigInteger numerator, BigInteger denominator)
    {
        long b = Math.abs(x - d.mode) / d.width;
        assertTrue(numerator.shiftLeft((int) b).compareTo(denominator) <= 0, "Envelope exceeded target mode bound");
    }

    @Test(timeOut = 60000)
    public void highPrecisionCertificationAndAmbiguity()
    {
        // Audit the fast-path decimal constant against the independently bounded
        // Machin/atanh construction, rather than trusting its printed digits.
        BigDecimal fastLo = new BigDecimal(Math.nextDown(0.91893853320467274178));
        BigDecimal fastHi = new BigDecimal(Math.nextUp(0.91893853320467274178));
        assertTrue(fastLo.compareTo(ReturnSelection.Certified.HALF_LOG_2_PI.lo) <= 0);
        assertTrue(fastHi.compareTo(ReturnSelection.Certified.HALF_LOG_2_PI.hi) >= 0);
        for (long[] parameters : new long[][] {{1000, -1, 0}, {1000, 311, 501}, {513, 300, 256}}) {
            ReturnSelection.Distribution d = parameters[1] < 0 ? ReturnSelection.Distribution.binomial(parameters[0]) :
                    ReturnSelection.Distribution.hypergeometric(parameters[0], parameters[1], parameters[2]);
            for (long x : new long[] {d.lo, d.mode, Math.min(d.hi, d.mode + 1), d.hi}) {
                BigInteger[] ratio = exactRatio(d, x);
                assertBigContains(d.bigLogRatio(x).expProbability(), ratio[0], ratio[1]);
            }
        }
        ReturnSelection.Distribution d = ReturnSelection.Distribution.binomial(1000);
        long x = 110;
        BigInteger[] ratio = exactRatio(d, x);
        long prefix = ratio[0].shiftLeft(53).divide(ratio[1]).longValueExact();
        // The first 53 bits straddle the true acceptance threshold. Refine the
        // SAME uniform, not a replacement random draw. Low/high extensions differ.
        assertTrue(d.accept(x, 0, scripted(prefix << 11, 0, 0, 0)));
        assertFalse(d.accept(x, 0, scripted(prefix << 11, -1, -1, -1)));
        ReturnSelection.Distribution enormous = ReturnSelection.Distribution.binomial(Long.MAX_VALUE);
        fails(ArithmeticException.class, () -> enormous.accept(Long.MAX_VALUE, 0, scripted(0, 0, 0, 0)));
        ReturnSelection.BInterval log = enormous.bigLogRatio(enormous.mode + 1);
        assertTrue(log.hi.subtract(log.lo).compareTo(new BigDecimal("1e-50")) < 0);
    }

    @Test(timeOut = 60000)
    public void unresolvedRationalThresholdFailsClosed()
    {
        ReturnSelection.Distribution distribution = ReturnSelection.Distribution.hypergeometric(129, 1, 64);
        BigInteger ticket = BigInteger.valueOf(64).shiftLeft(245).divide(BigInteger.valueOf(65));
        fails(ArithmeticException.class, () -> distribution.accept(1, 0, uniformTicket(ticket)));
        assertTrue(distribution.accept(1, 0, uniformTicket(ticket.subtract(BigInteger.ONE))));
        assertFalse(distribution.accept(1, 0, uniformTicket(ticket.add(BigInteger.ONE))));
    }

    private static ReturnSelection.RandomStream uniformTicket(BigInteger ticket)
    {
        BigInteger mask = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
        return scripted(ticket.shiftRight(192).longValue() << 11,
                ticket.shiftRight(128).and(mask).longValue(),
                ticket.shiftRight(64).and(mask).longValue(), ticket.and(mask).longValue());
    }

    @Test(timeOut = 60000)
    public void exactLongDomainAdjacentRatios()
    {
        for (long n : new long[] {133333344, (1L << 53) - 1, 1L << 53, (1L << 53) + 1, Long.MAX_VALUE}) {
            ReturnSelection.Distribution b = ReturnSelection.Distribution.binomial(n);
            BigInteger numerator = BigInteger.valueOf(n - b.mode);
            BigInteger denominator = BigInteger.valueOf(b.mode).add(BigInteger.ONE).multiply(BigInteger.valueOf(9));
            assertBigContains(b.bigLogRatio(b.mode + 1).expProbability(), numerator, denominator);
            for (long k : new long[] {1, n / 10, n / 2, n - 1}) {
                ReturnSelection.Distribution h = ReturnSelection.Distribution.hypergeometric(n, k, n / 2);
                long t = h.mode;
                if (t < h.hi) {
                    BigInteger a = BigInteger.valueOf(k - t).multiply(BigInteger.valueOf(h.l - t));
                    BigInteger d = BigInteger.valueOf(t).add(BigInteger.ONE)
                            .multiply(BigInteger.valueOf((n - k) - (h.l - t)).add(BigInteger.ONE));
                    ReturnSelection.BInterval certified = h.bigLogRatio(t + 1);
                    assertBigContains(certified.expProbability(), a, d);
                    assertTrue(certified.hi.subtract(certified.lo).compareTo(new BigDecimal("1e-50")) < 0);
                }
            }
        }
    }

    @Test(timeOut = 60000)
    public void versionedGoldenVectors()
    {
        long[][] vectors = {
                {1000, 107, 54, 493, 500},
                {1000000, 100728, 50467, 498992, 500116},
                {100000000, 10000336, 5001004, 49991431, 50000916},
                {133333344, 13335956, 6669191, 66654843, 66668040},
                {Long.MAX_VALUE, 922337204089255789L, 461168601266449629L, 4611686026208927923L, 4611686017562767036L}};
        for (long[] v : vectors) {
            ReturnSelection tree = new ReturnSelection(v[0], 42, IDENTITY, false);
            assertEquals(tree.totalReturns(), v[1]);
            // Deliberately reverse the probe's query order and disable the cache.
            assertEquals(tree.selectAvailable((v[0] - v[1]) / 2), v[4]);
            assertEquals(tree.selectReturned(v[1] / 2), v[3]);
            assertEquals(tree.rankReturned(v[0] / 2), v[2]);
            assertEquals(tree.cachedNodes(), 0);
        }
        for (long seed = 0; seed < 4; seed++) {
            ReturnSelection tree = new ReturnSelection(133333344, seed, IDENTITY);
            long position = tree.selectReturned(tree.totalReturns() / 3);
            assertEquals(tree.rankReturned(position), tree.totalReturns() / 3);
        }
    }

    @Test
    public void unbiasedBoundedDrawAndRejectionBudget()
    {
        ReturnSelection.RandomStream rejected = scripted(-1, 0);
        assertEquals(rejected.bounded(3), 0L); // 2^63-1 cannot be accepted for bound 3.
        assertEquals(rejected.bounded(1), 0L);
        ReturnSelection.RandomStream random = new ReturnSelection.RandomStream(123);
        for (long bound : new long[] {1, 2, 3, 64, 65, 1000, 1L << 62, Long.MAX_VALUE}) {
            for (int i = 0; i < 50; i++) {
                long value = random.bounded(bound);
                assertTrue(value >= 0 && value < bound);
            }
        }
        assertEquals(scripted(-1, 0).below(BigInteger.valueOf(3)), BigInteger.ZERO);
        fails(IllegalArgumentException.class, () -> random.bounded(0));
        fails(IllegalArgumentException.class, () -> random.below(BigInteger.ZERO));
        ReturnSelection.RandomStream stuck = new ReturnSelection.RandomStream(0) {
            @Override long nextLong() { return -1; }
        };
        fails(IllegalStateException.class, () -> stuck.bounded(3));
        fails(IllegalStateException.class, () -> stuck.below(BigInteger.valueOf(3)));
        fails(IllegalStateException.class, () -> ReturnSelection.Distribution.binomial(1000).sample(scripted(0)));
    }

    @Test
    public void randomCounterExhaustion() throws ReflectiveOperationException
    {
        ReturnSelection.RandomStream stream = new ReturnSelection.RandomStream(0);
        java.lang.reflect.Field counter = ReturnSelection.RandomStream.class.getDeclaredField("counter");
        counter.setAccessible(true);
        counter.setLong(stream, Long.MAX_VALUE);
        fails(IllegalStateException.class, stream::nextLong);
    }

    @Test
    public void cacheEvictionOrderAndSeedIdentity()
    {
        int n = 1000;
        ReturnSelection cached = new ReturnSelection(n, 42, IDENTITY, 3);
        ReturnSelection uncached = new ReturnSelection(n, 42, IDENTITY, false);
        ReturnSelection reverse = new ReturnSelection(n, 42, IDENTITY, 1);
        ReturnSelection otherSeed = new ReturnSelection(n, 43, IDENTITY);
        ReturnSelection otherCohort = new ReturnSelection(n, 42, IDENTITY + "/different");
        assertEquals(cached.totalReturns(), uncached.totalReturns());
        boolean seedDiffers = false, identityDiffers = false;
        for (int i = n - 1; i >= 0; i--) {
            boolean value = cached.selected(i);
            assertEquals(value, uncached.selected(i));
            assertEquals(value, reverse.selected(i));
            assertEquals(cached.rankReturned(i), uncached.rankReturned(i));
            seedDiffers |= value != otherSeed.selected(i);
            identityDiffers |= value != otherCohort.selected(i);
        }
        assertTrue(seedDiffers);
        assertTrue(identityDiffers);
        assertTrue(cached.cachedNodes() <= 3);
        assertTrue(reverse.cachedNodes() <= 1);
        assertEquals(uncached.cachedNodes(), 0);
        assertEquals(collect(cached.returnedIterator(19, 941)), collect(uncached.returnedIterator(19, 941)));
    }

    @Test
    public void deleteCutoffAndCandidateIntervalCounts()
    {
        for (int n : new int[] {0, 1, 5, 17, 64, 65, 129}) {
            ReturnSelection tree = new ReturnSelection(n, 123, IDENTITY);
            List<Long> history = collect(tree.returnedIterator(0, n));
            List<Long> candidates = collect(tree.availableIterator(0, n));
            for (int cutoff = 0; cutoff <= n; cutoff++) {
                final int t = cutoff;
                long c = tree.rankAvailable(t);
                long historicalLive = history.stream().filter(i -> i >= t).count();
                assertEquals(tree.totalReturns() - tree.rankReturned(t), historicalLive);
                for (int s = 0; s <= candidates.size(); s++) {
                    for (int e = s; e <= candidates.size(); e++) {
                        long explicit = 0;
                        for (int q = s; q < e; q++) { if (candidates.get(q) >= t) { explicit++; } }
                        assertEquals(Math.max(0, e - Math.max(s, c)), explicit);
                        long nextStart = Math.max(e, c);
                        if (nextStart < candidates.size()) { assertTrue(tree.selectAvailable(nextStart) >= t); }
                    }
                }
            }
        }
    }

    @Test
    public void emptyFullOddAnd64BitBoundaries()
    {
        assertEquals(ReturnSelection.lowMask(0), 0L);
        assertEquals(ReturnSelection.lowMask(63), Long.MAX_VALUE);
        assertEquals(ReturnSelection.lowMask(64), -1L);
        for (long n : new long[] {0, 1, 63, 64, 65, 129, Long.MAX_VALUE}) {
            ReturnSelection empty = ReturnSelection.empty(n, 0, IDENTITY);
            ReturnSelection full = ReturnSelection.conditional(n, n, 0, IDENTITY, 0);
            assertEquals(empty.rankReturned(n), 0L);
            assertEquals(empty.rankAvailable(n), n);
            assertEquals(full.rankReturned(n), n);
            assertEquals(full.rankAvailable(n), 0L);
            if (n > 0) {
                assertFalse(empty.selected(n - 1));
                assertTrue(full.selected(n - 1));
                assertEquals(empty.selectAvailable(n - 1), n - 1);
                assertEquals(full.selectReturned(n - 1), n - 1);
                long from = Math.max(0, n - 3);
                assertEquals(collect(empty.availableIterator(from, n)), collect(full.returnedIterator(from, n)));
            }
            fails(IndexOutOfBoundsException.class, () -> empty.selected(n));
            fails(IndexOutOfBoundsException.class, () -> full.rankReturned(-1));
            fails(IndexOutOfBoundsException.class, () -> empty.selectReturned(0));
            fails(IndexOutOfBoundsException.class, () -> full.selectAvailable(0));
        }
        for (int k = 0; k <= 64; k++) {
            ReturnSelection tree = ReturnSelection.conditional(64, k, 73, IDENTITY, 0);
            assertTree(tree, 64);
        }
        fails(IllegalArgumentException.class, () -> new ReturnSelection(-1, 0, IDENTITY));
        fails(IllegalArgumentException.class, () -> new ReturnSelection(10, 0, null));
        fails(IllegalArgumentException.class, () -> new ReturnSelection(10, 0, IDENTITY, 4097));
        fails(IllegalArgumentException.class, () -> ReturnSelection.conditional(64, 65, 0, IDENTITY, 0));
        ReturnSelection tree = new ReturnSelection(64, 42, IDENTITY);
        fails(IndexOutOfBoundsException.class, () -> tree.rankAvailable(65));
        fails(IllegalArgumentException.class, () -> tree.returnedIterator(2, 1));
        PrimitiveIterator.OfLong none = tree.returnedIterator(0, 0);
        assertFalse(none.hasNext());
        fails(java.util.NoSuchElementException.class, none::nextLong);
    }

    @Test
    public void interruptionPreservesFlag()
    {
        ReturnSelection tree = new ReturnSelection(1000, 42, IDENTITY);
        PrimitiveIterator.OfLong iterator = tree.returnedIterator(0, 1000);
        Thread.currentThread().interrupt();
        try {
            fails(CancellationException.class, () -> new ReturnSelection(1000, 42, IDENTITY));
            fails(CancellationException.class, () -> tree.rankReturned(0));
            fails(CancellationException.class, () -> tree.selectAvailable(0));
            fails(CancellationException.class, iterator::hasNext);
            assertTrue(Thread.currentThread().isInterrupted());
        }
        finally { Thread.interrupted(); }
    }

    @Test(timeOut = 180000)
    public void largeDomainsAndColdProbe()
    {
        for (long n : new long[] {1000, 1000000, 100000000, 133333344, Long.MAX_VALUE}) { probe(n); }
        for (long[] margins : new long[][] {
                {Long.MAX_VALUE, 1, Long.MAX_VALUE / 2},
                {Long.MAX_VALUE, Long.MAX_VALUE - 1, Long.MAX_VALUE / 2},
                {Long.MAX_VALUE, Long.MAX_VALUE / 2, Long.MAX_VALUE / 2},
                {133333344, 1, 66666672}, {133333345, 133333344, 66666672}}) {
            for (long seed = 0; seed < 3; seed++) {
                long x = ReturnSelection.sampleHypergeometric(margins[0], margins[1], margins[2], new ReturnSelection.RandomStream(seed));
                assertTrue(x >= Math.max(0, margins[2] - (margins[0] - margins[1])) && x <= Math.min(margins[1], margins[2]));
            }
        }
    }

    /** Run this main in separate JVMs to check versioned output and cold startup. */
    public static void main(String[] args)
    {
        if (args.length == 0) {
            for (long n : new long[] {1000, 1000000, 100000000, 133333344, Long.MAX_VALUE}) { probe(n); }
        }
        else {
            for (String n : args) { probe(Long.parseLong(n)); }
        }
    }

    private static void probe(long n)
    {
        long begin = System.nanoTime();
        ReturnSelection tree = new ReturnSelection(n, 42, IDENTITY);
        long rootDone = System.nanoTime();
        long prefix = tree.rankReturned(n / 2);
        long returned = tree.selectReturned(tree.totalReturns() / 2);
        long available = tree.selectAvailable((n - tree.totalReturns()) / 2);
        long coldDone = System.nanoTime();
        assertEquals(tree.rankReturned(returned), tree.totalReturns() / 2);
        assertEquals(tree.rankAvailable(available), (n - tree.totalReturns()) / 2);
        assertTrue(tree.selected(returned));
        assertFalse(tree.selected(available));
        assertEquals(tree.rankReturned(n), tree.totalReturns());
        assertEquals(tree.rankAvailable(n), n - tree.totalReturns());
        assertEquals(tree.rankReturned(n - 1) + (tree.selected(n - 1) ? 1 : 0), tree.totalReturns());
        long from = n / 2, to = from + Math.min(1024, n - from);
        long iterStart = System.nanoTime(), checksum = 0, count = 0;
        PrimitiveIterator.OfLong iterator = tree.returnedIterator(from, to);
        while (iterator.hasNext()) { checksum ^= iterator.nextLong(); count++; }
        long iterDone = System.nanoTime();
        assertEquals(count, tree.rankReturned(to) - tree.rankReturned(from));
        long pointsStart = System.nanoTime(), pointChecksum = 0;
        for (long q = tree.rankReturned(from); q < tree.rankReturned(to); q++) { pointChecksum ^= tree.selectReturned(q); }
        long pointsDone = System.nanoTime();
        assertEquals(checksum, pointChecksum);
        assertTrue(tree.cachedNodes() <= 512);
        double uncachedRandomMs = -1;
        if (n <= 133333344) {
            ReturnSelection noCache = new ReturnSelection(n, 42, IDENTITY, false);
            assertEquals(noCache.totalReturns(), tree.totalReturns());
            assertEquals(noCache.rankReturned(n / 2), prefix);
            assertEquals(noCache.selectReturned(tree.totalReturns() / 2), returned);
            assertEquals(noCache.selectAvailable((n - tree.totalReturns()) / 2), available);
            List<Long> ranks = new ArrayList<>();
            for (long q = tree.rankReturned(from); q < tree.rankReturned(to); q++) { ranks.add(q); }
            java.util.Collections.shuffle(ranks, new java.util.Random(7));
            long randomBegin = System.nanoTime(), randomChecksum = 0;
            for (long q : ranks) { randomChecksum ^= noCache.selectReturned(q); }
            uncachedRandomMs = ms(System.nanoTime() - randomBegin);
            assertEquals(randomChecksum, checksum);
        }
        System.out.println("PROBE version=" + ReturnSelection.ALGORITHM_VERSION + " n=" + n + " K=" + tree.totalReturns() +
                " prefix=" + prefix + " returned=" + returned + " available=" + available + " rangeCount=" + count +
                " checksum=" + checksum + " root_ms=" + ms(rootDone - begin) + " cold_rank_2select_ms=" + ms(coldDone - rootDone) +
                " range_ms=" + ms(iterDone - iterStart) + " cached_select_ms=" + ms(pointsDone - pointsStart) +
                " uncached_random_select_ms=" + uncachedRandomMs + " cache=" + tree.cachedNodes());
    }

    private static double ms(long nanos) { return nanos / 1000000.0; }

    private static List<Long> collect(PrimitiveIterator.OfLong iterator)
    {
        List<Long> result = new ArrayList<>();
        while (iterator.hasNext()) { result.add(iterator.nextLong()); }
        return result;
    }

    private static ReturnSelection.RandomStream scripted(final long... bits)
    {
        return new ReturnSelection.RandomStream(0) {
            private int at;
            @Override long nextLong() { return bits[Math.min(at++, bits.length - 1)]; }
        };
    }

    private static BigInteger choose(long n, long k)
    {
        if (n < 0 || k < 0 || k > n) { return BigInteger.ZERO; }
        k = Math.min(k, n - k);
        BigInteger numerator = BigInteger.ONE, denominator = BigInteger.ONE;
        for (long i = 1; i <= k; i++) {
            numerator = numerator.multiply(BigInteger.valueOf(n - i + 1));
            denominator = denominator.multiply(BigInteger.valueOf(i));
        }
        return numerator.divide(denominator);
    }

    private static BigInteger factorial(long n)
    {
        BigInteger result = BigInteger.ONE;
        for (long i = 2; i <= n; i++) { result = result.multiply(BigInteger.valueOf(i)); }
        return result;
    }

    private static BigInteger[] exactRatio(ReturnSelection.Distribution d, long x)
    {
        BigInteger numerator, denominator;
        if (d.binomial) {
            numerator = choose(d.n, x).multiply(BigInteger.valueOf(9).pow((int) (d.n - x)));
            denominator = choose(d.n, d.mode).multiply(BigInteger.valueOf(9).pow((int) (d.n - d.mode)));
        }
        else {
            numerator = choose(d.k, x).multiply(choose(d.n - d.k, d.l - x));
            denominator = choose(d.k, d.mode).multiply(choose(d.n - d.k, d.l - d.mode));
        }
        return new BigInteger[] {numerator, denominator};
    }

    private static void assertDoubleContains(ReturnSelection.DInterval interval, BigInteger numerator, BigInteger denominator)
    {
        // Compare exact binary float endpoints to the rational, without rounding the reference.
        BigDecimal n = new BigDecimal(numerator), d = new BigDecimal(denominator);
        assertTrue(new BigDecimal(interval.lo).multiply(d).compareTo(n) <= 0, "Lower double bound exceeded exact PMF");
        assertTrue(new BigDecimal(interval.hi).multiply(d).compareTo(n) >= 0, "Upper double bound below exact PMF");
    }

    private static void assertBigContains(ReturnSelection.BInterval interval, BigInteger numerator, BigInteger denominator)
    {
        BigDecimal n = new BigDecimal(numerator), d = new BigDecimal(denominator);
        assertTrue(interval.lo.multiply(d).compareTo(n) <= 0, "Lower certified bound exceeded exact PMF");
        assertTrue(interval.hi.multiply(d).compareTo(n) >= 0, "Upper certified bound below exact PMF");
    }

    private static void fails(Class<? extends Throwable> type, Runnable operation)
    {
        try { operation.run(); }
        catch (Throwable failure) {
            if (type.isInstance(failure)) { return; }
            throw new AssertionError("Expected " + type.getName() + ", got " + failure, failure);
        }
        fail("Expected " + type.getName());
    }
}
