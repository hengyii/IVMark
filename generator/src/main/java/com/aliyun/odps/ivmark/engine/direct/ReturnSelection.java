package com.aliyun.odps.ivmark.engine.direct;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.concurrent.CancellationException;

// Finite precision or rejection exhaustion must fail, never select an approximate outcome.
public strictfp final class ReturnSelection
{
    public static final String ALGORITHM_VERSION = "return-tree-certified-v1";
    private static final int SMALL = 128;
    private static final int ATTEMPTS = 100000;
    private static final int DEFAULT_CACHE = 512;
    private static final BigInteger TEN = BigInteger.TEN;
    private final long size;
    private final long totalReturns;
    private final long domain;
    private final Map<Long, Payload> cache;

    public ReturnSelection(long size, long seed, String identity)
    {
        this(size, seed, identity, DEFAULT_CACHE);
    }

    public ReturnSelection(long size, long seed, String identity, boolean cacheEnabled)
    {
        this(size, seed, identity, cacheEnabled ? DEFAULT_CACHE : 0);
    }

    public ReturnSelection(long size, long seed, String identity, int cacheCapacity)
    {
        this(size, seed, identity, cacheCapacity, -1);
    }

    private ReturnSelection(long size, long seed, String identity, final int capacity, long fixedCount)
    {
        if (size < 0 || identity == null || capacity < 0 || capacity > 4096) {
            throw new IllegalArgumentException("Negative size, null cohort identity, or cache outside [0,4096]");
        }
        checkInterrupted();
        this.size = size;
        long hash = mix(seed ^ 0x72657475726e7631L);
        for (byte b : (ALGORITHM_VERSION + "\u0000" + identity).getBytes(StandardCharsets.UTF_8)) {
            hash = mix(hash ^ (b & 255));
        }
        domain = mix(hash ^ mix(size));
        cache = capacity == 0 ? null : new LinkedHashMap<Long, Payload>(capacity, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, Payload> entry)
            {
                return size() > capacity;
            }
        };
        totalReturns = fixedCount >= 0 ? fixedCount : size == 0 ? 0 : sampleBinomial(size, stream(0, size, 1, 0));
    }

    /** Explicit all-empty cohort, e.g. non-historical inserts; never a sampling fallback. */
    public static ReturnSelection empty(long size, long seed, String identity)
    {
        return new ReturnSelection(size, seed, identity, DEFAULT_CACHE, 0);
    }

    /** Conditional tree fixture, intentionally not part of the public generation API. */
    static ReturnSelection conditional(long size, long count, long seed, String identity, int capacity)
    {
        if (count < 0 || count > size) { throw new IllegalArgumentException("Count outside domain"); }
        return new ReturnSelection(size, seed, identity, capacity, count);
    }

    public long size() { return size; }
    public long totalReturns() { return totalReturns; }

    public boolean selected(long i)
    {
        if (i < 0 || i >= size) { throw new IndexOutOfBoundsException("Position outside [0,size)"); }
        long start = 0, length = size, count = totalReturns, path = 1;
        while (true) {
            checkInterrupted();
            if (count == 0) { return false; }
            if (count == length) { return true; }
            Payload payload = payload(start, length, count, path);
            if (length <= 64) { return (payload.mask & (1L << (int) (i - start))) != 0; }
            long left = length / 2;
            if (i - start < left) {
                length = left;
                count = payload.left;
                path *= 2;
            }
            else {
                start += left;
                length -= left;
                count -= payload.left;
                path = path * 2 + 1;
            }
        }
    }

    public long rankReturned(long x)
    {
        checkPrefix(x);
        long start = 0, length = size, count = totalReturns, path = 1, result = 0;
        while (true) {
            checkInterrupted();
            long local = x - start;
            if (local == 0 || count == 0) { return result; }
            if (local == length) { return result + count; }
            if (count == length) { return result + local; }
            Payload payload = payload(start, length, count, path);
            if (length <= 64) { return result + Long.bitCount(payload.mask & lowMask((int) local)); }
            long left = length / 2;
            if (local <= left) {
                length = left;
                count = payload.left;
                path *= 2;
            }
            else {
                result += payload.left;
                start += left;
                length -= left;
                count -= payload.left;
                path = path * 2 + 1;
            }
        }
    }

    public long rankAvailable(long x) { return x - rankReturned(x); }
    public long selectReturned(long q) { return select(q, true); }
    public long selectAvailable(long q) { return select(q, false); }

    private long select(long q, boolean returned)
    {
        long total = returned ? totalReturns : size - totalReturns;
        if (q < 0 || q >= total) { throw new IndexOutOfBoundsException("Select rank outside collection"); }
        long start = 0, length = size, count = totalReturns, path = 1;
        while (true) {
            checkInterrupted();
            long chosen = returned ? count : length - count;
            if (chosen == length) { return start + q; }
            Payload payload = payload(start, length, count, path);
            if (length <= 64) {
                long mask = returned ? payload.mask : ~payload.mask & lowMask((int) length);
                while (q-- > 0) { mask &= mask - 1; }
                return start + Long.numberOfTrailingZeros(mask);
            }
            long left = length / 2;
            long leftChosen = returned ? payload.left : left - payload.left;
            if (q < leftChosen) {
                length = left;
                count = payload.left;
                path *= 2;
            }
            else {
                q -= leftChosen;
                start += left;
                length -= left;
                count -= payload.left;
                path = path * 2 + 1;
            }
        }
    }

    public PrimitiveIterator.OfLong returnedIterator(long from, long to) { return iterator(from, to, true); }
    public PrimitiveIterator.OfLong availableIterator(long from, long to) { return iterator(from, to, false); }

    private PrimitiveIterator.OfLong iterator(final long from, final long to, final boolean returned)
    {
        checkPrefix(from);
        checkPrefix(to);
        if (from > to) { throw new IllegalArgumentException("Reversed range"); }
        return new PrimitiveIterator.OfLong() {
            private final ArrayDeque<Frame> stack = initialStack();
            private long mask, maskStart, run, runEnd;

            private ArrayDeque<Frame> initialStack()
            {
                ArrayDeque<Frame> result = new ArrayDeque<>();
                if (from < to) { result.push(new Frame(0, size, totalReturns, 1)); }
                return result;
            }

            @Override
            public boolean hasNext()
            {
                checkInterrupted();
                while (mask == 0 && run == runEnd && !stack.isEmpty()) {
                    Frame f = stack.pop();
                    long end = f.start + f.length;
                    if (end <= from || f.start >= to) { continue; }
                    long chosen = returned ? f.count : f.length - f.count;
                    if (chosen == 0) { continue; }
                    if (chosen == f.length) {
                        run = Math.max(from, f.start);
                        runEnd = Math.min(to, end);
                        continue;
                    }
                    Payload p = payload(f.start, f.length, f.count, f.path);
                    if (f.length <= 64) {
                        maskStart = f.start;
                        mask = returned ? p.mask : ~p.mask & lowMask((int) f.length);
                        mask &= lowMask((int) (Math.min(to, end) - f.start));
                        mask &= ~lowMask((int) (Math.max(from, f.start) - f.start));
                    }
                    else {
                        long left = f.length / 2;
                        stack.push(new Frame(f.start + left, f.length - left, f.count - p.left, f.path * 2 + 1));
                        stack.push(new Frame(f.start, left, p.left, f.path * 2));
                    }
                }
                return mask != 0 || run < runEnd;
            }

            @Override
            public long nextLong()
            {
                if (!hasNext()) { throw new NoSuchElementException(); }
                if (run < runEnd) { return run++; }
                long result = maskStart + Long.numberOfTrailingZeros(mask);
                mask &= mask - 1;
                return result;
            }
        };
    }

    private void checkPrefix(long x)
    {
        checkInterrupted();
        if (x < 0 || x > size) { throw new IndexOutOfBoundsException("Prefix outside [0,size]"); }
    }

    private Payload payload(long start, long length, long count, long path)
    {
        if (cache == null) { return derive(start, length, count, path); }
        synchronized (cache) {
            Payload found = cache.get(path);
            if (found == null) {
                found = derive(start, length, count, path);
                cache.put(path, found);
            }
            return found;
        }
    }

    int cachedNodes()
    {
        if (cache == null) { return 0; }
        synchronized (cache) { return cache.size(); }
    }

    private Payload derive(long start, long length, long count, long path)
    {
        RandomStream random = stream(start, length, path, length <= 64 ? 2 : 1);
        return length <= 64 ? new Payload(0, leafMask((int) length, (int) count, random)) :
                new Payload(sampleHypergeometric(length, count, length / 2, random), 0);
    }

    private RandomStream stream(long start, long length, long path, long purpose)
    {
        return new RandomStream(mix(domain ^ mix(start) ^ Long.rotateLeft(mix(length), 17) ^
                Long.rotateLeft(mix(path), 39) ^ mix(purpose)));
    }

    static long lowMask(int bits) { return bits == 64 ? -1L : (1L << bits) - 1; }

    static long leafMask(int length, int count, RandomStream random)
    {
        long mask = 0;
        for (int i = 0, remaining = length; remaining > 0; i++, remaining--) {
            checkInterrupted();
            if (count == 0) { break; }
            if (count == remaining || random.bounded(remaining) < count) {
                mask |= 1L << i;
                count--;
            }
        }
        return mask;
    }

    static void checkInterrupted()
    {
        if (Thread.currentThread().isInterrupted()) { throw new CancellationException("Return selection interrupted"); }
    }

    private static long mix(long x)
    {
        x = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L;
        x = (x ^ (x >>> 27)) * 0x94d049bb133111ebL;
        return x ^ (x >>> 31);
    }

    static class RandomStream
    {
        private final long seed;
        private long counter;
        RandomStream(long seed) { this.seed = seed; }
        long nextLong()
        {
            checkInterrupted();
            if (counter == Long.MAX_VALUE) { throw new IllegalStateException("Node random counter exhausted"); }
            return mix(seed + 0x9e3779b97f4a7c15L * counter++);
        }
        long bounded(long bound)
        {
            if (bound <= 0) { throw new IllegalArgumentException("Nonpositive random bound"); }
            for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
                long u = nextLong() >>> 1;
                long value = u % bound;
                if (u - value <= Long.MAX_VALUE - (bound - 1)) { return value; }
            }
            throw new IllegalStateException("Bounded draw rejection budget exhausted");
        }
        BigInteger below(BigInteger bound)
        {
            if (bound.signum() <= 0) { throw new IllegalArgumentException("Nonpositive integer bound"); }
            int bits = bound.subtract(BigInteger.ONE).bitLength();
            for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
                BigInteger x = BigInteger.ZERO;
                for (int remaining = bits; remaining > 0; remaining -= 64) {
                    int take = Math.min(64, remaining);
                    BigInteger part = unsigned(nextLong());
                    if (take < 64) { part = part.shiftRight(64 - take); }
                    x = x.shiftLeft(take).or(part);
                }
                if (x.compareTo(bound) < 0) { return x; }
            }
            throw new IllegalStateException("Big integer rejection budget exhausted");
        }
    }

    private static BigInteger unsigned(long x)
    {
        return BigInteger.valueOf(x >>> 1).shiftLeft(1).add(BigInteger.valueOf(x & 1));
    }

    static BigInteger choose(long n, long k)
    {
        if (k < 0 || k > n) { return BigInteger.ZERO; }
        k = Math.min(k, n - k);
        if (k > SMALL) { throw new IllegalArgumentException("Exact small combinatorial domain exceeded"); }
        BigInteger result = BigInteger.ONE;
        for (long i = 1; i <= k; i++) {
            result = result.multiply(BigInteger.valueOf(n - k + i)).divide(BigInteger.valueOf(i));
        }
        return result;
    }

    static long binomialTicket(int n, BigInteger ticket)
    {
        BigInteger weight = BigInteger.valueOf(9).pow(n);
        for (int k = 0; k <= n; k++) {
            if (ticket.compareTo(weight) < 0) { return k; }
            ticket = ticket.subtract(weight);
            if (k < n) { weight = weight.multiply(BigInteger.valueOf(n - k)).divide(BigInteger.valueOf(9L * (k + 1))); }
        }
        throw new IllegalArgumentException("Binomial ticket outside [0,10^n)");
    }

    static long hypergeometricTicket(long n, long k, long l, BigInteger ticket)
    {
        long lo = Math.max(0, l - (n - k)), hi = Math.min(k, l);
        BigInteger weight = choose(k, lo).multiply(choose(n - k, l - lo));
        for (long x = lo; x <= hi; x++) {
            if (ticket.compareTo(weight) < 0) { return x; }
            ticket = ticket.subtract(weight);
            if (x < hi) {
                weight = weight.multiply(BigInteger.valueOf(k - x)).multiply(BigInteger.valueOf(l - x))
                        .divide(BigInteger.valueOf(x + 1).multiply(BigInteger.valueOf((n - k) - (l - x) + 1)));
            }
        }
        throw new IllegalArgumentException("Hypergeometric ticket outside PMF denominator");
    }

    static long sampleBinomial(long n, RandomStream random)
    {
        if (n < 0) { throw new IllegalArgumentException("Negative trials"); }
        if (n <= SMALL) { return binomialTicket((int) n, random.below(TEN.pow((int) n))); }
        return Distribution.binomial(n).sample(random);
    }

    static long sampleHypergeometric(long n, long k, long l, RandomStream random)
    {
        if (n < 0 || k < 0 || k > n || l < 0 || l > n) { throw new IllegalArgumentException("Invalid hypergeometric parameters"); }
        long lo = Math.max(0, l - (n - k)), hi = Math.min(k, l);
        if (lo == hi) { return lo; }
        // Exact inversion is bounded by support width, not by the population size.
        if (Math.min(k, n - k) <= SMALL && Math.min(l, n - l) <= SMALL) {
            return hypergeometricTicket(n, k, l, random.below(choose(n, l)));
        }
        return Distribution.hypergeometric(n, k, l).sample(random);
    }

    static final class Distribution
    {
        final long n, k, l, lo, hi, mode, width;
        final boolean binomial;
        private final DInterval baseline;
        private BInterval bigBaseline;

        static Distribution binomial(long n) { return new Distribution(n, 0, 0, true); }
        static Distribution hypergeometric(long n, long k, long l) { return new Distribution(n, k, l, false); }

        private Distribution(long n, long k, long l, boolean binomial)
        {
            this.n = n;
            this.k = k;
            this.l = l;
            this.binomial = binomial;
            lo = binomial ? 0 : Math.max(0, l - (n - k));
            hi = binomial ? n : Math.min(k, l);
            mode = binomial ? n / 10 + (n % 10 == 9 ? 1 : 0) :
                    BigInteger.valueOf(k).add(BigInteger.ONE).multiply(BigInteger.valueOf(l).add(BigInteger.ONE))
                            .divide(BigInteger.valueOf(n).add(BigInteger.valueOf(2))).longValueExact();
            long s = binomial ? n : Math.min(Math.min(k, n - k), Math.min(l, n - l));
            BigInteger target = BigInteger.valueOf(s).add(BigInteger.ONE);
            long w = (long) StrictMath.sqrt((double) s) + 1;
            while (BigInteger.valueOf(w - 1).pow(2).compareTo(target) >= 0) { w--; }
            while (BigInteger.valueOf(w).pow(2).compareTo(target) < 0) { w++; }
            width = w;
            baseline = doubleFactorials(mode);
        }

        long sample(RandomStream random)
        {
            for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
                checkInterrupted();
                int block = 0;
                while ((random.nextLong() & 1) == 0) {
                    if (++block == 256) { throw new IllegalStateException("Geometric proposal budget exhausted"); }
                }
                long offset = random.bounded(width);
                boolean positive = (random.nextLong() & 1) != 0;
                long distanceLimit = positive ? hi - mode : mode - lo;
                if (block > distanceLimit / width) { continue; }
                long distance = block * width;
                if (offset > distanceLimit - distance) { continue; }
                distance += offset;
                long x = positive ? mode + distance : mode - distance;
                if (distance == 0) {
                    if ((random.nextLong() & 1) != 0) { return x; }
                }
                else if (accept(x, block, random)) { return x; }
            }
            throw new IllegalStateException("PMF rejection budget exhausted");
        }

        DInterval doubleLogRatio(long x)
        {
            DInterval result = baseline.subtract(doubleFactorials(x));
            if (binomial) { result = result.add(DInterval.integer(mode - x).multiply(DInterval.log(DInterval.point(9)))); }
            return result;
        }

        BInterval bigLogRatio(long x)
        {
            if (bigBaseline == null) { bigBaseline = bigFactorials(mode); }
            BInterval result = bigBaseline.subtract(bigFactorials(x));
            if (binomial) { result = result.add(BInterval.integer(mode - x).multiply(Certified.LOG9)); }
            return result;
        }

        boolean accept(long x, int block, RandomStream random)
        {
            long prefix = random.nextLong() >>> 11;
            double uLo = prefix * 0x1.0p-53, uHi = (prefix + 1) * 0x1.0p-53;
            DInterval log = doubleLogRatio(x).add(DInterval.point(block).multiply(DInterval.log(DInterval.point(2))));
            DInterval probability = log.expProbability();
            if (uHi <= probability.lo) { return true; }
            if (uLo >= probability.hi) { return false; }
            BInterval preciseLog = bigLogRatio(x).add(BInterval.integer(block).multiply(Certified.LOG2));
            BInterval precise = preciseLog.expProbability();
            BigInteger bits = BigInteger.valueOf(prefix);
            for (int precision = 53; precision <= 245; precision += 64) {
                BInterval uniform = BInterval.ratio(bits, BigInteger.ONE.shiftLeft(precision));
                BInterval uniformEnd = BInterval.ratio(bits.add(BigInteger.ONE), BigInteger.ONE.shiftLeft(precision));
                if (uniformEnd.hi.compareTo(precise.lo) <= 0) { return true; }
                if (uniform.lo.compareTo(precise.hi) >= 0) { return false; }
                if (precision < 245) { bits = bits.shiftLeft(64).or(unsigned(random.nextLong())); }
            }
            throw new ArithmeticException("Unresolved certified PMF comparison; no approximation permitted");
        }

        private DInterval doubleFactorials(long x)
        {
            DInterval f = DInterval.logFactorial(x).add(DInterval.logFactorial(binomial ? n - x : k - x));
            return binomial ? f : f.add(DInterval.logFactorial(l - x))
                    .add(DInterval.logFactorial((n - k) - (l - x)));
        }

        private BInterval bigFactorials(long x)
        {
            BInterval f = Certified.logFactorial(x).add(Certified.logFactorial(binomial ? n - x : k - x));
            return binomial ? f : f.add(Certified.logFactorial(l - x))
                    .add(Certified.logFactorial((n - k) - (l - x)));
        }
    }

    /** Floating intervals. No approximate number is used as an unbounded certificate. */
    static final class DInterval
    {
        final double lo, hi;
        DInterval(double lo, double hi) { this.lo = lo; this.hi = hi; }
        static DInterval point(double x) { return new DInterval(x, x); }
        static DInterval integer(long x) { double d = x; return new DInterval(Math.nextDown(d), Math.nextUp(d)); }
        DInterval add(DInterval y) { return new DInterval(Math.nextDown(lo + y.lo), Math.nextUp(hi + y.hi)); }
        DInterval subtract(DInterval y) { return new DInterval(Math.nextDown(lo - y.hi), Math.nextUp(hi - y.lo)); }
        DInterval multiply(DInterval y)
        {
            double a = lo * y.lo, b = lo * y.hi, c = hi * y.lo, d = hi * y.hi;
            return new DInterval(Math.nextDown(Math.min(Math.min(a, b), Math.min(c, d))),
                    Math.nextUp(Math.max(Math.max(a, b), Math.max(c, d))));
        }
        DInterval divide(DInterval y)
        {
            if (y.lo <= 0) { throw new ArithmeticException("Interval denominator not positive"); }
            return multiply(new DInterval(Math.nextDown(1 / y.hi), Math.nextUp(1 / y.lo)));
        }
        static DInterval log(DInterval x)
        {
            return new DInterval(Math.nextDown(Math.nextDown(StrictMath.log(x.lo))),
                    Math.nextUp(Math.nextUp(StrictMath.log(x.hi))));
        }
        DInterval expProbability()
        {
            return new DInterval(Math.max(0, Math.nextDown(Math.nextDown(StrictMath.exp(lo)))),
                    Math.min(1, Math.nextUp(Math.nextUp(StrictMath.exp(Math.min(0, hi))))));
        }
        static DInterval logFactorial(long n)
        {
            if (n == 0) { return point(0); }
            DInterval x = integer(n);
            // The decimal constant differs from the mathematical value by <1 ulp.
            DInterval constant = new DInterval(Math.nextDown(0.91893853320467274178), Math.nextUp(0.91893853320467274178));
            DInterval main = x.add(point(0.5)).multiply(log(x)).subtract(x).add(constant);
            DInterval correction = point(1).divide(point(12).multiply(x));
            DInterval remainder = point(1).divide(point(360).multiply(x).multiply(x).multiply(x));
            return main.add(correction).add(new DInterval(-remainder.hi, 0));
        }
    }

    /** 80 digits AFTER the decimal point, with directed rounding on every operation. */
    static final class BInterval
    {
        static final int SCALE = 80;
        static final BigDecimal UNIT = BigDecimal.ONE.scaleByPowerOfTen(-SCALE);
        final BigDecimal lo, hi;
        BInterval(BigDecimal lo, BigDecimal hi) { this.lo = lo; this.hi = hi; }
        static BInterval point(BigDecimal x) { return new BInterval(x, x); }
        static BInterval integer(long x) { return point(BigDecimal.valueOf(x)); }
        static BInterval ratio(BigInteger n, BigInteger d)
        {
            return point(new BigDecimal(n)).divide(point(new BigDecimal(d)));
        }
        private static BigDecimal down(BigDecimal x) { return x.setScale(SCALE, RoundingMode.FLOOR); }
        private static BigDecimal up(BigDecimal x) { return x.setScale(SCALE, RoundingMode.CEILING); }
        BInterval add(BInterval y) { return new BInterval(down(lo.add(y.lo)), up(hi.add(y.hi))); }
        BInterval subtract(BInterval y) { return new BInterval(down(lo.subtract(y.hi)), up(hi.subtract(y.lo))); }
        BInterval negate() { return new BInterval(hi.negate(), lo.negate()); }
        BInterval multiply(BInterval y)
        {
            BigDecimal a = lo.multiply(y.lo), b = lo.multiply(y.hi), c = hi.multiply(y.lo), d = hi.multiply(y.hi);
            return new BInterval(down(a.min(b).min(c).min(d)), up(a.max(b).max(c).max(d)));
        }
        BInterval divide(BInterval y)
        {
            if (y.lo.signum() <= 0) { throw new ArithmeticException("Interval denominator not positive"); }
            BigDecimal a = lo.divide(y.lo, SCALE, RoundingMode.FLOOR);
            BigDecimal b = lo.divide(y.hi, SCALE, RoundingMode.FLOOR);
            BigDecimal c = hi.divide(y.lo, SCALE, RoundingMode.FLOOR);
            BigDecimal d = hi.divide(y.hi, SCALE, RoundingMode.FLOOR);
            BigDecimal e = lo.divide(y.lo, SCALE, RoundingMode.CEILING);
            BigDecimal f = lo.divide(y.hi, SCALE, RoundingMode.CEILING);
            BigDecimal g = hi.divide(y.lo, SCALE, RoundingMode.CEILING);
            BigDecimal h = hi.divide(y.hi, SCALE, RoundingMode.CEILING);
            return new BInterval(a.min(b).min(c).min(d), e.max(f).max(g).max(h));
        }
        BInterval expProbability()
        {
            BigDecimal low = lo.min(BigDecimal.ZERO), high = hi.min(BigDecimal.ZERO);
            return new BInterval(expNegative(low).lo, expNegative(high).hi.min(BigDecimal.ONE));
        }
        private static BInterval expNegative(BigDecimal x)
        {
            if (x.signum() == 0) { return integer(1); }
            BInterval t = point(x.negate());
            int squares = 0;
            while (t.hi.compareTo(new BigDecimal("0.125")) > 0) {
                t = t.divide(integer(2));
                if (++squares > 256) { throw new ArithmeticException("Exp range reduction exceeded bound"); }
            }
            BInterval sum = integer(1), term = integer(1);
            for (int i = 1; i <= 128; i++) {
                checkInterrupted();
                term = term.multiply(t).divide(integer(i));
                sum = sum.add(term);
                BInterval next = term.multiply(t).divide(integer(i + 1));
                if (next.hi.compareTo(UNIT) <= 0) {
                    sum = new BInterval(sum.lo, sum.hi.add(next.hi.multiply(BigDecimal.valueOf(2))));
                    BInterval result = integer(1).divide(sum);
                    for (int j = 0; j < squares; j++) { result = result.multiply(result); }
                    return new BInterval(result.lo.max(BigDecimal.ZERO), result.hi.min(BigDecimal.ONE));
                }
            }
            throw new ArithmeticException("Certified exp series budget exhausted");
        }
    }

    static final class Certified
    {
        static final BInterval LOG2 = logRational(BigInteger.valueOf(2), BigInteger.ONE, false);
        static final BInterval LOG9 = logRational(BigInteger.valueOf(9), BigInteger.ONE, true);
        static final BInterval HALF_LOG_2_PI = logInterval(pi().multiply(BInterval.integer(2))).divide(BInterval.integer(2));
        private static final long[][] STIRLING = {
                {1, 12}, {-1, 360}, {1, 1260}, {-1, 1680}, {1, 1188}, {-691, 360360},
                {1, 156}, {-3617, 122400}, {43867, 244188}, {-174611, 125400},
                {77683, 5796}, {-236364091, 1506960}, {657931, 300}};

        static BInterval logFactorial(long n)
        {
            if (n < 0) { throw new IllegalArgumentException("Negative factorial"); }
            if (n < 256) {
                BigInteger f = BigInteger.ONE;
                for (long i = 2; i <= n; i++) { f = f.multiply(BigInteger.valueOf(i)); }
                return logRational(f, BigInteger.ONE, true);
            }
            BInterval x = BInterval.integer(n);
            BInterval result = x.add(BInterval.ratio(BigInteger.ONE, BigInteger.valueOf(2)))
                    .multiply(logRational(BigInteger.valueOf(n), BigInteger.ONE, true)).subtract(x).add(HALF_LOG_2_PI);
            BInterval inverse = BInterval.integer(1).divide(x), power = inverse, square = inverse.multiply(inverse);
            for (int i = 0; i < 12; i++) {
                long[] coefficient = STIRLING[i];
                result = result.add(power.multiply(BInterval.ratio(BigInteger.valueOf(coefficient[0]), BigInteger.valueOf(coefficient[1]))));
                power = power.multiply(square);
            }
            BInterval remainder = power.multiply(BInterval.ratio(BigInteger.valueOf(STIRLING[12][0]), BigInteger.valueOf(STIRLING[12][1])));
            // The first omitted term is positive; the previous included term is negative.
            return new BInterval(result.lo, result.hi.add(remainder.hi));
        }

        private static BInterval logInterval(BInterval x)
        {
            BInterval lower = logDecimal(x.lo), upper = logDecimal(x.hi);
            return new BInterval(lower.lo, upper.hi);
        }
        private static BInterval logDecimal(BigDecimal x)
        {
            return logRational(x.unscaledValue(), BigInteger.TEN.pow(x.scale()), true);
        }
        static BInterval logRational(BigInteger numerator, BigInteger denominator, boolean reduce)
        {
            if (numerator.signum() <= 0 || denominator.signum() <= 0) { throw new ArithmeticException("Log outside positive domain"); }
            int shift = reduce ? numerator.bitLength() - denominator.bitLength() : 0;
            BigInteger a = numerator, b = denominator;
            if (shift >= 0) { b = b.shiftLeft(shift); }
            else { a = a.shiftLeft(-shift); }
            if (reduce && a.compareTo(b) < 0) { a = a.shiftLeft(1); shift--; }
            if (a.compareTo(b) < 0 || a.compareTo(b.shiftLeft(1)) > 0) { throw new ArithmeticException("Log reduction outside [1,2]"); }
            BInterval z = BInterval.ratio(a.subtract(b), a.add(b));
            BInterval square = z.multiply(z), power = z, sum = BInterval.integer(0);
            for (int i = 0; i < 256; i++) {
                checkInterrupted();
                sum = sum.add(power.divide(BInterval.integer(2L * i + 1)));
                power = power.multiply(square);
                BInterval tail = power.divide(BInterval.integer(2L * i + 3))
                        .divide(BInterval.integer(1).subtract(square));
                if (tail.hi.compareTo(BInterval.UNIT.multiply(BigDecimal.valueOf(4))) <= 0) {
                    BInterval result = new BInterval(sum.lo, sum.hi.add(tail.hi)).multiply(BInterval.integer(2));
                    return shift == 0 ? result : result.add(LOG2.multiply(BInterval.integer(shift)));
                }
            }
            throw new ArithmeticException("Certified log series budget exhausted");
        }
        private static BInterval pi()
        {
            return arctanInverse(5).multiply(BInterval.integer(16)).subtract(arctanInverse(239).multiply(BInterval.integer(4)));
        }
        private static BInterval arctanInverse(int q)
        {
            BInterval z = BInterval.integer(1).divide(BInterval.integer(q)), square = z.multiply(z), power = z;
            BInterval sum = BInterval.integer(0);
            for (int i = 0; i < 256; i++) {
                checkInterrupted();
                BInterval term = power.divide(BInterval.integer(2L * i + 1));
                sum = (i & 1) == 0 ? sum.add(term) : sum.subtract(term);
                power = power.multiply(square);
                BInterval next = power.divide(BInterval.integer(2L * i + 3));
                if (next.hi.compareTo(BInterval.UNIT.multiply(BigDecimal.valueOf(4))) <= 0) {
                    return (i & 1) == 0 ? new BInterval(sum.lo.subtract(next.hi), sum.hi) :
                            new BInterval(sum.lo, sum.hi.add(next.hi));
                }
            }
            throw new ArithmeticException("Machin pi series budget exhausted");
        }
    }

    private static final class Payload
    {
        final long left, mask;
        Payload(long left, long mask) { this.left = left; this.mask = mask; }
    }
    private static final class Frame
    {
        final long start, length, count, path;
        Frame(long start, long length, long count, long path)
        {
            this.start = start;
            this.length = length;
            this.count = count;
            this.path = path;
        }
    }
}
