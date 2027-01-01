package com.aliyun.odps.ivmark.engine.direct;

import com.aliyun.odps.ivmark.delta.DeltaConfig;

import java.nio.charset.StandardCharsets;

/** Counter draws and an invertible, bounded-domain PRP. No arrays, mutable RNG or domain wrapping. */
final class DirectRandom
{
    private DirectRandom() {}

    static long mix(long x)
    {
        x = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L;
        x = (x ^ (x >>> 27)) * 0x94d049bb133111ebL;
        return x ^ (x >>> 31);
    }

    static long domain(long seed, String name)
    {
        long x = seed;
        for (byte b : name.getBytes(StandardCharsets.UTF_8)) { x = mix(x ^ (b & 255)); }
        return x;
    }

    static long value(long seed, String domain, long key, long counter, long bound)
    {
        DeltaConfig.require(bound > 0, "Counter bound must be positive");
        return Math.floorMod(mix(domain(seed, domain) ^ mix(key) ^ mix(counter)), bound);
    }

    static final class Permutation
    {
        final long size;
        private final long seed, mask;
        private final int half;

        Permutation(long size, long seed)
        {
            DeltaConfig.require(size > 0 && size <= (1L << 60), "PRP domain outside [1,2^60]");
            this.size = size;
            this.seed = seed;
            int bits = size == 1 ? 2 : 64 - Long.numberOfLeadingZeros(size - 1);
            half = (bits + 1) / 2;
            mask = (1L << half) - 1;
        }

        private long round(long right, int round) { return mix(seed ^ right ^ mix(round + 1)) & mask; }

        private long transform(long x, boolean inverse)
        {
            long left = x >>> half, right = x & mask;
            if (inverse) {
                for (int i = 3; i >= 0; i--) {
                    long previousRight = left;
                    left = right ^ round(previousRight, i);
                    right = previousRight;
                }
            }
            else {
                for (int i = 0; i < 4; i++) {
                    long next = left ^ round(right, i);
                    left = right;
                    right = next;
                }
            }
            return (left << half) | right;
        }

        long forward(long rank) { return walk(rank, false); }
        long inverse(long key) { return walk(key, true); }

        private long walk(long input, boolean inverse)
        {
            DeltaConfig.require(input >= 0 && input < size, "PRP rank outside domain (no D/R wrapping)");
            long x = input;
            do { x = transform(x, inverse); } while (x >= size);
            return x;
        }
    }
}
