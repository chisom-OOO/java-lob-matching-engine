import java.util.*;
import java.util.concurrent.*;

public final class LobBenchmark {
    static final boolean BUY = true;
    static final boolean SELL = false;

    // Example: 100_000 ticks could represent $1,000.00 if tick = $0.01.
    static final long BASE_PRICE = 100_000L;

        static final java.util.concurrent.atomic.LongAdder LIMITS =
            new java.util.concurrent.atomic.LongAdder();

    static final java.util.concurrent.atomic.LongAdder LIMIT_RESTING =
            new java.util.concurrent.atomic.LongAdder();

    static final java.util.concurrent.atomic.LongAdder LIMIT_FILLED =
            new java.util.concurrent.atomic.LongAdder();

    static final java.util.concurrent.atomic.LongAdder MARKETS =
            new java.util.concurrent.atomic.LongAdder();

    static final java.util.concurrent.atomic.LongAdder CANCELS =
            new java.util.concurrent.atomic.LongAdder();

    static final java.util.concurrent.atomic.LongAdder CANCEL_OK =
            new java.util.concurrent.atomic.LongAdder();

    static final java.util.concurrent.atomic.LongAdder CANCEL_MISS =
            new java.util.concurrent.atomic.LongAdder();

    // -----------------------------------------------------------------------
    // Fast RNG for benchmark workload generation
    // -----------------------------------------------------------------------
    static final class Rng {
        private long x;

        Rng(long seed) {
            this.x = seed;
        }

        long nextLong() {
            long z = (x += 0x9E3779B97F4A7C15L);
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            return z ^ (z >>> 31);
        }

        int nextInt(int bound) {
            return (int) ((nextLong() >>> 1) % bound);
        }

        boolean nextBoolean() {
            return (nextLong() & 1L) == 0L;
        }
    }

    // -----------------------------------------------------------------------
    // Primitive long list to avoid boxing in benchmark bookkeeping
    // -----------------------------------------------------------------------
    static final class LongList {
        long[] a;
        int size;

        LongList(int capacity) {
            this.a = new long[Math.max(1, capacity)];
        }

        void add(long v) {
            if (size == a.length) {
                a = Arrays.copyOf(a, a.length * 2);
            }
            a[size++] = v;
        }

        long get(int i) {
            return a[i];
        }

        void removeAt(int i) {
            size--;
            if (i < size) {
                a[i] = a[size];
            }
        }

        void addAll(LongList other) {
            if (other.size == 0) return;

            int needed = size + other.size;
            if (needed > a.length) {
                int newCap = a.length;
                while (newCap < needed) {
                    newCap *= 2;
                }
                a = Arrays.copyOf(a, newCap);
            }

            System.arraycopy(other.a, 0, a, size, other.size);
            size = needed;
        }
    }

    // -----------------------------------------------------------------------
    // Order object pooled to reduce allocation/GC pressure
    // -----------------------------------------------------------------------
    static final class Order {
        long id;
        long price;
        long qty;
        boolean buy;
        boolean active;

        // Intrusive linked-list pointers for O(1) cancel from price level.
        Order prev;
        Order next;
        PriceLevel level;

        void reset() {
            id = 0L;
            price = 0L;
            qty = 0L;
            buy = false;
            active = false;
            prev = null;
            next = null;
            level = null;
        }
    }

    // -----------------------------------------------------------------------
    // Simple per-thread / per-book order pool.
    // Not thread-safe; intended for one engine thread per order book.
    // -----------------------------------------------------------------------
    static final class OrderPool {
        private final ArrayDeque<Order> free = new ArrayDeque<>();
        private final int max;

        OrderPool(int max) {
            this.max = max;
        }

        Order acquire() {
            Order o = free.pollLast();
            return o == null ? new Order() : o;
        }

        void release(Order o) {
            if (free.size() < max) {
                o.reset();
                free.addLast(o);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Price level: FIFO queue implemented as intrusive doubly linked list.
    // -----------------------------------------------------------------------
    static final class PriceLevel {
        final long price;
        long totalQty;

        Order head;
        Order tail;

        PriceLevel(long price) {
            this.price = price;
        }

        void add(Order o) {
            o.level = this;
            o.prev = tail;
            o.next = null;

            if (tail != null) {
                tail.next = o;
            } else {
                head = o;
            }

            tail = o;
            totalQty += o.qty;
        }
    }

    // -----------------------------------------------------------------------
    // Limit order book + matching engine
    // -----------------------------------------------------------------------
    static final class OrderBook {
        // TreeMap gives O(log N) price-level lookup / best price access.
        final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Collections.reverseOrder());
        final TreeMap<Long, PriceLevel> asks = new TreeMap<>();

        // HashMap gives O(1) lookup for cancels by order ID.
        final HashMap<Long, Order> orders = new HashMap<>();

        final OrderPool pool;
        long nextOrderId = 1L;

        OrderBook(int poolMax) {
            this.pool = new OrderPool(poolMax);
        }

        /**
         * @return packed result:
         *         bit 0: 1 if order rested in book, 0 if fully filled/not resting
         *         bits 1..63: order id
         */
        long addLimit(boolean buy, long price, long qty) {
            if (qty <= 0L) return 0L;

            Order order = pool.acquire();
            order.id = nextOrderId++;
            order.buy = buy;
            order.price = price;
            order.qty = qty;
            order.active = true;

            orders.put(order.id, order);

            match(order, false, price);

            long id = order.id;

            if (order.qty > 0L) {
                insert(order);
                return (id << 1L) | 1L;
            }

            orders.remove(id);
            order.active = false;
            pool.release(order);
            return id << 1L;
        }

        /**
         * Market orders do not rest. Any unfilled remainder is cancelled.
         */
        void addMarket(boolean buy, long qty) {
            if (qty <= 0L) return;

            Order order = pool.acquire();
            order.id = nextOrderId++;
            order.buy = buy;
            order.price = 0L;
            order.qty = qty;
            order.active = true;

            orders.put(order.id, order);

            match(order, true, 0L);

            orders.remove(order.id);
            order.active = false;
            pool.release(order);
        }

        /**
         * O(1) cancel by order ID using HashMap lookup + intrusive linked-list removal.
         */
        boolean cancel(long orderId) {
            Order order = orders.remove(orderId);
            if (order == null || !order.active || order.level == null) {
                return false;
            }

            PriceLevel level = order.level;
            level.totalQty -= order.qty;

            removeOrderFromLevel(order);

            order.active = false;
            pool.release(order);
            return true;
        }

        long bestBid() {
            return bids.isEmpty() ? Long.MIN_VALUE : bids.firstKey();
        }

        long bestAsk() {
            return asks.isEmpty() ? Long.MAX_VALUE : asks.firstKey();
        }

        private void match(Order taker, boolean market, long limitPrice) {
            while (taker.qty > 0L) {
                Map.Entry<Long, PriceLevel> entry =
                        taker.buy ? asks.firstEntry() : bids.firstEntry();

                if (entry == null) break;

                long price = entry.getKey();

                if (!market) {
                    if (taker.buy && price > limitPrice) break;
                    if (!taker.buy && price < limitPrice) break;
                }

                PriceLevel level = entry.getValue();

                while (taker.qty > 0L && level.head != null) {
                    Order maker = level.head;

                    long fillQty = Math.min(taker.qty, maker.qty);
                    taker.qty -= fillQty;
                    maker.qty -= fillQty;
                    level.totalQty -= fillQty;

                    if (maker.qty == 0L) {
                        removeOrderFromLevel(maker);
                        orders.remove(maker.id);
                        maker.active = false;
                        pool.release(maker);
                    }
                }
            }
        }

        private void insert(Order order) {
            TreeMap<Long, PriceLevel> tree = order.buy ? bids : asks;

            PriceLevel level = tree.get(order.price);
            if (level == null) {
                level = new PriceLevel(order.price);
                tree.put(order.price, level);
            }

            level.add(order);
            order.active = true;
        }

        private void removeOrderFromLevel(Order order) {
            PriceLevel level = order.level;
            if (level == null) return;

            if (order.prev != null) {
                order.prev.next = order.next;
            } else {
                level.head = order.next;
            }

            if (order.next != null) {
                order.next.prev = order.prev;
            } else {
                level.tail = order.prev;
            }

            order.prev = null;
            order.next = null;
            order.level = null;

            if (level.head == null) {
                if (order.buy) {
                    bids.remove(level.price);
                } else {
                    asks.remove(level.price);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Benchmark thread result
    // -----------------------------------------------------------------------
    static final class ThreadResult {
        final long ops;
        final long start;
        final long end;
        LongList latencies;

        ThreadResult(long ops, long start, long end, LongList latencies) {
            this.ops = ops;
            this.start = start;
            this.end = end;
            this.latencies = latencies;
        }
    }

    // -----------------------------------------------------------------------
    // Main benchmark
    // -----------------------------------------------------------------------
    public static void main(String[] args) throws Exception {
        for (String arg : args) {
            if (arg.equals("--test")) {
                selfTest();
                return;
            }
        }

        int symbols = 8;
        int orders = 1_000_000;
        int warmup = 200_000;
        int seedOrders = 5_000;
        int sample = 1;
        int poolMax = 200_000;
        int maxActive = 250_000;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--symbols":
                    symbols = Integer.parseInt(args[++i]);
                    break;
                case "--orders":
                    orders = Integer.parseInt(args[++i]);
                    break;
                case "--warmup":
                    warmup = Integer.parseInt(args[++i]);
                    break;
                case "--seed":
                    seedOrders = Integer.parseInt(args[++i]);
                    break;
                case "--sample":
                    sample = Integer.parseInt(args[++i]);
                    break;
                case "--pool":
                    poolMax = Integer.parseInt(args[++i]);
                    break;
                case "--max-active":
                    maxActive = Integer.parseInt(args[++i]);
                    break;
                default:
                    System.err.println("Unknown option: " + args[i]);
            }
        }

        symbols = Math.max(1, symbols);
        orders = Math.max(1, orders);
        warmup = Math.max(0, warmup);
        seedOrders = Math.max(0, seedOrders);
        sample = Math.max(1, sample);
        poolMax = Math.max(16, poolMax);
        maxActive = Math.max(1, maxActive);

        final int fSymbols = symbols;
        final int fOrders = orders;
        final int fWarmup = warmup;
        final int fSeed = seedOrders;
        final int fSample = sample;
        final int fPoolMax = poolMax;
        final int fMaxActive = maxActive;

        CountDownLatch ready = new CountDownLatch(fSymbols);
        CountDownLatch start = new CountDownLatch(1);

        Thread[] threads = new Thread[fSymbols];
        ThreadResult[] results = new ThreadResult[fSymbols];

        for (int s = 0; s < fSymbols; s++) {
            final int idx = s;
            final long rngSeed = 0x9E3779B97F4A7C15L * (idx + 1L);

            threads[s] = new Thread(() -> {
                boolean readySent = false;
                try {
                    Rng rng = new Rng(rngSeed);
                    OrderBook book = new OrderBook(fPoolMax);

                    LongList active = new LongList(fSeed * 2 + 1024);
                    seed(book, active, rng, fSeed);

                    // Warm up this book/thread before global start.
                    runOps(book, active, rng, fWarmup, false, null, 1, fMaxActive);

                    ready.countDown();
                    readySent = true;

                    start.await();

                    int latencyCapacity = (fOrders + fSample - 1) / fSample + 1;
                    LongList latencies = new LongList(latencyCapacity);

                    long t0 = System.nanoTime();
                    runOps(book, active, rng, fOrders, true, latencies, fSample, fMaxActive);
                    long t1 = System.nanoTime();

                    results[idx] = new ThreadResult(fOrders, t0, t1, latencies);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    if (!readySent) ready.countDown();
                } catch (Throwable t) {
                    t.printStackTrace();
                    if (!readySent) ready.countDown();
                }
            }, "lob-" + s);

            threads[s].start();
        }

        ready.await();
        start.countDown();

        for (Thread t : threads) {
            t.join();
        }

        long totalOps = 0L;
        long minStart = Long.MAX_VALUE;
        long maxEnd = Long.MIN_VALUE;
        int totalSamples = 0;
        int completed = 0;

        for (ThreadResult r : results) {
            if (r == null) continue;

            completed++;
            totalOps += r.ops;
            minStart = Math.min(minStart, r.start);
            maxEnd = Math.max(maxEnd, r.end);
            totalSamples += r.latencies.size;
        }

        if (completed == 0) {
            System.err.println("No benchmark threads completed.");
            return;
        }

        LongList all = new LongList(totalSamples);
        for (ThreadResult r : results) {
            if (r == null) continue;
            all.addAll(r.latencies);
            r.latencies = null;
        }

        Arrays.sort(all.a, 0, all.size);

        double wallSeconds = (maxEnd - minStart) / 1_000_000_000.0;
        double opsPerSec = wallSeconds <= 0.0 ? 0.0 : totalOps / wallSeconds;

        long p50 = percentile(all.a, all.size, 0.50);
        long p90 = percentile(all.a, all.size, 0.90);
        long p99 = percentile(all.a, all.size, 0.99);
        long p999 = percentile(all.a, all.size, 0.999);
        long max = all.size == 0 ? 0 : all.a[all.size - 1];

        System.out.printf(
                "Config: symbols=%d, orders/symbol=%d, warmup/symbol=%d, seed/symbol=%d, sample=1/%d, poolMax=%d, maxActive=%d%n",
                fSymbols, fOrders, fWarmup, fSeed, fSample, fPoolMax, fMaxActive
        );

        System.out.printf("Completed threads=%d/%d%n", completed, fSymbols);

        System.out.printf(
                "Total ops=%d, wall=%.3fs, throughput=%.0f ops/s (%.2f M ops/s)%n",
                totalOps, wallSeconds, opsPerSec, opsPerSec / 1_000_000.0
        );

        System.out.printf("Latency samples=%d%n", all.size);

        System.out.printf(
                "Latency ns: p50=%d, p90=%d, p99=%d, p99.9=%d, max=%d%n",
                p50, p90, p99, p999, max
        );
                long limits = LIMITS.sum();
        long cancels = CANCELS.sum();

        System.out.printf(
                "Op mix: limits=%d (resting=%d, filled=%d), markets=%d, cancels=%d (ok=%d, miss=%d)%n",
                limits,
                LIMIT_RESTING.sum(),
                LIMIT_FILLED.sum(),
                MARKETS.sum(),
                cancels,
                CANCEL_OK.sum(),
                CANCEL_MISS.sum()
        );

        if (cancels > 0) {
            System.out.printf(
                    "Cancel success rate=%.2f%%%n",
                    100.0 * CANCEL_OK.sum() / cancels
            );
        }

        System.out.printf(
                "Latency us: p50=%.2f, p90=%.2f, p99=%.2f, p99.9=%.2f, max=%.2f%n",
                p50 / 1000.0, p90 / 1000.0, p99 / 1000.0, p999 / 1000.0, max / 1000.0
        );
    }

    // -----------------------------------------------------------------------
    // Workload generator
    // -----------------------------------------------------------------------
    static void seed(OrderBook book, LongList active, Rng rng, int count) {
        for (int i = 0; i < count; i++) {
            long bid = BASE_PRICE - 100L - rng.nextInt(5_000);
            long ask = BASE_PRICE + 100L + rng.nextInt(5_000);
            long qty = 1L + rng.nextInt(20);

            long bidPacked = book.addLimit(BUY, bid, qty);
            // if ((bidPacked & 1L) != 0L) active.add(bidPacked >>> 1L);

            long askPacked = book.addLimit(SELL, ask, qty);
            // if ((askPacked & 1L) != 0L) active.add(askPacked >>> 1L);
        }
    }

        static void runOps(
            OrderBook book,
            LongList active,
            Rng rng,
            int count,
            boolean record,
            LongList latencies,
            int sample,
            int maxActive
    ) {
        for (int i = 0; i < count; i++) {
            boolean sampleThis = record && (sample == 1 || (i % sample) == 0);

            int op = rng.nextInt(100);

            if (active.size > maxActive) {
                op = 90; // force cancel when active list gets too large
            }

            long submit = 0L;

            if (op < 55 || active.size == 0) {
                boolean buy = rng.nextBoolean();

                long ref = buy ? book.bestAsk() : book.bestBid();
                if (ref == Long.MAX_VALUE || ref == Long.MIN_VALUE) {
                    ref = BASE_PRICE;
                }

                // More realistic/harder workload:
                // 15% aggressive/at-touch, 85% passive 1..20 ticks away.
                int offset;
                if (rng.nextInt(100) < 15) {
                    offset = rng.nextInt(3); // 0..2 ticks aggressive
                } else {
                    offset = -(1 + rng.nextInt(20)); // -1..-20 passive
                }

                long price = buy ? (ref + offset) : (ref - offset);
                if (price <= 0L) price = 1L;

                long qty = 1L + rng.nextInt(10);

                if (sampleThis) submit = System.nanoTime();
                long packed = book.addLimit(buy, price, qty);

                if (record) {
                    LIMITS.increment();

                    if ((packed & 1L) != 0L) {
                        LIMIT_RESTING.increment();
                    } else {
                        LIMIT_FILLED.increment();
                    }
                }

                if ((packed & 1L) != 0L) {
                    active.add(packed >>> 1L);
                }
            } else if (op < 75) {
                boolean buy = rng.nextBoolean();
                long qty = 1L + rng.nextInt(5);

                if (sampleThis) submit = System.nanoTime();
                book.addMarket(buy, qty);

                if (record) {
                    MARKETS.increment();
                }
            } else {
                int idx = rng.nextInt(active.size);
                long id = active.get(idx);

                if (sampleThis) submit = System.nanoTime();
                boolean ok = book.cancel(id);

                if (record) {
                    CANCELS.increment();

                    if (ok) {
                        CANCEL_OK.increment();
                    } else {
                        CANCEL_MISS.increment();
                    }
                }

                active.removeAt(idx);
            }

            if (sampleThis) {
                latencies.add(System.nanoTime() - submit);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Basic correctness self-test
    // -----------------------------------------------------------------------
    static void selfTest() {
        OrderBook b = new OrderBook(1024);

        // Add resting sell.
        long sellPacked = b.addLimit(SELL, 100L, 10L);
        if ((sellPacked & 1L) == 0L) {
            throw new AssertionError("Sell order should rest.");
        }
        long sellId = sellPacked >>> 1L;

        // Aggressive buy partially fills against sell.
        long buyPacked = b.addLimit(BUY, 100L, 4L);
        if ((buyPacked & 1L) != 0L) {
            throw new AssertionError("Buy order should fully fill.");
        }

        if (b.bestAsk() != 100L) {
            throw new AssertionError("Remaining ask should still be at 100.");
        }

        // Cancel remaining sell quantity.
        if (!b.cancel(sellId)) {
            throw new AssertionError("Cancel should succeed.");
        }

        if (b.bestAsk() != Long.MAX_VALUE) {
            throw new AssertionError("Ask book should be empty after cancel.");
        }

        // Price/time priority test.
        long a1 = b.addLimit(SELL, 101L, 5L);
        long a2 = b.addLimit(SELL, 100L, 5L);
        long a3 = b.addLimit(SELL, 100L, 5L);

        if ((a1 & 1L) == 0L || (a2 & 1L) == 0L || (a3 & 1L) == 0L) {
            throw new AssertionError("Sell orders should rest.");
        }

        // Buy 7 should consume all a2 and 2 from a3.
        long aggressiveBuy = b.addLimit(BUY, 100L, 7L);
        if ((aggressiveBuy & 1L) != 0L) {
            throw new AssertionError("Aggressive buy should fully fill.");
        }

        if (b.bestAsk() != 100L) {
            throw new AssertionError("Remaining ask should still be at 100.");
        }

        // Market buy 8 should consume remaining 3 at 100 and 5 at 101.
        b.addMarket(BUY, 8L);

        if (b.bestAsk() != Long.MAX_VALUE) {
            throw new AssertionError("Market order should sweep remaining asks.");
        }

        System.out.println("Self-test passed.");
    }

    static long percentile(long[] a, int size, double pct) {
        if (size == 0) return 0L;

        int idx = (int) Math.ceil(pct * size) - 1;
        if (idx < 0) idx = 0;
        if (idx >= size) idx = size - 1;

        return a[idx];
    }
}