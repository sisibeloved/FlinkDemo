package org.pyflink;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.types.Row;

import java.util.concurrent.atomic.AtomicLong;

/**
 * @since 2025/12/23
 */
public class PostUDF extends ScalarFunction {
    // 使用静态变量在所有调用间共享状态 (注意：不同 Slot/并发之间是隔离的，但这对于观察单线程性能正好)
    private static AtomicLong count = new AtomicLong();

    private static AtomicLong sumOverhead = new AtomicLong();

    @Override
    public void open(FunctionContext context) throws Exception {
        System.out.printf("[PostUDF Start]: Start Time(ns)=%d%n", System.nanoTime());
        count = new AtomicLong();
        sumOverhead = new AtomicLong();
    }

    @Override
    public void close() throws Exception {
        System.out.printf("[Benchmark End]: End Time(ns)=%d%n", System.nanoTime());
    }

    @DataTypeHint("ROW<price DOUBLE, totalRoundTrip BIGINT, pyDurationNs BIGINT, overhead BIGINT>")
    public Row eval(Double price, Long startTimeNs, Long pyDurationNs) {
        long endTimeNs = System.nanoTime();
        long totalRoundTrip = endTimeNs - startTimeNs;
        long overhead = totalRoundTrip - pyDurationNs;

        // --- 性能统计逻辑 ---
        count.getAndAdd(1);
        sumOverhead.getAndAdd(overhead);

        // 每 1M 条数据打印一次日志
        if (count.get() % 1000000 == 0) {
            double avg = (double) sumOverhead.get() / count.get();
            // 直接打印到 TaskManager 的 stdout (如果是本地运行就在控制台)
            System.out.printf(
                "[Benchmark Counter]: Count=%d, Avg Overhead=%f ns, Last Overhead=%d ns, Sum Overhead=%d ns%n",
                count.get(), avg, overhead, sumOverhead.get());

            // 可选：定期重置，查看最近阶段的性能
            // count = 0; sumOverhead = 0;

            // if (count.get() == 40000000) {
            //     System.out.printf("[Benchmark End]: End Time(ns)=%d", System.nanoTime());
            // }
        }
        // -------------------

        // 返回给 Blackhole Sink，内容其实无所谓了
        return Row.of(price, totalRoundTrip, pyDurationNs, overhead);
    }
}
