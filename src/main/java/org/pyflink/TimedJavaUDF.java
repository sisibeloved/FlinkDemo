package org.pyflink;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

import java.util.concurrent.atomic.AtomicLong;

/**
 * @since 2025/12/24
 */
@FunctionHint(output = @DataTypeHint("ROW<result_price DOUBLE, java_start_time BIGINT, java_duration BIGINT>"))
public class TimedJavaUDF extends TableFunction<Row> {
    private static AtomicLong count = new AtomicLong();

    private static AtomicLong sumOverhead = new AtomicLong();

    @Override
    public void open(FunctionContext context) throws Exception {
        System.out.printf("[TimedJavaUDF Start]: Start Time(ns)=%d%n", System.nanoTime());
        count = new AtomicLong();
        sumOverhead = new AtomicLong();
    }

    @Override
    public void close() throws Exception {
        System.out.printf("[TimedJavaUDF End]: End Time(ns)=%d%n", System.nanoTime());
    }

    public void eval(Double price, Long javaStartTime) {
        // 模拟Python UDF的行为，保持逻辑一致，所以该UDF的耗时为PyDuration
        long startTimeNs = System.nanoTime();
        price = price + 1;
        long endTimeNs = System.nanoTime();
        long pyDuration = endTimeNs - startTimeNs;

        // --- 性能统计逻辑 ---
        count.getAndAdd(1);
        sumOverhead.getAndAdd(pyDuration);

        // 每 1M 条数据打印一次日志
        if (count.get() % 1000000 == 0) {
            double avg = (double) sumOverhead.get() / count.get();
            // 直接打印到 TaskManager 的 stdout (如果是本地运行就在控制台)
            System.out.printf("[UDF Counter]: Count=%d, Avg Overhead=%f ns, Last Overhead=%d ns, Sum Overhead=%d ns%n",
                count.get(), avg, pyDuration, sumOverhead.get());

            // 可选：定期重置，查看最近阶段的性能
            // count = 0; sumOverhead = 0;

            // if (count.get() == 40000000) {
            //     System.out.printf("[Benchmark End]: End Time(ns)=%d", System.nanoTime());
            // }
        }
        collect(Row.of(price, javaStartTime, pyDuration));
    }
}
