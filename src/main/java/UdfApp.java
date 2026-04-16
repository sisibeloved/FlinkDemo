// import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
// import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
//
// /**
//  * @since 2025/12/23
//  */
// public class UdfApp {
//     public static void main(String[] args) {
//         StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//         StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
//
//         // 1. 注册函数
//         // "my_upper" 是 SQL 中使用的名字
//         tEnv.createTemporarySystemFunction("my_upper", MyUpperCaseFunction.class);
//         tEnv.createTemporarySystemFunction("my_split", SplitFunction.class);
//         tEnv.createTemporarySystemFunction("my_avg", MyAvgFunction.class);
//
//         // 假设有一个名为 SourceTable 的表，包含字段: id, content, num
//
//         // 2. 使用 Scalar Function
//         tEnv.sqlQuery("SELECT id, my_upper(content) FROM SourceTable");
//
//         // 3. 使用 Table Function (配合 LATERAL TABLE 和 JOIN)
//         // 效果：将 content 拆分，并保留原表的 id
//         tEnv.sqlQuery(
//             "SELECT id, word, length " +
//                 "FROM SourceTable, LATERAL TABLE(my_split(content))"
//         );
//         // 或者使用 LEFT JOIN LATERAL TABLE ... ON TRUE
//
//         // 4. 使用 Aggregate Function
//         tEnv.sqlQuery("SELECT my_avg(num) FROM SourceTable");
//     }
// }