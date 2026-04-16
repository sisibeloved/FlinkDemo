import org.apache.flink.table.functions.ScalarFunction;

/**
 * @since 2025/12/23
 */
public class DemoAggregateFunction extends ScalarFunction {
    public Double eval(Double price, Integer quantity) {
        return price * quantity + Math.log(price + 1);
    }
}
