package mk.ukim.finki.rnmp.divvy;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Step1Read {
    public static void main(String[] args) throws Exception {
        String offsets = Common.arg(args, "--offsets", "earliest");   // earliest | latest
        String bootstrap = Common.arg(args, "--bootstrap", "localhost:9092");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);   // topic has 1 partition

        DataStream<RideEvent> rides = env.fromSource(
                Common.rideSource(bootstrap, "divvy-step1", offsets),
                WatermarkStrategy.noWatermarks(),
                "divvy-events");

        rides.print();
        env.execute("Step 1 - read and print");
    }
}