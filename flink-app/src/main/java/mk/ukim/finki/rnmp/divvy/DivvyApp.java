package mk.ukim.finki.rnmp.divvy;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;

public class DivvyApp {
        public static void main(String[] args) throws Exception {
        String offsets = Common.arg(args, "--offsets", "earliest");      // earliest | latest
        long oooSeconds = Long.parseLong(Common.arg(args, "--ooo", "120"));
        long windowMin = Long.parseLong(Common.arg(args, "--window-min", "15"));
        String bootstrap = Common.arg(args, "--bootstrap", "localhost:9092");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);   // the topic has one partition

        WatermarkStrategy<RideEvent> watermarks = WatermarkStrategy
                .<RideEvent>forBoundedOutOfOrderness(Duration.ofSeconds(oooSeconds))
                .withTimestampAssigner((e, kafkaTs) -> e.timestamp)
                .withIdleness(Duration.ofSeconds(10));

        DataStream<RideEvent> rides = env.fromSource(
                Common.rideSource(bootstrap, "divvy-app", offsets), watermarks, "divvy-events");

        DataStream<String> analytics = AnalyticsModule.build(rides, windowMin);
        analytics.print();
        analytics.sinkTo(Common.stringSink(bootstrap, "divvy-analytics"));

        DataStream<String> alerts = EventDrivenModule.build(rides);

        alerts.print();
        alerts.sinkTo(Common.stringSink(bootstrap, "divvy-alerts"));

        env.execute("Divvy app (offsets=" + offsets + ", ooo=" + oooSeconds + "s)");
        env.enableCheckpointing(10_000);
    }
}