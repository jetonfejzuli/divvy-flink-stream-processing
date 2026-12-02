package mk.ukim.finki.rnmp.divvy;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.Instant;

public class Step2EventTime {
    public static void main(String[] args) throws Exception {
        long oooSeconds = Long.parseLong(Common.arg(args, "--ooo", "0"));
        long windowMin = Long.parseLong(Common.arg(args, "--window-min", "30"));
        String offsets = Common.arg(args, "--offsets", "earliest");
        String bootstrap = Common.arg(args, "--bootstrap", "localhost:9092");


        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        WatermarkStrategy<RideEvent> watermarks = WatermarkStrategy
                .<RideEvent>forBoundedOutOfOrderness(Duration.ofSeconds(oooSeconds))
                .withTimestampAssigner((e, kafkaTs) -> e.timestamp)
                .withIdleness(Duration.ofSeconds(10));

        DataStream<RideEvent> rides = env.fromSource(
                Common.rideSource(bootstrap, "divvy-step2", offsets), watermarks, "divvy-events");

        rides.process(new DropTracer(windowMin * 60_000)).print();

        rides.keyBy(e -> e.station)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMin)))
                .process(new CountPerWindow())
                .print();

        env.execute("Step 2 - event time (ooo=" + oooSeconds + "s)");
    }

    /** Prints events whose window already fired (they are silently dropped by Flink otherwise). */
    static class DropTracer extends ProcessFunction<RideEvent, String> {
        private final long windowMs;
        DropTracer(long windowMs) { this.windowMs = windowMs; }

        @Override
        public void processElement(RideEvent e, Context ctx, Collector<String> out) {
            long wm = ctx.timerService().currentWatermark();
            long windowEnd = e.timestamp - (e.timestamp % windowMs) + windowMs;
            if (windowEnd - 1 <= wm) {
                out.collect("  DROPPED: " + e + " | window ended " + Instant.ofEpochMilli(windowEnd)
                        + ", watermark already " + Instant.ofEpochMilli(wm));
            }
        }
    }

    static class CountPerWindow extends ProcessWindowFunction<RideEvent, String, String, TimeWindow> {
        @Override
        public void process(String station, Context ctx, Iterable<RideEvent> events, Collector<String> out) {
            long dep = 0, arr = 0;
            for (RideEvent e : events) {
                if (e.type.equals("departure")) dep++; else arr++;
            }
            out.collect("[" + Instant.ofEpochMilli(ctx.window().getStart()) + " - "
                    + Instant.ofEpochMilli(ctx.window().getEnd()) + ") " + station
                    + " departures=" + dep + " arrivals=" + arr);
        }
    }
}