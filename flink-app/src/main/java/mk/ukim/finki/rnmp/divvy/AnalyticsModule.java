package mk.ukim.finki.rnmp.divvy;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Locale;

/** Module 1: per station, per event-time window: departures, arrivals, net change, member share. */
public class AnalyticsModule {

    public static DataStream<String> build(DataStream<RideEvent> rides, long windowMin) {
        return rides
                .keyBy(e -> e.station)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMin)))
                .aggregate(new CountEvents(), new AddWindowInfo());
    }

    /** Accumulator: one small object per window and station (a POJO, so Flink can serialize it). */
    public static class Stats {
        public long departures;
        public long arrivals;
        public long members;
        public Stats() {}
    }

    static class CountEvents implements AggregateFunction<RideEvent, Stats, Stats> {
        @Override public Stats createAccumulator() { return new Stats(); }

        @Override public Stats add(RideEvent e, Stats s) {
            if (e.type.equals("departure")) s.departures++; else s.arrivals++;
            if (e.member.equals("member")) s.members++;
            return s;
        }

        @Override public Stats getResult(Stats s) { return s; }

        @Override public Stats merge(Stats a, Stats b) {
            a.departures += b.departures;
            a.arrivals += b.arrivals;
            a.members += b.members;
            return a;
        }
    }

    /** Gets the one pre-aggregated result and adds the window start/end. Emits JSON. */
    static class AddWindowInfo extends ProcessWindowFunction<Stats, String, String, TimeWindow> {
        @Override
        public void process(String station, Context ctx, Iterable<Stats> results, Collector<String> out) {
            Stats s = results.iterator().next();
            long total = s.departures + s.arrivals;
            out.collect(String.format(Locale.ROOT,
                    "{\"station\":\"%s\",\"window_start\":%d,\"window_end\":%d,"
                            + "\"departures\":%d,\"arrivals\":%d,\"net_change\":%d,\"member_share\":%.2f}",
                    station, ctx.window().getStart(), ctx.window().getEnd(),
                    s.departures, s.arrivals, s.arrivals - s.departures,
                    total == 0 ? 0.0 : (double) s.members / total));
        }
    }
}