package mk.ukim.finki.rnmp.divvy;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.api.common.functions.OpenContext;

import java.time.Duration;
import java.util.Locale;

public class EventDrivenModule {

    private static final long PERIOD_MS =
            Duration.ofMinutes(10).toMillis();

    private static final long MIN_NET_DEPARTURES = 5;

    public static DataStream<String> build(DataStream<RideEvent> rides) {

        return rides
                .keyBy(e -> e.station)
                .process(new StationImbalanceDetector());
    }

    public static class StationStats {
        public long departures;
        public long arrivals;
        public long timerTimestamp;

        public StationStats() {
        }
    }

    static class StationImbalanceDetector
            extends KeyedProcessFunction<String, RideEvent, String> {

        private transient ValueState<StationStats> stationStats;

        @Override
        public void open(OpenContext ctx) {

            stationStats = getRuntimeContext().getState(
                    new ValueStateDescriptor<>(
                            "station-stats",
                            StationStats.class
                    )
            );
        }

        @Override
        public void processElement(
                RideEvent e,
                Context ctx,
                Collector<String> out
        ) throws Exception {

            StationStats stats = stationStats.value();

            // Start a new monitoring period for this station.
            if (stats == null) {

                stats = new StationStats();

                stats.timerTimestamp = e.timestamp + PERIOD_MS;

                ctx.timerService().registerEventTimeTimer(
                        stats.timerTimestamp
                );
            }

            // Count the event.
            if ("departure".equals(e.type)) {
                stats.departures++;
            } else if ("arrival".equals(e.type)) {
                stats.arrivals++;
            }

            // Save the updated state.
            stationStats.update(stats);
        }

        @Override
        public void onTimer(
                long timestamp,
                OnTimerContext ctx,
                Collector<String> out
        ) throws Exception {

            StationStats stats = stationStats.value();

            if (stats == null) {
                return;
            }

            long netDepartures = stats.departures - stats.arrivals;

            // Generate an alert if departures exceed arrivals
            // by at least the configured threshold.
            if (netDepartures >= MIN_NET_DEPARTURES) {

                out.collect(String.format(
                        Locale.ROOT,
                        "{\"alert\":\"station_imbalance\","
                                + "\"station\":\"%s\","
                                + "\"departures\":%d,"
                                + "\"arrivals\":%d,"
                                + "\"net_departures\":%d,"
                                + "\"period_start\":%d,"
                                + "\"period_end\":%d}",
                        ctx.getCurrentKey(),
                        stats.departures,
                        stats.arrivals,
                        netDepartures,
                        stats.timerTimestamp - PERIOD_MS,
                        stats.timerTimestamp
                ));
            }

            // Clear the state after evaluating the period.
            stationStats.clear();
        }
    }
}
