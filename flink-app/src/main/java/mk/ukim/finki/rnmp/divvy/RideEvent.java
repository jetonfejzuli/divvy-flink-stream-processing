package mk.ukim.finki.rnmp.divvy;

public class RideEvent {
    public String type;
    public String station;
    public String rideId;
    public String member;
    public long timestamp;

    public RideEvent() {
    }

    @Override
    public String toString() {
        return type + " " + station + " @" + timestamp + " (" + member + ")";
    }
}