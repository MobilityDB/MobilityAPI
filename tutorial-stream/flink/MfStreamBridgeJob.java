import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.mobilitydb.flink.meos.wirings.MeosStatelessMap;
import functions.GeneratedFunctions;
import jnr.ffi.Pointer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayDeque;

// The Flink-engine adapter the MobilityAPI flinkEngine spawns: a continuous
// Flink DataStream that reads one record per line from stdin, a float and its
// event time in microseconds since 1970, applies a lifted MEOS operation through
// MobilityFlink's MeosStatelessMap wiring (per-thread MEOS init), and writes per
// line to stdout the transformed float and the watermark of the stream, once the
// watermark reaches the record. The control plane pairs each output with its
// source instant's timestamp by order. With the operation "positions" a record is
// the position of a feature, answered as the MF-JSON of a temporal point.
// Args: <op> [arg].
public class MfStreamBridgeJob {

    public static void main(String[] args) throws Exception {
        final String op = args[0];
        final double arg = args.length > 1 ? Double.parseDouble(args[1]) : 0.0;

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> out = env
            .addSource(new StdinSource())
            .assignTimestampsAndWatermarks(WatermarkStrategy
                .<String>forGenerator(context -> new EachRecord())
                .withTimestampAssigner((line, previous) -> eventTime(line)))
            .map(new MeosStatelessMap<String, String>(
                (MeosStatelessMap.MeosCall<String, String>) (line) -> answer(op, arg, line)))
            .returns(Types.STRING)
            .transform("with-watermark", Types.STRING, new WithWatermark());
        out.addSink(new StdoutSink());

        env.execute("mf-stream-bridge");
    }

    // The record of a line and its event time, which follows the last space.
    static String value(String line) { return line.substring(0, line.lastIndexOf(' ')); }
    static long eventTime(String line) { return Long.parseLong(line.substring(line.lastIndexOf(' ') + 1)); }

    // The answer to a line: the position of a feature, or a float transformed.
    static String answer(String op, double arg, String line) {
        return op.equals("positions") ? position(value(line), eventTime(line)) : lift(op, arg, value(line));
    }

    // The microseconds from 1970, where event times count from, to 2000, where the
    // timestamps of MEOS do.
    static final long MEOS_EPOCH = 946684800000000L;

    // Build the position of a feature, its identifier, longitude, latitude and height if
    // any, as a temporal point at its event time; return the identifier and the MF-JSON.
    static String position(String record, long eventTime) {
        String[] f = record.split(" ");
        double x = Double.parseDouble(f[1]), y = Double.parseDouble(f[2]);
        Pointer point = f.length > 3
            ? GeneratedFunctions.geompoint_make3dz(4326, x, y, Double.parseDouble(f[3]))
            : GeneratedFunctions.geompoint_make2d(4326, x, y);
        Pointer t = GeneratedFunctions.tpointinst_make(point, eventTime - MEOS_EPOCH);
        String mfjson = GeneratedFunctions.temporal_as_mfjson(t, 0, 0, 15, null);
        GeneratedFunctions.meos_free(t);
        GeneratedFunctions.meos_free(point);
        return f[0] + " " + mfjson;
    }

    // Apply one lifted operation to a single float, carried as a one-instant
    // tfloat at a fixed canonical time; return the transformed value.
    static String lift(String op, double arg, String floatLine) {
        Pointer t = GeneratedFunctions.tfloat_in(floatLine.trim() + "@2000-01-01 00:00:00+00");
        Pointer r;
        switch (op) {
            case "ln":      r = GeneratedFunctions.tfloat_ln(t); break;
            case "exp":     r = GeneratedFunctions.tfloat_exp(t); break;
            case "log10":   r = GeneratedFunctions.tfloat_log10(t); break;
            case "ceil":    r = GeneratedFunctions.tfloat_ceil(t); break;
            case "floor":   r = GeneratedFunctions.tfloat_floor(t); break;
            case "abs":     r = GeneratedFunctions.tnumber_abs(t); break;
            case "degrees": r = GeneratedFunctions.tfloat_degrees(t, false); break;
            case "radians": r = GeneratedFunctions.tfloat_radians(t); break;
            case "sin":     r = GeneratedFunctions.tfloat_sin(t); break;
            case "cos":     r = GeneratedFunctions.tfloat_cos(t); break;
            case "tan":     r = GeneratedFunctions.tfloat_tan(t); break;
            case "add":     r = GeneratedFunctions.add_tfloat_float(t, arg); break;
            case "sub":     r = GeneratedFunctions.sub_tfloat_float(t, arg); break;
            case "mul":     r = GeneratedFunctions.mul_tfloat_float(t, arg); break;
            case "div":     r = GeneratedFunctions.div_tfloat_float(t, arg); break;
            default: throw new IllegalArgumentException("unknown operation: " + op);
        }
        String s = GeneratedFunctions.temporal_out(r, 15);
        int at = s.indexOf('@');
        return at >= 0 ? s.substring(0, at) : s;
    }

    // The watermark of the stream is the greatest event time read, given after
    // each record: the instants of a temporal value come in time order.
    public static final class EachRecord implements WatermarkGenerator<String> {
        private long greatest = Long.MIN_VALUE;
        @Override public void onEvent(String line, long eventTime, WatermarkOutput out) {
            greatest = Math.max(greatest, eventTime);
            out.emitWatermark(new Watermark(greatest));
        }
        @Override public void onPeriodicEmit(WatermarkOutput out) { }
    }

    // Writes the watermark after the value of each record, once the watermark
    // reaches the event time of the record.
    public static final class WithWatermark extends AbstractStreamOperator<String>
            implements OneInputStreamOperator<String, String> {
        private long watermark = Long.MIN_VALUE;
        private transient ArrayDeque<StreamRecord<String>> waiting;
        @Override public void open() throws Exception {
            super.open();
            waiting = new ArrayDeque<>();
        }
        @Override public void processElement(StreamRecord<String> record) {
            waiting.add(record.copy(record.getValue()));
            release();
        }
        @Override public void processWatermark(org.apache.flink.streaming.api.watermark.Watermark mark) throws Exception {
            watermark = mark.getTimestamp();
            release();
            super.processWatermark(mark);
        }
        private void release() {
            while (!waiting.isEmpty() && waiting.peek().getTimestamp() <= watermark) {
                StreamRecord<String> record = waiting.poll();
                output.collect(record.copy(record.getValue() + " " + watermark));
            }
        }
    }

    // Unbounded source: one input line per stream record, until stdin closes.
    public static final class StdinSource implements SourceFunction<String> {
        private volatile boolean running = true;
        @Override public void run(SourceContext<String> ctx) throws Exception {
            BufferedReader r = new BufferedReader(new InputStreamReader(System.in));
            String line;
            while (running && (line = r.readLine()) != null) {
                if (!line.isBlank()) ctx.collect(line.trim());
            }
        }
        @Override public void cancel() { running = false; }
    }

    // Sink: one transformed value and its watermark per line on stdout, flushed for streaming.
    public static final class StdoutSink implements SinkFunction<String> {
        @Override public void invoke(String value, Context ctx) {
            System.out.println(value);
            System.out.flush();
        }
    }
}
