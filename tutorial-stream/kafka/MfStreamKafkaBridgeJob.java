import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import functions.GeneratedFunctions;
import jnr.ffi.Pointer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Properties;

// The Kafka-engine adapter the MobilityAPI kafkaEngine spawns: a Kafka Streams
// topology that reads one record per line from stdin, a float and its event time
// in microseconds since 1970, applies a lifted MEOS operation through JMEOS
// GeneratedFunctions, and writes per line to stdout the transformed float and the
// stream time, the greatest event time read. The control plane pairs each output with its source
// instant's timestamp by order, exactly as it does for the Flink bridge job, so
// the same tutorial drives either engine. The topology runs broker-free through
// TopologyTestDriver (in-process, parallelism 1, ordered) — the same execution
// the BerlinMOD Kafka Streams parity suite uses. With the operation "positions" a
// record is the position of a feature, answered as the MF-JSON of a temporal point.
// Args: <op> [arg].
public class MfStreamKafkaBridgeJob {

    static final String IN = "mf-stream-in";
    static final String OUT = "mf-stream-out";

    // The microseconds from 0001-01-01, the first time a record can have, to 1970:
    // Kafka Streams refuses a negative timestamp, so the records count from there.
    static final long ORIGIN = 62135596800000000L;

    public static void main(String[] args) throws Exception {
        final String op = args[0];
        final double arg = args.length > 1 ? Double.parseDouble(args[1]) : 0.0;

        GeneratedFunctions.meos_initialize_error_handler((level, code, message) -> { });
        GeneratedFunctions.meos_initialize();

        StreamsBuilder builder = new StreamsBuilder();
        builder.<String, String>stream(IN, Consumed.with(Serdes.String(), Serdes.String()))
            .mapValues(line -> answer(op, arg, line))
            .processValues(WithStreamTime::new)
            .to(OUT, Produced.with(Serdes.String(), Serdes.String()));

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "mf-stream-bridge");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), props)) {
            TestInputTopic<String, String> in =
                driver.createInputTopic(IN, Serdes.String().serializer(), Serdes.String().serializer());
            TestOutputTopic<String, String> out =
                driver.createOutputTopic(OUT, Serdes.String().deserializer(), Serdes.String().deserializer());
            BufferedReader r = new BufferedReader(new InputStreamReader(System.in));
            String line;
            while ((line = r.readLine()) != null) {
                if (line.isBlank()) continue;
                line = line.trim();
                in.pipeInput(null, line, eventTime(line) + ORIGIN);
                System.out.println(out.readValue());
                System.out.flush();
            }
        }
    }

    // Writes the stream time after the value of each record.
    public static final class WithStreamTime implements FixedKeyProcessor<String, String, String> {
        private FixedKeyProcessorContext<String, String> context;
        @Override public void init(FixedKeyProcessorContext<String, String> context) { this.context = context; }
        @Override public void process(FixedKeyRecord<String, String> record) {
            context.forward(record.withValue(record.value() + " " + (context.currentStreamTimeMs() - ORIGIN)));
        }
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
}
