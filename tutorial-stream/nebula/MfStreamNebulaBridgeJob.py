"""The Nebula-engine adapter the MobilityAPI nebulaEngine spawns, as #MfStreamKafkaBridgeJob is that
of the kafkaEngine.

It runs one continuous query of MobilityNebula in its embedded REPL. The query reads one record per
line, a float and its event time in microseconds since 1970, applies a lifted MEOS operation by its
SQL name, and prints the transformed value and the event time. The job hands its stdin to the TCP
source of the query and writes per line to stdout the transformed float and the watermark, the
greatest event time read, as the event-time watermark of MobilityNebula is. The control plane pairs
each output with its source instant's timestamp by order, exactly as it does for the Flink and Kafka
bridge jobs, so the query runs on one worker thread.

With the operation "positions" a record is the position of a feature, its identifier, longitude,
latitude and height if any, and the query answers the MF-JSON of its temporal point, as #position of
those jobs does.

Args: <path of nes-repl-embedded> <op> [arg].
"""

import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading

# Each operation over t, the record as a one-instant tfloat, by its name in MobilityNebula
OPERATIONS = {
    'ln': 'floatLn(t)', 'exp': 'floatExp(t)', 'log10': 'floatLog10(t)', 'ceil': 'floatCeil(t)',
    'floor': 'floatFloor(t)', 'abs': 'floatAbs(t)', 'degrees': 'floatDegrees(t)',
    'radians': 'floatRadians(t)', 'sin': 'floatSin(t)', 'cos': 'floatCos(t)', 'tan': 'floatTan(t)',
    'add': 'tAdd(t, x)', 'sub': 'tSub(t, x)', 'mul': 'tMul(t, x)', 'div': 'tDiv(t, x)',
}

# The instant is at the fixed canonical time of #lift, in milliseconds since 1970
INSTANT = 'tfloat(v, UINT64(946684800000))'

# The position of a feature as a one-instant tgeompoint at the same time: the time of Nebula is an
# unsigned number of milliseconds, which holds neither a time before 1970 nor a microsecond, and the
# control plane reads the coordinates alone
POSITION = 'tgeompoint(geometryFromHexEWKB(p), UINT64(946684800000))'

# A line the query of the positions prints: the identifier, the event time and the MF-JSON
PLACED = re.compile(r'(-?\d+),(-?\d+),(.*\})"?\s*')

# A line the query prints: the text of the transformed instant and the event time. The REPL prints
# the outcome of its statements on the same stream
RESULT = re.compile(r'([^@\s]+)@[^,]*,(-?\d+)\s*')


def query(op, arg, port):
    """The statements of the REPL, which do what #lift and #position do: the source on the port, the
    sink on stdout and the query."""
    if op == 'positions':
        return statements('id INT64, p VARSIZED, at INT64', 'id INT64, at INT64, placed VARSIZED',
                          f'id, at, asMFJSON({POSITION}) AS placed', port)
    operands = {'t': INSTANT, 'x': f'FLOAT64({arg!r})'}
    call = re.sub(r'\b[tx]\b', lambda name: operands[name.group()], OPERATIONS[op])
    return statements('v FLOAT64, at INT64', 'v VARSIZED, at INT64', f'asText({call}) AS v, at', port)


def statements(record, result, selected, port):
    """The statements that select from records of the given columns, read on the port, the results."""
    return f'''CREATE LOGICAL SOURCE records({record});
CREATE PHYSICAL SOURCE FOR records TYPE TCP SET('127.0.0.1' AS "SOURCE".SOCKET_HOST,
  {port} AS "SOURCE".SOCKET_PORT, 0 AS "SOURCE".FLUSH_INTERVAL_MS, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE SINK results({result}) TYPE Print SET('CSV' AS "SINK".OUTPUT_FORMAT);
SELECT {selected} FROM records INTO results;
'''


def columns(op, line):
    """The columns of a record: a float and its event time, or a feature, its position as the hex EWKB
    of a point in longitude and latitude, and its event time."""
    fields = line.split()
    if op != 'positions':
        return fields
    coordinates = [float(c) for c in fields[1:-1]]
    # The type of an EWKB point, with an SRID and with a height when there is one
    kind = 0x20000001 | (0x80000000 if len(coordinates) > 2 else 0)
    point = struct.pack(f'<BII{len(coordinates)}d', 1, kind, 4326, *coordinates)
    return [fields[0], point.hex().upper(), fields[-1]]


def answer(op, line):
    """The answer of a line the query prints and its event time, or None for a line that is none."""
    if op == 'positions':
        placed = PLACED.fullmatch(line)
        if not placed:
            return None
        mfjson = placed[3].removeprefix('"').replace('""', '"')
        return f'{placed[1]} {mfjson}', int(placed[2])
    result = RESULT.fullmatch(line)
    return (result[1], int(result[2])) if result else None


class Records:
    """The records of the job: how many the query is given, and the log of the REPL that runs it."""
    given = 0
    log = None


def feed(server, folder, records, op):
    """Hand each line of stdin to the source of the query until stdin closes, as #StdinSource does."""
    source, _ = server.accept()
    # The REPL has opened its log: the folder can go now, however the job ends
    records.log = open(os.path.join(folder, 'nes-repl.log'), encoding='utf-8')
    shutil.rmtree(folder, ignore_errors=True)
    with source:
        source.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for line in sys.stdin:
            if line.strip():
                records.given += 1
                try:
                    source.sendall((','.join(columns(op, line)) + '\n').encode())
                except OSError:  # The query has ended, which #main states
                    return


def main():
    """Run the query and write each result with the watermark, as #WithStreamTime does."""
    repl, op = sys.argv[1:3]
    arg = float(sys.argv[3]) if len(sys.argv) > 3 else 0.0
    if op != 'positions' and op not in OPERATIONS:
        sys.exit(f'unknown operation: {op}')
    server = socket.create_server(('127.0.0.1', 0))
    folder = tempfile.mkdtemp(prefix='mf-stream-nebula-')
    records = Records()
    # The query ends with its source, so the REPL ends once stdin closes or the job is killed
    nebula = subprocess.Popen(
        [repl, '--on-exit', 'WAIT_FOR_QUERY_TERMINATION', '--',
         '--worker.query_engine.number_of_worker_threads=1'],
        cwd=folder, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    nebula.stdin.write(query(op, arg, server.getsockname()[1]))
    nebula.stdin.close()
    threading.Thread(target=feed, args=(server, folder, records, op), daemon=True).start()
    written, watermark = 0, None
    for line in nebula.stdout:
        result = answer(op, line)
        if result:
            event = result[1]
            watermark = event if watermark is None else max(watermark, event)
            print(result[0], watermark, flush=True)
            written += 1
    # The REPL ends with the status 0 when its query fails, on a value MEOS refuses for one
    if nebula.wait() != 0 or written < records.given:
        shutil.rmtree(folder, ignore_errors=True)
        sys.stderr.write(records.log.read() if records.log else '')
        sys.stderr.write(f'the query ended after {written} of {records.given} records\n')
        sys.stderr.flush()
        os._exit(1)  # The feeder may still wait on stdin


if __name__ == '__main__':
    main()
