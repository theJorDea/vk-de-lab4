import argparse
import base64
from collections import Counter
import csv
import io
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parent


def collect(lab3, start, end=None):
    source = lab3 / 'data' / 'hh-it-ai.ndjson'
    args = [sys.executable, '-u', str(ROOT / 'pairs_worker.py'), str(lab3), str(source)]
    counts = Counter()
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, encoding='ascii') as worker:
        index = start
        while end is None or index < end:
            worker.stdin.write(f'{index}\n')
            worker.stdin.flush()
            message = worker.stdout.readline().strip()
            if message == 'EOF':
                break
            if message != 'BATCH' and not message.startswith('BATCH '):
                raise RuntimeError(f'Unexpected worker output: {message!r}')
            payload = base64.b64decode(message[6:]).decode('utf-8')
            for line in payload.splitlines():
                a, b, count = line.split('\t')
                counts[a, b] += int(count)
            index += 1
        worker.stdin.close()
        if worker.wait(timeout=10):
            raise RuntimeError('Worker failed')
    return index, counts


def to_csv(counts):
    stream = io.StringIO(newline='')
    writer = csv.writer(stream)
    writer.writerow(('size', 'first', 'second', 'third', 'frequency'))
    writer.writerows((2, a, b, '', count) for (a, b), count in sorted(counts.items()))
    return stream.getvalue().encode('utf-8')


def main():
    parser = argparse.ArgumentParser(description='Verify the mapper and checkpoint boundary locally')
    parser.add_argument('--lab3', type=Path, default=ROOT.parent / 'vk-de-lab3')
    args = parser.parse_args()
    end, direct = collect(args.lab3, 0)
    checkpoint, first = collect(args.lab3, 0, 5)
    resumed_end, rest = collect(args.lab3, checkpoint)
    reference = (args.lab3 / 'runs' / 'combined' / 'skills-2.csv').read_bytes()
    if end != resumed_end or to_csv(direct) != reference or to_csv(first + rest) != reference:
        raise RuntimeError('Pair counts differ from Lab 3 after checkpoint recovery')
    print(f'Chunks: {end}, checkpoint: {checkpoint}, recovered chunks: {end - checkpoint}')
    print(f'Unique pairs: {len(direct)}, total: {direct.total()}')
    print('Direct and resumed CSVs are byte-identical to Lab 3.')


if __name__ == '__main__':
    main()
