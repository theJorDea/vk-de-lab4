import argparse
import base64
import sys
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('lab3', type=Path)
    parser.add_argument('source', type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(args.lab3.resolve()))
    from pipeline import chunks, map_batch

    batches = enumerate(chunks(str(args.source.resolve())))
    position = 0
    for command in sys.stdin:
        target = int(command)
        if target < position:
            raise ValueError(f'Cannot seek backwards from {position} to {target}')
        for index, batch in batches:
            if index != target:
                continue
            values, _ = map_batch((index, batch, True, False))
            pairs = sorted((key, count) for key, count in values if len(key) == 2)
            payload = ''.join(f'{a}\t{b}\t{count}\n' for (a, b), count in pairs)
            print('BATCH ' + base64.b64encode(payload.encode('utf-8')).decode('ascii'), flush=True)
            position = target + 1
            break
        else:
            print('EOF', flush=True)
            break


if __name__ == '__main__':
    main()
