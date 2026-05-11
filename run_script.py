#!/bin/env python3

if __name__ == '__main__':
    import argparse
    import subprocess
    import sys

    parser = argparse.ArgumentParser(
        description='Run a program and check if stderr is not empty',
    )
    parser.add_argument(
        'args',
        nargs='*',
        help='Arguments to pass'
    )
    args = parser.parse_args()

    result = subprocess.run(
        args.args,
        stderr=subprocess.PIPE,
        text=True,
    )
    if result.returncode != 0:
        print(result.stderr, file=sys.stderr)
        sys.exit(result.returncode)
    if result.stderr.strip():
        print(result.stderr, file=sys.stderr)
        sys.exit(1)
