#!/usr/bin/env python3
"""Read a GNSS serial stream briefly and summarize likely RTCM traffic."""

from __future__ import annotations

import argparse
import time

import serial


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", default="COM3")
    parser.add_argument("--baud", type=int, default=460800)
    parser.add_argument("--seconds", type=float, default=8.0)
    args = parser.parse_args()

    deadline = time.monotonic() + args.seconds
    total = 0
    rtcm_candidates = 0
    samples: list[bytes] = []
    with serial.Serial(
        port=args.port,
        baudrate=args.baud,
        bytesize=serial.EIGHTBITS,
        parity=serial.PARITY_NONE,
        stopbits=serial.STOPBITS_ONE,
        timeout=0.25,
    ) as stream:
        while time.monotonic() < deadline:
            data = stream.read(4096)
            if not data:
                continue
            total += len(data)
            rtcm_candidates += data.count(0xD3)
            if len(samples) < 8:
                samples.append(data[:32])

    print(
        {
            "port": args.port,
            "baud": args.baud,
            "seconds": args.seconds,
            "bytes": total,
            "rtcm_preamble_candidates": rtcm_candidates,
            "samples_hex": [sample.hex() for sample in samples],
        }
    )
    return 0 if total else 2


if __name__ == "__main__":
    raise SystemExit(main())
