"""Optional reference interoperability tests. Not part of the Cangjie library.

Run after dot-sourcing the SDK envsetup.ps1:
    python .\\kafka4cj\\src\\compression\\verify_interop.py

Test-only requirements: Python packages lz4, zstandard.
Generated test sources are removed even when a test fails.
"""

import gzip
import pathlib
import random
import re
import subprocess
import zlib

import lz4.frame
import zstandard


HERE = pathlib.Path(__file__).resolve().parent
PROJECT = HERE.parent.parent
BUILD = PROJECT / "target-compression" / "interop"
GENERATED = BUILD / "interop_generated_test.cj"
EXECUTABLE = BUILD / "interop.exe"


def corpus():
    rng = random.Random(48027)
    yield b""
    yield b"x"
    yield b"abracadabra" * 100
    yield bytes(range(256)) * 30
    yield bytes(rng.choices(range(256), weights=[256 - i for i in range(256)], k=10000))
    yield bytes(rng.randrange(256) for _ in range(3500))
    yield (b"Lorem ipsum dolor sit amet, consectetur adipiscing elit. " * 12000)
    for alphabet in [2, 5, 23, 85, 255]:
        data = bytes(rng.randrange(alphabet) for _ in range(17000))
        yield data
        yield data * 24
    chunks = [bytes(rng.randrange(256) for _ in range(rng.randrange(4, 800))) for _ in range(96)]
    yield b"".join(rng.choice(chunks) for _ in range(1600))


def main():
    if GENERATED.exists():
        raise RuntimeError(f"Refusing to overwrite {GENERATED}")
    vectors = []
    for data in corpus():
        for level in [1, 6, 9]:
            vectors.append((1, gzip.compress(data, compresslevel=level, mtime=0), data))
        for linked in [False, True]:
            vectors.append((3, lz4.frame.compress(
                data, block_size=lz4.frame.BLOCKSIZE_MAX64KB,
                block_linked=linked, block_checksum=True,
                content_checksum=True, store_size=linked), data))
        for level in [1, 3, 9, 19]:
            for content_size in [False, True]:
                vectors.append((4, zstandard.ZstdCompressor(
                    level=level, write_content_size=content_size,
                    write_checksum=True).compress(data), data))
    source = [
        "package kafka4cj.compression",
        "import std.unittest.*",
        "import std.unittest.testmacro.*",
        "func interopHex(a: Array<Byte>): String {",
        ' let digits = "0123456789abcdef".toArray()',
        " let text = Array<Byte>(a.size * 2, {i => digits[if (i % 2 == 0) { Int64(a[i / 2] >> 4) } else { Int64(a[i / 2] & 15) }]})",
        " return String.fromUtf8(text)",
        "}",
        "@Test class InteropTests {",
        "@TestCase func referenceDecoders(): Unit {",
    ]
    for index, (codec, encoded, data) in enumerate(vectors):
        source.extend([
            f'let d{index} = decompress({codec}, hex("{encoded.hex()}"))',
            f"@Expect(d{index}.size, {len(data)}i64)",
            f"@Expect(crc32(d{index}), {zlib.crc32(data)}u32)",
        ])
    source.extend([
        "}",
        "@TestCase func referenceEncoders(): Unit {",
        "for (size in [0i64, 1, 33, 65535, 65536, 131072, 150000, 350000]) {",
        "let data = Array<Byte>(size, {i => UInt8((i * 13 + i / 29) % 256)})",
        "for (codec in [1i16, 3i16, 4i16]) {",
        'println("CJINTEROP|${codec}|${size}|" + interopHex(compress(codec, data)))',
        "}",
        "}",
        "}",
        "}",
    ])
    try:
        BUILD.mkdir(parents=True, exist_ok=True)
        GENERATED.write_text("\n".join(source), encoding="utf-8")
        compile_result = subprocess.run(
            ["cjc", "--test", "--no-sub-pkg", *map(str, HERE.glob("*.cj")),
             str(GENERATED), "-o", EXECUTABLE.name, "--output-dir", str(BUILD)],
            cwd=PROJECT, capture_output=True, text=True, encoding="utf-8", errors="replace",
        )
        if compile_result.returncode:
            print(compile_result.stdout[-16000:])
            print(compile_result.stderr[-16000:])
            raise RuntimeError("Cangjie interoperability compilation failed")
        result = subprocess.run(
            [str(EXECUTABLE), "--filter=InteropTests.*", "--show-all-output",
             "--no-progress", "--timeout-each=5m"],
            cwd=BUILD, capture_output=True, text=True, encoding="utf-8", errors="replace",
        )
        if result.returncode:
            print(result.stdout[-16000:])
            print(result.stderr[-16000:])
            raise RuntimeError("Cangjie interoperability tests failed")
        outputs = re.findall(r"CJINTEROP\|(\d+)\|(\d+)\|([0-9a-f]+)", result.stdout)
        if len(outputs) != 24:
            print(result.stdout[-16000:])
            raise RuntimeError(f"Expected 24 encoder results, found {len(outputs)}")
        for codec, size, payload in outputs:
            size = int(size)
            encoded = bytes.fromhex(payload)
            expected = bytes((i * 13 + i // 29) % 256 for i in range(size))
            decoded = {
                "1": gzip.decompress,
                "3": lz4.frame.decompress,
                "4": zstandard.ZstdDecompressor().decompress,
            }[codec](encoded)
            if decoded != expected:
                raise AssertionError(f"Reference decoder mismatch: codec={codec}, size={size}")
        print(f"PASS: {len(vectors)} reference-compressed inputs; "
              f"{len(outputs)} Cangjie outputs independently decoded with gzip/lz4/zstandard.")
    finally:
        GENERATED.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
