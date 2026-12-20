import json
from pathlib import Path
import subprocess
import sys


TEMPS = Path(__file__).resolve().parent
CONFIG = TEMPS / "config.json"
CASES = {
    "unset": None,
    "empty": "",
    "normal URL": "https://gateway.example/with/path",
    "ampersand": "https://gateway.example/a&b",
    "delimiter": "https://gateway.example/a#b",
    "backslash": "https://gateway.example/a\\nb\\",
    "double quote": 'https://gateway.example/a"b',
    "embedded newline": "https://gateway.example/a\nb",
    "trailing newlines": "https://gateway.example/a\n\n",
    "newline only": "\n",
    "mixed": 'https://gateway.example/é\\&"#\r\n\t',
    "control characters": "".join(map(chr, range(1, 32))),
}


def check(image):
    base = CONFIG.read_bytes()
    failures = []
    for name, url in CASES.items():
        result = subprocess.run(
            [
                "docker", "run", "--rm", "--network", "none",
                "--env", "APP_DIR=/tmp/temps-test",
                "--volume", f"{CONFIG}:/etc/bifrost/config.json:ro",
                "--volume", f"{TEMPS / 'entrypoint-temps.sh'}:/entrypoint-temps.sh:ro",
                *(["--env", f"BIFROST_URL={url}"] if url is not None else []),
                "--entrypoint", "/bin/sh", image, "-ec",
                'mkdir -p /app; '
                'printf \'%s\\n\' \'#!/bin/sh\' \'exec /bin/sh "$@"\' > /app/docker-entrypoint.sh; '
                'chmod +x /app/docker-entrypoint.sh; '
                'exec /entrypoint-temps.sh -c \'cat "$APP_DIR/config.json"\'',
            ],
            capture_output=True,
        )
        try:
            result.check_returncode()
            if not url:
                assert result.stdout == base, "template should be copied unchanged"
            else:
                expected = json.loads(base)
                expected["client"]["bifrost_url"] = url
                assert json.loads(result.stdout) == expected, "config did not round-trip"
        except subprocess.CalledProcessError:
            failures.append(f"{name}: {result.stderr.decode().strip()}")
        except (AssertionError, ValueError) as exc:
            failures.append(f"{name}: {exc}")

    for failure in failures:
        print(f"FAIL {image} {failure}", file=sys.stderr)
    print(f"{image}: {len(CASES) - len(failures)}/{len(CASES)} cases passed")
    return not failures


if __name__ == "__main__":
    dockerfile = (TEMPS.parents[1] / "transports" / "Dockerfile.local").read_text()
    alpine = next(line.split()[1] for line in dockerfile.splitlines()
                  if line.lstrip().startswith("FROM alpine:"))
    sys.exit(not all([check(image) for image in sys.argv[1:] or [alpine]]))
