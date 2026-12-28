"""Run from an independent Terminal without Full Disk Access against the PoC fixture."""
import errno
import os
from pathlib import Path
import sys


def check(directory):
    marker = directory / "marker"
    operations = {
        "list": lambda: os.listdir(directory),
        "read": lambda: os.close(os.open(marker, os.O_RDONLY | os.O_NOFOLLOW)),
        "write-open": lambda: os.close(os.open(marker, os.O_WRONLY | os.O_NOFOLLOW)),
    }
    passed = True
    for name, operation in operations.items():
        try:
            operation()
        except OSError as error:
            print(name, error.errno, error.strerror)
            passed &= error.errno == errno.EPERM
        else:
            print(name, "ALLOWED")
            passed = False
    return passed


if __name__ == "__main__":
    if len(sys.argv) != 2 or not Path(sys.argv[1]).is_absolute() or Path(sys.argv[1]).name != "CorsaProbe":
        sys.exit("Pass the absolute CorsaProbe directory printed by the test app")
    sys.exit(0 if check(Path(sys.argv[1])) else 1)
