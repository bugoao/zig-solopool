"""Own a hidden Windows test console and stop only the pool's process group."""
import ctypes
import signal
import subprocess
import sys
import time
from pathlib import Path

directory = Path(sys.argv[1])
child = subprocess.Popen(sys.argv[2:], creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
(directory / "pool.pid").write_text(str(child.pid))
try:
    while child.poll() is None and not (directory / "stop").exists():
        time.sleep(0.05)
    if child.poll() is None:
        if not ctypes.windll.kernel32.GenerateConsoleCtrlEvent(signal.CTRL_BREAK_EVENT, child.pid):
            raise OSError("GenerateConsoleCtrlEvent failed")
    sys.exit(child.wait(timeout=20))
finally:
    if child.poll() is None:
        child.terminate()
        child.wait(timeout=10)
