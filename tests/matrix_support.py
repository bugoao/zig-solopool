"""Small evidence recorder shared by the real-Core matrix suites."""
import hashlib
import json
import secrets
import time
import traceback
from pathlib import Path
from integration import ROOT


class Evidence:
    def __init__(self, name, binary, parameters=None):
        self.name = name
        self.directory = ROOT / "artifacts" / (name + "-" + time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(3))
        self.directory.mkdir(parents=True)
        self.started = time.monotonic()
        self.result = {"status": "running", "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                       "binary_sha256": hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
                       "parameters": parameters or {}, "tests": [], "artifact_dir": str(self.directory)}
        self.save()

    def save(self):
        (self.directory / "result.json").write_text(json.dumps(self.result, indent=2), encoding="utf-8")

    def check(self, name, details=None):
        self.result["tests"].append({"name": name, "passed": True, "details": details})
        self.save()
        print("PASS", name, flush=True)

    def finish(self, error=None):
        self.result["status"] = "failed" if error else "passed"
        if error:
            self.result.update(error=str(error), traceback=traceback.format_exc())
            print(self.result["traceback"], flush=True)
        self.result["duration_seconds"] = round(time.monotonic() - self.started, 3)
        self.save()
        (ROOT / "artifacts" / (self.name + "-latest.json")).write_text(json.dumps(self.result, indent=2), encoding="utf-8")
        print("Evidence:", self.directory / "result.json", flush=True)
        return error is None
