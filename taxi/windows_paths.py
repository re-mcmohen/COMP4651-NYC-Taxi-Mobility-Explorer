"""ASCII drive alias for native tools that cannot handle Unicode/space paths.

SUBST is an alias only: every byte remains under the original project directory.
No files are installed on another disk. The alias is re-established after reboot.
"""
import json
import os
import subprocess
from pathlib import Path


def native_root(root):
    root = Path(root).resolve()
    if os.name != "nt" or (str(root).isascii() and " " not in str(root)):
        return root
    marker = root / ".runtime/drive.json"
    marker.parent.mkdir(parents=True, exist_ok=True)
    candidates = []
    if marker.exists():
        candidates.append(json.loads(marker.read_text())["drive"])
    candidates.extend(f"{letter}:" for letter in "ZYXWVUTSRQP")
    for drive in dict.fromkeys(candidates):
        alias = Path(drive + "\\")
        if alias.exists():
            try:
                if os.path.samefile(alias, root):
                    return alias
            except OSError:
                pass
            continue
        result = subprocess.run(["subst", drive, str(root)], capture_output=True)
        if result.returncode == 0 and os.path.samefile(alias,root):
            marker.write_text(json.dumps({"drive": drive,"target": str(root)}),encoding="utf-8")
            return alias
    raise RuntimeError("No free drive letter for the project path alias")
