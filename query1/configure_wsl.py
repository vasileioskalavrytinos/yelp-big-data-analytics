"""One-time WSL memory configuration; preserve settings outside the WSL2 keys."""
from pathlib import Path
import re, shutil

p = Path("/mnt/c/Users/User/.wslconfig")
original = p.read_text(encoding="utf-8-sig") if p.exists() else ""
if p.exists():
    backup = p.with_name(".wslconfig.advdb.bak")
    if not backup.exists():
        shutil.copy2(p, backup)
        print("Previous configuration backed up:", backup)
updates = {"memory": "13GB", "processors": "8", "swap": "4GB"}
lines = original.splitlines()
out = []
in_wsl = False
found = False
def add_updates():
    out.extend(f"{k}={v}" for k, v in updates.items())
for line in lines:
    section = re.match(r"^\s*\[([^]]+)\]", line)
    if section:
        if in_wsl:
            add_updates()
        in_wsl = section.group(1).strip().lower() == "wsl2"
        if in_wsl:
            if found:
                raise RuntimeError("Multiple [wsl2] sections; inspect manually")
            found = True
    key = re.match(r"^\s*([\w]+)\s*=", line)
    if in_wsl and key and key.group(1).lower() in updates:
        continue
    out.append(line)
if in_wsl:
    add_updates()
if not found:
    out.append("[wsl2]")
    add_updates()
p.write_text("\n".join(out) + "\n", encoding="utf-8")
print("WSL configured: memory=13GB, processors=8, swap=4GB.")
print("Restart WSL from Windows PowerShell: wsl --shutdown")
