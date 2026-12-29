"""Patch the OTel Demo locustfile for the data-generation environment.

1. Remove the ask_agent task (the GenAI agent is disabled).
2. Pin the number of browser (headless Chrome) users with LOCUST_BROWSER_USER_FIXED_COUNT (default 2),
   so raising LOCUST_USERS adds cheap HTTP users instead of more Chrome instances on the control-plane.
"""
import re
import sys

src = open(sys.argv[1]).read()

src, n = re.subn(r"^[ \t]*@task\(\d+\)\n(?=[ \t]*def ask_agent\()", "", src, flags=re.M)
if n != 1:
    sys.exit(f"expected exactly one ask_agent task decorator, found {n}")

src, n = re.subn(
    r"^([ \t]*)(weight = int\(os\.environ\.get\(\"LOCUST_BROWSER_USER_WEIGHT\", \"1\"\)\))\n",
    r'\1\2\n\1fixed_count = int(os.environ.get("LOCUST_BROWSER_USER_FIXED_COUNT", "2"))\n',
    src, flags=re.M)
if n != 1:
    sys.exit(f"expected exactly one browser-user weight line, found {n}")

compile(src, "locustfile.py", "exec")  # fail fast on a broken patch
open(sys.argv[2], "w").write(src)
print("locustfile patched: ask_agent removed, browser users pinned")
