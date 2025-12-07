"""
check_env.py

Quick script to verify required Python modules are importable and show versions.
Run with: python .\scripts\check_env.py
"""
import sys
def try_import(name):
    try:
        m = __import__(name)
        return getattr(m, '__version__', str(m))
    except Exception as e:
        return None

reqs = ['requests', 'pyspark', 'pyarrow']
ok = True
for r in reqs:
    v = try_import(r)
    if v is None:
        print(f"MISSING: {r}")
        ok = False
    else:
        print(f"OK: {r} -> {v}")

if not ok:
    print('\nSome modules are missing. Run the installer script scripts\\install_deps.ps1 (PowerShell) or pip install -r requirements.txt')
    sys.exit(1)
else:
    print('\nEnvironment looks good.')
    sys.exit(0)
