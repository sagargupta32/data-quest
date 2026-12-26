import sys
from pathlib import Path

# Let the tests `import loader_bls_data` / `import loader_population` -- the
# loaders live in src/loaders, one level up from this folder.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "loaders"))
