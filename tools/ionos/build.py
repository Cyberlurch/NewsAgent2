"""Split an already configured service into a private worker and a keyless web gateway."""
import sys
from pathlib import Path


def build(service: Path, dest: Path):
    here = Path(__file__).parent
    template = service.read_text(encoding="utf-8")
    if "CYBERMED_SITE_ROOT" not in template or any(k in template for k in ("__EDITOR__", "__IMPORT_HASH__", "__READ_HASH__")):
        raise ValueError("Expected a configured subscription service")
    if dest.resolve().is_relative_to(here.resolve().parents[1]):
        raise ValueError("Build outside this checkout")
    dest.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name, body in (
        ("cybermed-service.php", template),
        ("subscriptions.php", (here / "subscriptions.php").read_text(encoding="utf-8")),
    ):
        folder = dest / ("public" if name == "subscriptions.php" else "private")
        folder.mkdir(mode=0o700, exist_ok=True)
        (folder / name).write_text(body, encoding="utf-8")


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]))
