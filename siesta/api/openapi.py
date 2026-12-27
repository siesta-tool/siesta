"""
Generate, check and compare the OpenAPI document of the REST API (the API contract).

The document is built from the module routes without starting Spark or storage, and committed
as ``openapi.json`` at the repository root, from which clients such as siesta-ui generate their
types.

Usage::

    python -m siesta.api.openapi                    # write openapi.json
    python -m siesta.api.openapi --check            # fail if openapi.json is out of date
    python -m siesta.api.openapi --since BASE.json  # fail if the contract changed but its version did not
"""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict

SPEC_PATH = Path(__file__).resolve().parents[2] / "openapi.json"


def build_spec() -> Dict[str, Any]:
    """Return the OpenAPI document of the routes of every discovered module."""
    from siesta.api.router import create_app
    from siesta.core.app import discover_modules

    routes = {}
    for mod_class in discover_modules():
        registered = mod_class().register_routes()
        if registered:
            routes[mod_class.route_prefix] = registered
    return create_app({}, routes).openapi()


def render(spec: Dict[str, Any]) -> str:
    """Serialise a document in the committed form."""
    return json.dumps(spec, indent=2, ensure_ascii=False) + "\n"


def version_problem(base: Dict[str, Any], spec: Dict[str, Any]) -> str | None:
    """Check that the version of the contract was raised if the contract changed.

    Only a change of the version is checked: whether a change is breaking, and so requires a
    major version, is checked in CI with oasdiff.

    Returns:
        A description of the problem, or ``None`` if there is none.
    """
    old, new = base["info"]["version"], spec["info"]["version"]
    strip = lambda s: {**s, "info": {k: v for k, v in s["info"].items() if k != "version"}}
    if strip(base) == strip(spec):
        return None if old == new else f"The contract did not change, but its version did ({old} -> {new})."
    if _semver(new) <= _semver(old):
        return f"The contract changed, but its version did not increase ({old} -> {new}). Raise API_VERSION in siesta/api/contract.py."
    return None


def _semver(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[1], formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true", help="Fail if the committed document is out of date")
    parser.add_argument("--since", metavar="BASE", help="Fail if the contract differs from BASE without a version increase")
    parser.add_argument("--output", default=str(SPEC_PATH), help="Path of the document (default: openapi.json)")
    args = parser.parse_args(argv)

    spec = build_spec()
    text = render(spec)
    path = Path(args.output)

    if args.since:
        problem = version_problem(json.loads(Path(args.since).read_text()), spec)
        if problem:
            print(problem, file=sys.stderr)
            return 1
        print(f"API contract version {spec['info']['version']}: OK")
        return 0
    if args.check:
        if not path.is_file() or path.read_text() != text:
            print(f"{path} is out of date. Run: python -m siesta.api.openapi", file=sys.stderr)
            return 1
        print(f"{path} is up to date (API {spec['info']['version']}).")
        return 0
    path.write_text(text)
    print(f"Wrote {path} (API {spec['info']['version']}, {len(spec['paths'])} paths).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
