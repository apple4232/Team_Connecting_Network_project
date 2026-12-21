"""Solar interactive recovery demonstration. Defaults to an offline mock planner."""
import argparse
import datetime
import json
import pathlib
import sys

from agent_cycle import SolarPlanner, fixed_plan, mock_plan, run_cycle
from scenario_server import CASES, ScenarioServer

BASE = pathlib.Path(__file__).resolve().parent


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, default="server_restart")
    parser.add_argument("--mode", choices=("mock", "fixed", "solar"), default="mock")
    parser.add_argument("--session-key-stdin", action="store_true")
    parser.add_argument("--output", type=pathlib.Path, default=BASE / "solar_artifacts")
    parser.add_argument("--max-rounds", type=int, default=5)
    args = parser.parse_args(argv)
    if not 1 <= args.max_rounds <= 9:
        parser.error("--max-rounds must be between 1 and 9")
    key = ""
    if args.mode == "solar":
        if not args.session_key_stdin:
            import getpass
            key = getpass.getpass("Upstage API key (session only): ").strip()
        else:
            key = sys.stdin.readline().strip()
        if not key:
            parser.error("Session API key required")
    folder = args.output.resolve() / datetime.datetime.now().strftime("%Y%m%dT%H%M%S%f")
    folder.mkdir(parents=True)
    data = bytes(range(256)) * 4096
    planner = {"fixed": fixed_plan, "mock": mock_plan}.get(args.mode)
    if args.mode == "solar":
        planner = SolarPlanner(key)

    def corrupt(attempt, path):
        if args.case == "corrupt_partial" and attempt == 0:
            with path.open("r+b") as stream:
                byte = stream.read(1)
                stream.seek(0)
                stream.write(bytes([byte[0] ^ 1]))

    with ScenarioServer(data, args.case) as server:
        # Private settings are separate from cycle observations and never sent to Solar.
        (folder / "injection.json").write_text(json.dumps({"case": args.case}), encoding="utf-8")
        result = run_cycle(folder, server.port, server.file_id, planner, source=args.mode,
                           max_rounds=args.max_rounds, secret=key, after_failure=corrupt,
                           on_event=lambda event: print("SOLAR_EVENT " + json.dumps(event, ensure_ascii=False), flush=True))
    planner = None
    key = ""
    print("SOLAR_RESULT " + json.dumps({"status": result["status"], "folder": str(folder),
          "mode": args.mode, "actions": result["recovery_actions"],
          "fallback_actions": result["fallback_actions"], "solar_actions": result["solar_actions"],
          "api_requests": result["real_api_requests"]}, ensure_ascii=False), flush=True)
    return 0 if result["status"] == "success" else 1


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    sys.exit(main())
