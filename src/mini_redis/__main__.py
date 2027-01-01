import argparse

from .server import serve


def main() -> None:
    parser = argparse.ArgumentParser(prog="mini-redis", description="A tiny Redis clone")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    args = parser.parse_args()
    serve(args.host, args.port)


if __name__ == "__main__":
    main()
