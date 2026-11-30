"""本地启动入口：python -m search_service --db ./portal.db"""
import argparse

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description="knowledge portal search service")
    parser.add_argument("--db", default="./portal.db")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--ttl", type=float, default=3600.0)
    parser.add_argument(
        "--training-admin", default=None,
        help="X-User identity allowed to open training courses "
             "(deployment configuration)",
    )
    args = parser.parse_args()

    from .app import create_app

    app = create_app(
        db_path=args.db, ttl=args.ttl, training_admin=args.training_admin
    )
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
