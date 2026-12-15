"""Local Transfermarkt catalogue on a dedicated MongoDB instance."""
import atexit
from pymongo import MongoClient

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from web_app import create_app


def build_demo():
    mongo = MongoClient("mongodb://127.0.0.1:27119/?directConnection=true",
                        serverSelectionTimeoutMS=5000)
    atexit.register(mongo.close)
    db = mongo.football_stage19
    count = db.players.count_documents({})
    if not count:
        raise RuntimeError("Локальна база football_stage19 порожня")
    repo = MongoAdapter(db)
    app = create_app(repo)
    app.config["CATALOG_SOURCE"] = f"Локальна MongoDB · football_stage19 · {count:,} гравців".replace(",", " ")
    app.extensions["scouting_log"].info("Локальна MongoDB · футболістів: %d", count)
    return app


if __name__ == "__main__":
    build_demo().run(host="127.0.0.1", port=5019, debug=False, threaded=True)
