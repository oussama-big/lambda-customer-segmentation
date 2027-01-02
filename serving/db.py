import os
from pymongo import MongoClient

URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
NAME = os.getenv("MONGO_DB", "lambda_db")  # same default as the batch and streaming jobs

def get_db():
    return MongoClient(URI, tz_aware=True)[NAME]

def ensure_indexes(db):
    for name in ("profil_batch", "profil_temps_reel"):
        db[name].create_index("user_id", unique=True)
