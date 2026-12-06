# -*- coding: utf-8 -*-
"""Kết nối và schema MongoDB riêng cho nghiệp vụ AgriPulse."""

from functools import lru_cache

from fastapi import HTTPException
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

from .config import MONGODB_URI

DATABASE_NAME = "agripulse"


def collection_definitions():
    text = {"bsonType": "string"}
    date = {"bsonType": "date"}
    owner = {"user_id": text, "created_at": date, "updated_at": date}
    business = {
        "farm_areas": {**owner, "name": text, "geometry": {"bsonType": "object"}},
        "analysis_history": {**owner, "request_id": text, "result": {"bsonType": "object"}},
        "cultivation_plans": {**owner, "farm_area_id": text, "crop": text, "plan": {"bsonType": "object"}},
        "feedbacks": {**owner, "message": text, "status": {"enum": ["NEW", "REVIEWING", "RESOLVED"]}},
    }
    definitions = {}
    for name, properties in business.items():
        definitions[name] = {
            "validator": {"$jsonSchema": {"bsonType": "object",
                "required": list(properties), "properties": properties}},
            "indexes": [([("user_id", ASCENDING), ("created_at", DESCENDING)], {})],
        }
    definitions["analysis_history"]["indexes"].append(
        ([("user_id", ASCENDING), ("request_id", ASCENDING)], {"unique": True})
    )
    definitions["users"] = {
        "validator": {"$jsonSchema": {"bsonType": "object",
            "required": ["email", "username", "password_hash", "role", "active", "created_at", "updated_at"],
            "properties": {"email": text, "username": text, "password_hash": text,
                "role": {"enum": ["USER", "ADMIN"]}, "active": {"bsonType": "bool"},
                "profile": {"bsonType": "object"}, "created_at": date, "updated_at": date}}},
        "indexes": [([("email", ASCENDING)], {"unique": True}),
            ([("username", ASCENDING)], {"unique": True})],
    }
    definitions["sessions"] = {
        "validator": {"$jsonSchema": {"bsonType": "object",
            "required": ["user_id", "token_hash", "created_at", "expires_at"],
            "properties": {"user_id": text, "token_hash": text, "created_at": date, "expires_at": date}}},
        "indexes": [([("token_hash", ASCENDING)], {"unique": True}),
            ([("expires_at", ASCENDING)], {"expireAfterSeconds": 0}),
            ([("user_id", ASCENDING)], {})],
    }
    definitions["audit_logs"] = {
        "validator": {"$jsonSchema": {"bsonType": "object",
            "required": ["user_id", "action", "created_at"],
            "properties": {"user_id": text, "action": text, "created_at": date}}},
        "indexes": [([("user_id", ASCENDING), ("created_at", DESCENDING)], {})],
    }
    return definitions


@lru_cache(maxsize=1)
def get_client():
    if not MONGODB_URI:
        raise HTTPException(status_code=503, detail="MONGODB_NOT_CONFIGURED")
    return MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000,
        socketTimeoutMS=10000, maxPoolSize=30, minPoolSize=0, tz_aware=True,
        appname="AgriPulse-backend")


def get_database():
    return get_client()[DATABASE_NAME]


def initialize_database():
    db = get_database()
    db.command("ping")
    existing = set(db.list_collection_names())
    for name, definition in collection_definitions().items():
        if name not in existing:
            db.create_collection(name, validator=definition["validator"], validationLevel="strict")
        else:
            # Không âm thầm thay validator của collection đã có.
            current = next(db.list_collections(filter={"name": name}))
            if current.get("options", {}).get("validator") != definition["validator"]:
                raise RuntimeError("MONGODB_SCHEMA_REVIEW_REQUIRED")
        indexes = list(db[name].list_indexes())
        for keys, options in definition["indexes"]:
            found = next((index for index in indexes if list(index["key"].items()) == keys), None)
            if found:
                if any(found.get(key) != value for key, value in options.items()):
                    raise RuntimeError("MONGODB_INDEX_REVIEW_REQUIRED")
            else:
                db[name].create_index(keys, **options)


def close_database():
    if get_client.cache_info().currsize:
        get_client().close()
        get_client.cache_clear()

