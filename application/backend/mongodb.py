# -*- coding: utf-8 -*-
"""Kết nối và schema MongoDB riêng cho nghiệp vụ AgriPulse."""

from functools import lru_cache

from fastapi import HTTPException
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

from .config import MONGODB_URI, MONGODB_DATABASE

DATABASE_NAME = MONGODB_DATABASE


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
            "required": ["username", "password_hash", "role", "active", "created_at", "updated_at"],
            "properties": {"email": text, "username": text, "password_hash": text,
                "role": {"enum": ["USER", "ADMIN"]}, "active": {"bsonType": "bool"},
                "profile": {"bsonType": "object"}, "created_at": date, "updated_at": date}}},
        "indexes": [([("email", ASCENDING)], {"unique": True, "sparse": True,
                "name": "email_present_unique"}),
            ([("username", ASCENDING)], {"unique": True})],
    }
    definitions["sessions"] = {
        "validator": {"$jsonSchema": {"bsonType": "object",
            "required": ["user_id", "token_hash", "created_at"],
            "properties": {"user_id": text, "token_hash": text, "created_at": date, "expires_at": date,
                "persistent": {"bsonType": "bool"}}}},
        "indexes": [([("token_hash", ASCENDING)], {"unique": True}),
            ([("expires_at", ASCENDING)], {}),
            ([("user_id", ASCENDING)], {})],
    }
    definitions["audit_logs"] = {
        "validator": {"$jsonSchema": {"bsonType": "object",
            "required": ["user_id", "action", "created_at"],
            "properties": {"user_id": text, "action": text, "created_at": date}}},
        "indexes": [([("user_id", ASCENDING), ("created_at", DESCENDING)], {})],
    }
    definitions['cultivation_logs'] = {
        'validator': {'$jsonSchema': {'bsonType': 'object',
            'required': ['user_id', 'season_id', 'request_id', 'request_digest', 'recorded_date', 'crop_code',
                'latitude', 'longitude', 'water_regime', 'stage', 'condition', 'version', 'research_consent',
                'consent_history', 'is_test', 'data_origin', 'verification_status', 'quality_flags', 'created_at', 'updated_at'],
            'properties': {**owner, 'season_id': text, 'request_id': text, 'request_digest': text,
                'recorded_date': {'bsonType': 'string', 'pattern': '^\\d{4}-\\d{2}-\\d{2}$'},
                'crop_code': text, 'latitude': {'bsonType': ['double', 'int'], 'minimum': -90, 'maximum': 90},
                'longitude': {'bsonType': ['double', 'int'], 'minimum': -180, 'maximum': 180},
                'water_regime': {'enum': ['rainfed', 'irrigated']},
                'stage': {'enum': ['PREPARATION', 'SOWING', 'GROWTH', 'FLOWERING', 'CARE', 'HARVEST']},
                'condition': {'enum': ['GOOD', 'NORMAL', 'POOR', 'PESTS', 'WEATHER', 'OTHER']},
                'research_consent': {'bsonType': 'bool'}, 'is_test': {'bsonType': 'bool'},
                'data_origin': {'enum': ['TEST', 'USER_REPORTED']}, 'verification_status': {'enum': ['UNVERIFIED']},
                'version': {'bsonType': 'int', 'minimum': 1}, 'quality_flags': {'bsonType': 'array', 'items': text},
                'consent_history': {'bsonType': 'array', 'items': {'bsonType': 'object',
                    'required': ['allowed', 'at'], 'properties': {'allowed': {'bsonType': 'bool'}, 'at': date}}},
                'production_kg': {'bsonType': ['double', 'int', 'null'], 'minimum': 0},
                'harvest_area_m2': {'bsonType': ['double', 'int', 'null'], 'minimum': 0, 'exclusiveMinimum': True},
                'yield_t_ha': {'bsonType': ['double', 'int', 'null'], 'minimum': 0},
                'moisture_pct': {'bsonType': ['double', 'int', 'null'], 'minimum': 0, 'maximum': 100},
                'mass_basis': {'enum': ['fresh', 'dry', 'unknown']}}}},
        'indexes': [([('user_id', ASCENDING), ('recorded_date', ASCENDING)], {}),
            ([('user_id', ASCENDING), ('season_id', ASCENDING)], {}),
            ([('user_id', ASCENDING), ('crop_code', ASCENDING), ('recorded_date', ASCENDING)], {}),
            ([('user_id', ASCENDING), ('request_id', ASCENDING)], {'unique': True}),
            ([('user_id', ASCENDING), ('season_id', ASCENDING), ('harvest_round', ASCENDING)],
                {'unique': True, 'partialFilterExpression': {'stage': 'HARVEST'}}),
            ([('research_consent', ASCENDING), ('is_test', ASCENDING)], {})]}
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
    db.notifications.create_index([('user_id', ASCENDING), ('created_at', DESCENDING)])
    db.notifications.create_index([('user_id', ASCENDING), ('read', ASCENDING)])
    existing = set(db.list_collection_names())
    for name, definition in collection_definitions().items():
        if name not in existing:
            db.create_collection(name, validator=definition["validator"], validationLevel="strict")
        else:
            current = next(db.list_collections(filter={"name": name}))
            current_validator = current.get("options", {}).get("validator")
            current_indexes = list(db[name].list_indexes())
            if name == "sessions":
                for index in current_indexes:
                    if "expireAfterSeconds" in index:
                        if list(index["key"].items()) != [("expires_at", ASCENDING)]:
                            raise RuntimeError("MONGODB_SESSION_TTL_REVIEW_REQUIRED")
                        db.sessions.drop_index(index["name"])
                current_indexes = [index for index in current_indexes if "expireAfterSeconds" not in index]
            for keys, options in definition["indexes"]:
                if name == "users" and keys == [("email", ASCENDING)]:
                    replacement = next((index for index in current_indexes
                        if index.get("name") == "email_present_unique"), None)
                    if replacement:
                        if (list(replacement["key"].items()) != keys
                                or not replacement.get("unique")
                                or not replacement.get("sparse")):
                            raise RuntimeError("MONGODB_INDEX_REVIEW_REQUIRED")
                        legacy = next((index for index in current_indexes
                            if index.get("name") != replacement.get("name")
                            and list(index["key"].items()) == keys), None)
                        if legacy:
                            if (not legacy.get("unique") or legacy.get("sparse")
                                    or legacy.get("partialFilterExpression")):
                                raise RuntimeError("MONGODB_INDEX_REVIEW_REQUIRED")
                            db[name].drop_index(legacy["name"])
                    else:
                        legacy = next((index for index in current_indexes
                            if list(index["key"].items()) == keys), None)
                        if legacy and (not legacy.get("unique") or legacy.get("sparse")
                                or legacy.get("partialFilterExpression")):
                            raise RuntimeError("MONGODB_INDEX_REVIEW_REQUIRED")
                        db[name].create_index(keys, **options)
                        if legacy:
                            db[name].drop_index(legacy["name"])
                    continue
                found = next((index for index in current_indexes
                    if list(index["key"].items()) == keys), None)
                if found:
                    if any(found.get(key) != value for key, value in options.items()):
                        raise RuntimeError("MONGODB_INDEX_REVIEW_REQUIRED")
                else:
                    db[name].create_index(keys, **options)

            if current_validator != definition["validator"]:
                old_schema = (current_validator or {}).get("$jsonSchema", {})
                new_schema = definition["validator"]["$jsonSchema"]
                email_optional_change = (
                    name == "users"
                    and old_schema.get("bsonType") == "object"
                    and set(old_schema.get("required", []))
                    == set(new_schema["required"]) | {"email"}
                    and old_schema.get("properties") == new_schema.get("properties")
                )
                session_persistence_change = (
                    name == "sessions"
                    and set(old_schema.get("required", [])) == set(new_schema["required"]) | {"expires_at"}
                    and old_schema.get("properties") == {key: value for key, value in new_schema["properties"].items() if key != "persistent"}
                )
                if not email_optional_change and not session_persistence_change:
                    raise RuntimeError("MONGODB_SCHEMA_REVIEW_REQUIRED")
                db.command("collMod", name, validator=definition["validator"],
                    validationLevel="strict")
        if name not in existing:
            for keys, options in definition["indexes"]:
                db[name].create_index(keys, **options)
        if name == "sessions":
            # Only still-valid legacy sessions migrate; never revive expired/revoked tokens.
            from datetime import datetime, timezone
            db.sessions.update_many({"persistent": {"$ne": True}, "expires_at": {"$gt": datetime.now(timezone.utc)}},
                {"$set": {"persistent": True}, "$unset": {"expires_at": "", "absolute_expires_at": ""}})


def close_database():
    if get_client.cache_info().currsize:
        get_client().close()
        get_client.cache_clear()

