"""Private, self-reported cultivation diary; never used to retrain the DSS."""
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from uuid import UUID, uuid4
import hashlib
import json

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, model_validator
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from .auth import require_user
from .business import owner, admin, transaction, audit, document
from .mongodb import get_database
from .config import PUBLIC_MODE
from .multicrop import PUBLIC_CROP_CODES, get_multicrop_store

router = APIRouter(prefix='/api', tags=['Cultivation diary'])
STAGES = ('PREPARATION', 'SOWING', 'GROWTH', 'FLOWERING', 'CARE', 'HARVEST')
CONDITIONS = ('GOOD', 'NORMAL', 'POOR', 'PESTS', 'WEATHER', 'OTHER')


def record(row):
    result = document(row)
    result['id'] = result.pop('_id')
    return result


class DiaryInput(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)
    request_id: UUID
    season_id: UUID | None = None
    season_name: str = Field('', max_length=100)
    recorded_date: date
    crop_code: str = Field(min_length=1, max_length=12)
    variety: str = Field('', max_length=100)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    location_name: str = Field('', max_length=300)
    water_regime: str = 'rainfed'
    stage: str = 'CARE'
    condition: str = 'NORMAL'
    care_actions: list[str] = Field(default_factory=list, max_length=12)
    pest_signs: str = Field('', max_length=500)
    notes: str = Field('', max_length=1000)
    harvest_area_m2: float | None = Field(None, gt=0, le=1e10)
    production_kg: float | None = Field(None, ge=0, le=1e10)
    mass_basis: str = 'unknown'
    moisture_pct: float | None = Field(None, ge=0, le=100)
    harvest_notes: str = Field('', max_length=500)
    harvest_round: int | None = Field(None, ge=1, le=10000)
    research_consent: bool = False
    is_test: bool = False
    expected_version: int | None = Field(None, ge=1)

    @model_validator(mode='after')
    def valid_fields(self):
        if self.crop_code not in PUBLIC_CROP_CODES or self.water_regime not in ('rainfed', 'irrigated'):
            raise ValueError('Unsupported crop or water regime')
        if self.stage not in STAGES or self.condition not in CONDITIONS or self.mass_basis not in ('fresh', 'dry', 'unknown'):
            raise ValueError('Invalid diary choice')
        if not 1900 <= self.recorded_date.year <= 2100:
            raise ValueError('Unsupported date')
        if any(x not in ('WATERING', 'FERTILIZING', 'WEEDING', 'SOIL_CARE', 'OTHER') for x in self.care_actions):
            raise ValueError('Invalid care action')
        return self


def period(start: date, end: date):
    if end < start or (end-start).days > 366:
        raise HTTPException(422, 'INVALID_DATE_RANGE')
    return {'recorded_date': {'$gte': start.isoformat(), '$lte': end.isoformat()}}


def owned_log(db, key, user, session=None):
    row = db.cultivation_logs.find_one({'_id': str(key), 'user_id': user}, session=session)
    if not row:
        raise HTTPException(404, 'NOT_FOUND')
    return row


def prepared(body):
    data = body.model_dump(mode='json', exclude={'expected_version', 'request_id'})
    data['data_origin'] = 'TEST' if body.is_test else 'USER_REPORTED'
    data['verification_status'] = 'UNVERIFIED'
    data['yield_t_ha'] = None
    flags = []
    if body.stage != 'HARVEST':
        for field in ('harvest_area_m2', 'production_kg', 'moisture_pct', 'harvest_round'):
            data[field] = None
        data['mass_basis'] = 'unknown'
        data['harvest_notes'] = ''
    else:
        if body.harvest_area_m2 is not None and body.production_kg is not None:
            data['yield_t_ha'] = body.production_kg * 10 / body.harvest_area_m2
            # A review flag, never a correction, deletion, prediction or acceptance cutoff.
            if data['yield_t_ha'] > 50:
                flags.append('YIELD_REVIEW')
        else:
            flags.append('INCOMPLETE_HARVEST')
        if body.mass_basis == 'unknown':
            flags.append('MASS_BASIS_UNKNOWN')
    if PUBLIC_MODE:
        data['grid_id'] = None
        flags.append('SPATIAL_ASSESSMENT_NOT_PUBLISHED')
    else:
        try:
            data['grid_id'] = get_multicrop_store().locate(lat=body.latitude, lon=body.longitude)
        except HTTPException:
            data['grid_id'] = None
            flags.append('OUTSIDE_RESEARCH_AREA')
    data['quality_flags'] = flags
    return data


def season_binding(db, data, user, session, previous=None):
    sid = data.get('season_id')
    if not sid:
        data['season_id'] = str(uuid4())
        return
    anchor = db.cultivation_logs.find_one({'user_id': user, 'season_id': sid}, sort=[('_id', 1)], session=session)
    if not anchor:
        raise HTTPException(404, 'SEASON_NOT_FOUND')
    for field in ('crop_code', 'water_regime', 'latitude', 'longitude', 'is_test'):
        if anchor[field] != data[field]:
            raise HTTPException(409, 'SEASON_LOCATION_OR_CROP_CONFLICT')
    # Serialize simultaneous changes/harvest rounds in this owner's season.
    db.cultivation_logs.update_one({'_id': anchor['_id']}, {'$inc': {'season_revision': 1}}, session=session)
    data['season_name'] = anchor.get('season_name', '')


@router.post('/cultivation-logs', status_code=201)
def create_log(body: DiaryInput, identity=Depends(require_user)):
    user = owner(identity)
    canonical = body.model_dump(mode='json', exclude={'expected_version'})
    digest = hashlib.sha256(json.dumps(canonical, sort_keys=True).encode()).hexdigest()
    template = prepared(body)
    def write(db, tx):
        data = dict(template)
        old = db.cultivation_logs.find_one({'user_id': user, 'request_id': str(body.request_id)}, session=tx)
        if old:
            if old['request_digest'] != digest:
                raise HTTPException(409, 'REQUEST_ID_CONFLICT')
            return record(old)
        season_binding(db, data, user, tx)
        if data['stage'] == 'HARVEST' and not data.get('harvest_round'):
            last = db.cultivation_logs.find_one({'user_id': user, 'season_id': data['season_id'], 'stage': 'HARVEST'}, sort=[('harvest_round', -1)], session=tx)
            data['harvest_round'] = (last['harvest_round'] if last else 0) + 1
        now = datetime.now(timezone.utc)
        row = {'_id': str(uuid4()), 'user_id': user, 'request_id': str(body.request_id), 'request_digest': digest,
            **data, 'version': 1, 'created_at': now, 'updated_at': now,
            'consent_history': [{'allowed': data['research_consent'], 'at': now}]}
        db.cultivation_logs.insert_one(row, session=tx)
        audit(db, user, 'CULTIVATION_LOG_CREATE', row['_id'], tx)
        return record(row)
    try:
        return transaction(write)
    except DuplicateKeyError:
        old = get_database().cultivation_logs.find_one({'user_id': user, 'request_id': str(body.request_id)})
        if old and old['request_digest'] == digest:
            return record(old)
        raise HTTPException(409, 'DUPLICATE_HARVEST_ROUND') from None


@router.get('/cultivation-logs')
def list_logs(start: date, end: date, page: int = Query(1, ge=1), limit: int = Query(200, ge=1, le=500), identity=Depends(require_user)):
    query = {'user_id': owner(identity), **period(start, end)}
    col = get_database().cultivation_logs
    return {'items': [record(r) for r in col.find(query).sort([('recorded_date', 1), ('_id', 1)]).skip((page-1)*limit).limit(limit)],
        'total': col.count_documents(query), 'page': page, 'limit': limit}


@router.get('/cultivation-seasons')
def list_seasons(identity=Depends(require_user)):
    # Metadata only, not the user's full diary history; bounded for the selector.
    rows = get_database().cultivation_logs.aggregate([
        {'$match': {'user_id': owner(identity)}}, {'$sort': {'recorded_date': -1}},
        {'$group': {'_id': '$season_id', 'name': {'$first': '$season_name'}, 'crop_code': {'$first': '$crop_code'},
            'water_regime': {'$first': '$water_regime'}, 'latitude': {'$first': '$latitude'}, 'longitude': {'$first': '$longitude'},
            'location_name': {'$first': '$location_name'}, 'variety': {'$first': '$variety'}}}, {'$limit': 200}])
    return {'items': [record(row) for row in rows]}


def diary_stats(rows):
    seasons = defaultdict(list)
    amounts = defaultdict(float)
    for row in rows:
        seasons[row['season_id']].append(row)
        if row['stage'] == 'HARVEST' and row.get('production_kg') is not None:
            amounts[(row['crop_code'], row['mass_basis'], row.get('moisture_pct'))] += row['production_kg']
    yields = []
    for sid, logs in seasons.items():
        harvests = [r for r in logs if r['stage'] == 'HARVEST']
        if not harvests:
            continue
        bases = {(r['mass_basis'], r.get('moisture_pct')) for r in harvests}
        areas = {r.get('harvest_area_m2') for r in harvests}
        comparable = len(bases) == 1 and next(iter(bases))[0] != 'unknown' and len(areas) == 1 and None not in areas and all(r.get('production_kg') is not None for r in harvests)
        total = sum(r.get('production_kg') or 0 for r in harvests)
        yields.append({'season_id': sid, 'season_name': logs[0].get('season_name'), 'crop_code': logs[0]['crop_code'],
            'yield_t_ha': total*10/next(iter(areas)) if comparable else None,
            'comparable': comparable, 'harvest_count': len(harvests), 'mass_basis': harvests[0]['mass_basis']})
    return {'log_count': len(rows), 'season_count': len(seasons), 'pest_count': sum(r['condition'] == 'PESTS' or bool(r.get('pest_signs')) for r in rows),
        'conditions': dict(Counter(r['condition'] for r in rows)), 'season_yields': yields,
        'production': [{'crop_code': k[0], 'mass_basis': k[1], 'moisture_pct': k[2], 'production_kg': v} for k,v in amounts.items()]}


@router.get('/cultivation-logs/stats')
def personal_stats(start: date, end: date, identity=Depends(require_user)):
    query = {'user_id': owner(identity), **period(start, end)}
    col = get_database().cultivation_logs
    rows = list(col.find(query))
    result = diary_stats(rows)
    # Complete only the seasons visible in this date range, never all diary history.
    result['season_yields'] = diary_stats(list(col.find({'user_id': owner(identity),
        'season_id': {'$in': list({r['season_id'] for r in rows})}})))['season_yields']
    return result


@router.post('/cultivation-logs/consent/revoke')
def revoke_consent(identity=Depends(require_user)):
    user = owner(identity)
    def write(db, tx):
        result = db.cultivation_logs.update_many({'user_id': user, 'research_consent': True},
            {'$set': {'research_consent': False, 'updated_at': datetime.now(timezone.utc)},
             '$inc': {'version': 1}, '$push': {'consent_history': {'allowed': False, 'at': datetime.now(timezone.utc)}}}, session=tx)
        audit(db, user, 'CULTIVATION_CONSENT_REVOKE', 'own_logs', tx)
        return {'revoked_count': result.modified_count}
    return transaction(write)


@router.get('/cultivation-logs/{log_id}')
def get_log(log_id: UUID, identity=Depends(require_user)):
    return record(owned_log(get_database(), log_id, owner(identity)))


@router.patch('/cultivation-logs/{log_id}')
def edit_log(log_id: UUID, body: DiaryInput, identity=Depends(require_user)):
    user = owner(identity)
    if body.expected_version is None:
        raise HTTPException(422, 'EXPECTED_VERSION_REQUIRED')
    data = prepared(body)
    def write(db, tx):
        old = owned_log(db, log_id, user, tx)
        if old['version'] != body.expected_version:
            raise HTTPException(409, 'LOG_CHANGED')
        if str(body.request_id) != old['request_id'] or str(body.season_id) != old['season_id']:
            raise HTTPException(409, 'LOG_IDENTITY_IMMUTABLE')
        season_binding(db, data, user, tx, old)
        if data['stage'] == 'HARVEST' and not data['harvest_round']:
            last = db.cultivation_logs.find_one({'user_id': user, 'season_id': data['season_id'], 'stage': 'HARVEST'}, sort=[('harvest_round', -1)], session=tx)
            data['harvest_round'] = old.get('harvest_round') or ((last['harvest_round'] if last else 0) + 1)
        changes = {'$set': {**data, 'updated_at': datetime.now(timezone.utc)}, '$inc': {'version': 1}}
        if old['research_consent'] != data['research_consent']:
            changes['$push'] = {'consent_history': {'allowed': data['research_consent'], 'at': datetime.now(timezone.utc)}}
        row = db.cultivation_logs.find_one_and_update({'_id': str(log_id), 'user_id': user, 'version': body.expected_version}, changes, return_document=ReturnDocument.AFTER, session=tx)
        if row is None:
            raise HTTPException(409, 'LOG_CHANGED')
        audit(db, user, 'CULTIVATION_LOG_EDIT', str(log_id), tx)
        return record(row)
    try:
        return transaction(write)
    except DuplicateKeyError:
        raise HTTPException(409, 'DUPLICATE_HARVEST_ROUND') from None


@router.delete('/cultivation-logs/{log_id}')
def delete_log(log_id: UUID, expected_version: int = Query(..., ge=1), identity=Depends(require_user)):
    user = owner(identity)
    def write(db, tx):
        owned_log(db, log_id, user, tx)
        deleted = db.cultivation_logs.delete_one({'_id': str(log_id), 'user_id': user, 'version': expected_version}, session=tx)
        if not deleted.deleted_count:
            raise HTTPException(409, 'LOG_CHANGED')
        audit(db, user, 'CULTIVATION_LOG_DELETE', str(log_id), tx)
        return {'status': 'DELETED'}
    return transaction(write)


def cultivation_totals():
    col = get_database().cultivation_logs
    query = {'is_test': False}
    return {'total_logs': col.count_documents(query), 'participants': len(col.distinct('user_id', query)),
        'seasons': len(col.distinct('season_id', query)), 'harvests': col.count_documents({**query, 'stage': 'HARVEST'}),
        'research_consented': col.count_documents({**query, 'research_consent': True})}


@router.get('/admin/cultivation-summary')
def admin_cultivation_summary(identity=Depends(require_user)):
    admin(identity)
    # Only anonymous counts, never notes, IDs, exact coordinates or private logs.
    rows = list(get_database().cultivation_logs.aggregate([
        {'$match': {'is_test': False, 'research_consent': True}},
        {'$unwind': '$quality_flags'}, {'$group': {'_id': '$quality_flags', 'count': {'$sum': 1}}}]))
    review_count = get_database().cultivation_logs.count_documents({'is_test': False,
        'research_consent': True, 'quality_flags.0': {'$exists': True}})
    return {**cultivation_totals(), 'consented_quality': {r['_id']: r['count'] for r in rows}, 'quality_review_logs': review_count}
