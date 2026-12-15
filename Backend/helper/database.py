from Backend.helper.db import (
    META_PROJECTION,
    _COUNT_TTL,
    _count_cache,
    AnalyticsMixin,
    CatalogMixin,
    DatabaseCoreMixin,
    MediaCrudMixin,
    SubscriptionMixin,
    TokenMixin,
    _next_episode_quality_from_doc,
    _pick_telegram_quality,
    convert_objectid_to_str,
)


class Database(
    DatabaseCoreMixin,
    CatalogMixin,
    SubscriptionMixin,
    MediaCrudMixin,
    TokenMixin,
    AnalyticsMixin,
):
    pass


__all__ = [
    "Database",
    "META_PROJECTION",
    "_COUNT_TTL",
    "_count_cache",
    "_next_episode_quality_from_doc",
    "_pick_telegram_quality",
    "convert_objectid_to_str",
]
