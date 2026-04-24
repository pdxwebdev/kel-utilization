"""
YadaCoin Open Source License (YOSL) v1.1

Copyright (c) 2017-2025 Matthew Vogel, Reynold Vogel, Inc.
"""

import os
import time

import tornado

from yadacoin.http.base import BaseHandler


class KelUtilizationAppHandler(BaseHandler):
    def get_template_path(self):
        return os.path.join(os.path.dirname(__file__), "templates")

    async def get(self):
        return self.render("index.html")


class KelStatsHandler(BaseHandler):
    """
    Returns time-series KEL utilization data grouped by day or week.

    Query parameters:
        granularity: "daily" (default) or "weekly"
        days:        integer number of recent days to include (0 = all time, default 90)
    """

    async def get(self):
        granularity = self.get_query_argument("granularity", "daily")
        try:
            days = int(self.get_query_argument("days", "90"))
        except ValueError:
            days = 90

        divisor = 86400 * 7 if granularity == "weekly" else 86400

        pipeline = [{"$unwind": "$transactions"}]

        if days > 0:
            from_ts = int(time.time()) - days * 86400
            pipeline.append({"$match": {"transactions.time": {"$gte": from_ts}}})

        pipeline += [
            {
                "$project": {
                    "period": {"$floor": {"$divide": ["$transactions.time", divisor]}},
                    "is_kel": {
                        "$cond": {
                            "if": {
                                "$or": [
                                    {
                                        "$gt": [
                                            "$transactions.prerotated_key_hash",
                                            "",
                                        ]
                                    },
                                    {
                                        "$gt": [
                                            "$transactions.twice_prerotated_key_hash",
                                            "",
                                        ]
                                    },
                                    {
                                        "$gt": [
                                            "$transactions.public_key_hash",
                                            "",
                                        ]
                                    },
                                    {
                                        "$gt": [
                                            "$transactions.prev_public_key_hash",
                                            "",
                                        ]
                                    },
                                ]
                            },
                            "then": 1,
                            "else": 0,
                        }
                    },
                    "is_inception": {
                        "$cond": {
                            "if": {
                                "$and": [
                                    {
                                        "$gt": [
                                            "$transactions.prerotated_key_hash",
                                            "",
                                        ]
                                    },
                                    {
                                        "$in": [
                                            "$transactions.prev_public_key_hash",
                                            [None, ""],
                                        ]
                                    },
                                ]
                            },
                            "then": 1,
                            "else": 0,
                        }
                    },
                    "is_rotation": {
                        "$cond": {
                            "if": {
                                "$and": [
                                    {
                                        "$gt": [
                                            "$transactions.prerotated_key_hash",
                                            "",
                                        ]
                                    },
                                    {
                                        "$gt": [
                                            "$transactions.prev_public_key_hash",
                                            "",
                                        ]
                                    },
                                ]
                            },
                            "then": 1,
                            "else": 0,
                        }
                    },
                }
            },
            {
                "$group": {
                    "_id": "$period",
                    "kel_count": {"$sum": "$is_kel"},
                    "inception_count": {"$sum": "$is_inception"},
                    "rotation_count": {"$sum": "$is_rotation"},
                    "total_count": {"$sum": 1},
                }
            },
            {"$sort": {"_id": 1}},
        ]

        result = []
        async for doc in self.config.mongo.async_db.blocks.aggregate(
            pipeline, allowDiskUse=True
        ):
            ts = int(doc["_id"]) * divisor
            total = doc["total_count"] or 1
            result.append(
                {
                    "timestamp": ts,
                    "kel_count": doc["kel_count"],
                    "inception_count": doc["inception_count"],
                    "rotation_count": doc["rotation_count"],
                    "total_count": doc["total_count"],
                    "kel_pct": round(doc["kel_count"] / total * 100, 2),
                }
            )

        # compute running cumulative
        cumulative = 0
        for item in result:
            cumulative += item["kel_count"]
            item["cumulative"] = cumulative

        self.render_as_json(result)


class KelSummaryHandler(BaseHandler):
    """Returns overall KEL utilization summary across the entire chain."""

    async def get(self):
        pipeline = [
            {"$unwind": "$transactions"},
            {
                "$group": {
                    "_id": None,
                    "total_txns": {"$sum": 1},
                    "kel_txns": {
                        "$sum": {
                            "$cond": {
                                "if": {
                                    "$or": [
                                        {
                                            "$gt": [
                                                "$transactions.prerotated_key_hash",
                                                "",
                                            ]
                                        },
                                        {
                                            "$gt": [
                                                "$transactions.twice_prerotated_key_hash",
                                                "",
                                            ]
                                        },
                                        {
                                            "$gt": [
                                                "$transactions.public_key_hash",
                                                "",
                                            ]
                                        },
                                        {
                                            "$gt": [
                                                "$transactions.prev_public_key_hash",
                                                "",
                                            ]
                                        },
                                    ]
                                },
                                "then": 1,
                                "else": 0,
                            }
                        }
                    },
                    "inception_txns": {
                        "$sum": {
                            "$cond": {
                                "if": {
                                    "$and": [
                                        {
                                            "$gt": [
                                                "$transactions.prerotated_key_hash",
                                                "",
                                            ]
                                        },
                                        {
                                            "$in": [
                                                "$transactions.prev_public_key_hash",
                                                [None, ""],
                                            ]
                                        },
                                    ]
                                },
                                "then": 1,
                                "else": 0,
                            }
                        }
                    },
                    "rotation_txns": {
                        "$sum": {
                            "$cond": {
                                "if": {
                                    "$and": [
                                        {
                                            "$gt": [
                                                "$transactions.prerotated_key_hash",
                                                "",
                                            ]
                                        },
                                        {
                                            "$gt": [
                                                "$transactions.prev_public_key_hash",
                                                "",
                                            ]
                                        },
                                    ]
                                },
                                "then": 1,
                                "else": 0,
                            }
                        }
                    },
                }
            },
        ]

        docs = await self.config.mongo.async_db.blocks.aggregate(
            pipeline, allowDiskUse=True
        ).to_list(1)

        if docs:
            doc = docs[0]
            total = doc["total_txns"] or 1
            kel = doc["kel_txns"]
            self.render_as_json(
                {
                    "total_txns": doc["total_txns"],
                    "kel_txns": kel,
                    "inception_txns": doc["inception_txns"],
                    "rotation_txns": doc["rotation_txns"],
                    "kel_pct": round(kel / total * 100, 2),
                }
            )
        else:
            self.render_as_json(
                {
                    "total_txns": 0,
                    "kel_txns": 0,
                    "inception_txns": 0,
                    "rotation_txns": 0,
                    "kel_pct": 0.0,
                }
            )


HANDLERS = [
    (r"/kel-utilization", KelUtilizationAppHandler),
    (r"/kel-utilization/api/stats", KelStatsHandler),
    (r"/kel-utilization/api/summary", KelSummaryHandler),
    (
        r"/kelstatic/(.*)",
        tornado.web.StaticFileHandler,
        {"path": os.path.join(os.path.dirname(__file__), "templates")},
    ),
]
