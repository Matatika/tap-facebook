"""Stream class for AdVideoThumbnails."""

from __future__ import annotations

import typing as t

import backoff
from singer_sdk.typing import (
    BooleanType,
    IntegerType,
    NumberType,
    PropertiesList,
    Property,
    StringType,
)

from tap_facebook.client import FacebookStream
from tap_facebook.streams.ad_videos import AdVideos

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context


class AdVideoThumbnails(FacebookStream):
    """https://developers.facebook.com/docs/graph-api/reference/video-thumbnail/."""

    """
    columns: columns which will be added to fields parameter in api
    name: stream name
    account_id: facebook account
    path: path which will be added to api url in client.py
    schema: instream schema
    tap_stream_id = stream id
    """

    columns = [  # noqa: RUF012
        "id",
        "uri",
    ]

    name = "advideothumbnails"
    path = "thumbnails"
    tap_stream_id = "videothumbnails"
    state_partitioning_keys: t.ClassVar[list] = []
    parent_stream_type = AdVideos
    primary_keys = ["id"] # noqa: RUF012

    schema = PropertiesList(
        Property("video_id", StringType),
        Property("id", StringType),
        Property("height", IntegerType),
        Property("is_preferred", BooleanType),
        Property("name", StringType),
        Property("scale", NumberType),
        Property("uri", StringType),
        Property("width", IntegerType),
    ).to_dict()

    def get_url(self, context: dict | None) -> str:
        # The multi-ID ``GET /?ids=...`` root request was removed in Graph API v26.0,
        # so thumbnails are requested per video via the ``/{video_id}/thumbnails`` edge.
        version = self.config["api_version"]
        return f"https://graph.facebook.com/{version}/{context['video_id']}/thumbnails"

    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any | None,  # noqa: ANN401
    ) -> dict[str, t.Any]:
        params = super().get_url_params(context, next_page_token)
        params["fields"] = ",".join(self.columns)
        return params

    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        """Request thumbnails for each video in the parent's batch of video IDs."""
        for video_id in context["video_ids"]:
            video_context = {**context, "video_id": video_id}
            for record in super().get_records(video_context):
                record["video_id"] = video_id
                yield record

    def backoff_max_tries(self) -> int:
        """The number of attempts before giving up when retrying requests.

        Setting to None will retry indefinitely.

        Returns:
            int: limit
        """
        return 13
    def backoff_wait_generator(self) -> t.Generator[float, None, None]:
        return backoff.constant(interval=600)
