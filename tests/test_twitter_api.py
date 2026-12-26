import json
import unittest
from unittest.mock import patch

from requests import Response

from apis import twitter_api


def response(status, payload):
    result = Response()
    result.status_code = status
    result._content = json.dumps(payload).encode()
    return result


class TwitterSyncTests(unittest.TestCase):
    def sync(self, *responses):
        with patch.object(twitter_api, "TWITTER_API_KEY", "offline"), \
             patch.object(twitter_api, "TOP_20_ACCOUNTS", ["a", "b", "c"]), \
             patch.object(twitter_api.requests, "get", side_effect=responses) as get, \
             patch.object(twitter_api.time, "sleep") as sleep, \
             patch.object(twitter_api.dlt.destinations, "postgres"), \
             patch.object(twitter_api.dlt, "pipeline") as pipeline:
            twitter_api.fetch_tweets_and_load_optimized()
            self.assertEqual(get.call_count, len(responses))
            self.assertEqual(sleep.call_count, len(responses) - 1)
            return pipeline

    def test_shutdown_stops_the_account_loop(self):
        pipeline = self.sync(response(410, {"code": "service_discontinued"}))
        pipeline.assert_not_called()

    def test_shutdown_keeps_earlier_tweets(self):
        pipeline = self.sync(
            response(200, {"data": {"tweets": [{"id": "42"}]}}),
            response(410, {"code": "service_discontinued"}),
        )
        run = pipeline.return_value.run
        run.assert_called_once()
        self.assertEqual([row["tweet_id"] for row in run.call_args.args[0]], ["42"])

    def test_other_errors_still_allow_later_accounts(self):
        pipeline = self.sync(
            response(410, {"code": "gone"}),
            response(503, {"code": "service_discontinued"}),
            response(200, {"tweets": [{"id": "43"}]}),
        )
        self.assertEqual(pipeline.return_value.run.call_args.args[0][0]["username"], "c")
