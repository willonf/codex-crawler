import logging

from scrapy import Spider


class DummySpider(Spider):
    name = 'dummy_spider'

    async def start(self):
        self.log('Codex crawler running!', level=logging.INFO)
