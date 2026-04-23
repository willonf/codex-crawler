from decouple import config

from scrapy.crawler import CrawlerProcess
from scrapy.utils.project import get_project_settings
from scraper.spiders.manaus.mao_cmm_sigae_codes import SigaeCodesSpider

process = CrawlerProcess(get_project_settings())
process.crawl(SigaeCodesSpider, year=config('YEAR'))
process.start()