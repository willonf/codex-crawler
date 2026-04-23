import json
import logging
import urllib.parse
from datetime import datetime
from json import JSONDecodeError
from typing import Any

import boto3
import polars as pl
import pytz
from botocore.exceptions import BotoCoreError, ClientError
from decouple import config
from scrapy import Spider, Request as ScrapyRequest
from scrapy.crawler import CrawlerProcess
from scrapy.http import Response

from utils.choices import MONTHS, CollectingStatus


class SigaeCodesSpider(Spider):
    name = 'sigae_codes'
    _bucket = config("AWS_S3_BUCKET_NAME", default=None)
    _bucket_path = 'requests/am/mao_cmm_sigae_codes'
    _s3 = boto3.client(
        "s3",
        endpoint_url=config("AWS_S3_ENDPOINT_URL", default=None),
        aws_access_key_id=config("AWS_ACCESS_KEY_ID", default=None),
        aws_secret_access_key=config("AWS_SECRET_ACCESS_KEY", default=None),
        region_name=config("AWS_REGION", default=None),
    )
    _storage_options = {
        "endpoint_url": config("AWS_S3_ENDPOINT_URL", default=None),
        "aws_access_key_id": config("AWS_ACCESS_KEY_ID", default=None),
        "aws_secret_access_key": config("AWS_SECRET_ACCESS_KEY", default=None),
        "aws_region": config("AWS_REGION", default=None),
    }

    def __init__(self, year=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._year = int(year) if year else datetime.today().year

    async def start(self):
        url = "https://www.cmm.am.gov.br/wp-admin/admin-ajax.php"
        body = urllib.parse.urlencode({'action': 'cmm_cotas_ceap_parlamentares', 'ano': self._year})
        headers = {
            'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
            'Accept': 'application/json, text/javascript, */*; q=0.01',
            'X-Requested-With': 'XMLHttpRequest',
            'Referer': 'https://www.cmm.am.gov.br/transparencia/',
        }

        yield ScrapyRequest(
            url=url,
            method='POST',
            body=body,
            headers=headers,
            callback=self.parse,
            meta={'handle_httpstatus_all': True}
        )

    def parse(self, response: Response, **kwargs: Any):
        requests_list = []

        self.log(f'Status: {response.status} - URL: {response.url} - Received data: {response}', level=logging.INFO)

        try:
            response = json.loads(response.text)
            sigae_codes = response.get('data', [])

            for month_name, month_number in MONTHS.items():
                for sigae_code in sigae_codes:
                    _param = {
                        'year': self._year,
                        'month_name': month_name,
                        'month_number': month_number,
                        'councilor': sigae_code['nome'],
                        'ver_sigae': sigae_code['id'],
                        'url': f"https://www.cmm.am.gov.br/transparencia/cotas-ceap/?ano={self._year}&mes={month_name}&mes_sigae_select={month_number}&ver_sigae={sigae_code['id']}&ver=",
                        'collect_date': datetime.now(tz=pytz.UTC),
                        'processing_status': CollectingStatus.PENDING.value,
                        'has_data': False,
                        'attempts': 0,
                        'last_processing_date': None
                    }
                    requests_list.append(_param)

            if not requests_list:
                 self.log('✅ Spider finished but no CEAP requests items were generated to save.', level=logging.INFO)
                 return
            df_params = pl.DataFrame(requests_list)
            self._save_data(df_params)

        except JSONDecodeError as e:
            self.log(f'❌ Failed to decode JSON. Body:\n{response.text}', level=logging.ERROR)
            raise e

        except Exception as e:
            self.log(f'❌ An unexpected error occurred in parse method: {e}', level=logging.ERROR)
            raise e

    def _save_data(self, df: pl.DataFrame):
        try:
            path = f's3://{self._bucket_path}/sigae-codes-{self._year}.parquet'
            df.write_parquet(path, storage_options=self._storage_options)
            self.log(f"✅ Successfully uploaded to S3: {path}", level=logging.INFO)

        except (BotoCoreError, ClientError) as e:
            self.log(f"❌ Failed to upload to S3: {e}", level=logging.ERROR)
            raise

        except Exception as e:
            self.log(f"❌ Unexpected error: {e}", level=logging.ERROR)
            raise


if __name__ == '__main__':
    process = CrawlerProcess()
    process.crawl(SigaeCodesSpider)
    process.start()
