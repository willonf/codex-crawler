import logging
from utils.choices import MAX_ATTEMPTS_TO_GET_CEAP_DATA
from datetime import datetime
from typing import Any

import boto3
import polars as pl
import pytz
import scrapy
from botocore.exceptions import ClientError, BotoCoreError
from scrapy.crawler import CrawlerProcess
from scrapy.http import Response


class CeapSpider(scrapy.Spider):
    name = "repayment"
    _year = datetime.now().year
    _month = datetime.now().month
    _bucket = 'codex'
    _bucket_path = 'bronze/am/mao/cmm_ceap'
    _mao_cmm_sigae_codes_bucket_path = 'requests/am/mao/cmm_sigae_codes'
    _df_requests_list = None
    _s3 = boto3.client(
        "s3",
        endpoint_url='http://minio:9000',
        aws_access_key_id='teste',
        aws_secret_access_key='teste',
        region_name="us-east-1"
    )
    _storage_options = {
        "aws_access_key_id": "teste",
        "aws_secret_access_key": "teste",
        "aws_region": "us-east-1",
        "endpoint_url": "http://minio:9000",
    }
    base_url = 'https://www.cmm.am.gov.br/transparencia/cotas-ceap'

    def _get_requests_list(self):
        try:
            self._df_requests_list = pl.read_parquet(f"s3://{self._bucket}/{self._mao_cmm_sigae_codes_bucket_path}/sigae-codes-*.parquet",
                                                     storage_options=self._storage_options)
            return (self._df_requests_list
                    .filter((pl.col('month_number').cast(pl.Int8) <= self._month) &
                            (~pl.col('is_processed')))
                    .to_dicts())
        except Exception as e:
            self.log(f"❌ Error on getting Sigae information. {e}", level=logging.ERROR)
            raise

    async def start(self):
        requests_list = self._get_requests_list()
        headers = {
            'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
            'Accept': 'application/json, text/javascript, */*; q=0.01',
            'X-Requested-With': 'XMLHttpRequest',
            'Referer': 'https://www.cmm.am.gov.br/transparencia/cotas-ceap/',
        }
        for item in requests_list:
            yield scrapy.Request(
                url=item['url'],
                method='GET',
                headers=headers,
                callback=self.parse,
                cb_kwargs={**item},
                meta={'handle_httpstatus_all': True}
            )

    def parse(self, response: Response, **kwargs: Any):
        self.log(f'Status: {response.status} - URL: {response.url}', level=logging.INFO)

        try:
            ceap_data = []
            expense_list = response.css('div.modal-body')
            for modal in expense_list:
                current_expense_data = {}
                current_field = None

                for tag in modal.css('div'):
                    classes = tag.attrib.get('class', '').split()
                    if 'box-modal-subtitle' in classes:
                        current_field = tag.css('::text').get(default='').strip()
                    elif 'box-modal-title' in classes:
                        text = tag.css('::text').get(default='').strip()
                        if current_field:
                            current_expense_data[current_field] = text
                            current_field = None
                        elif 'Vereador(a)' not in current_expense_data:
                            current_expense_data['Vereador(a)'] = text
                current_expense_data['processing_date'] = datetime.now(tz=pytz.UTC)
                ceap_data.append(current_expense_data)

            df = pl.DataFrame(ceap_data)
            self.log(f'Received data:\n{df.head(10)}', level=logging.INFO)

            _has_data = df.height > 0
            if _has_data:
                self._save_data(df, **kwargs)
            self._update_requests_list(_has_data, **kwargs)
            self._save_requests_list(**kwargs)
        except Exception as e:
            self.log(f"Failed to scrap data:\n{e}", level=logging.ERROR)
            raise

    def _verify_bucket(self):
        try:
            self._s3.head_bucket(Bucket=self._bucket)
        except ClientError as e:
            error_code = int(e.response['Error']['Code'])

            if error_code == 404:
                self.log(f"Bucket '{self._bucket}' does not exist. Creating it.", level=logging.INFO)
                self._s3.create_bucket(Bucket=self._bucket)
            else:
                self.log(f"❌ Error checking bucket:\n{e}", level=logging.ERROR)
                raise

    def _save_data(self, df: pl.DataFrame, **kwargs):
        self._verify_bucket()
        _councilor = kwargs.get('councilor').replace(' ', '_').lower()
        _month_name = kwargs.get('month_name').lower()
        _month_number = kwargs.get('month_number')
        _year = kwargs.get('year')
        _now = datetime.now().isoformat()
        try:
            path = f's3://{self._bucket}/{self._bucket_path}/{_year}/{_month_number}/{_councilor}/{_now}.parquet'
            df.write_parquet(path, storage_options=self._storage_options)
            self.log(f"✅ Successfully uploaded to S3: {path}", level=logging.INFO)
            return

        except (BotoCoreError, ClientError) as e:
            self.log(f"❌ Failed to upload to S3:\n{e}", level=logging.ERROR)
            raise

        except Exception as e:
            self.log(f"❌ Unexpected error:\n{e}", level=logging.ERROR)
            raise

    def _update_requests_list(self, _has_data, **kwargs):
        _councilor = kwargs.get('councilor')
        _month_name = kwargs.get('month_name')
        _year = kwargs.get('year')
        update_operations = []

        condition = ((pl.col('month_name') == _month_name) &
                     (pl.col('year') == _year) &
                     (pl.col('councilor') == _councilor) &
                     (~pl.col('is_processed')))

        attempts = self._df_requests_list.filter(condition).select('attempts').row(0)[0] + 1

        if attempts == MAX_ATTEMPTS_TO_GET_CEAP_DATA or _has_data:
            update_operations.append(
                pl.when(condition)
                .then(pl.lit(True))
                .otherwise(pl.col('is_processed'))
                .alias('is_processed'))

        update_operations.append(
            pl.when(condition)
            .then(pl.lit(datetime.now(tz=pytz.UTC)))
            .otherwise(pl.col("last_processing_date"))
            .alias("last_processing_date")
        )

        update_operations.append(
            pl.when(condition)
            .then(pl.lit(_has_data))
            .otherwise(pl.col('has_data'))
            .alias('has_data'))

        update_operations.append(
            pl.when(condition)
            .then(pl.col('attempts') + 1)
            .otherwise(pl.col('attempts'))
            .alias('attempts')
        )

        self._df_requests_list = self._df_requests_list.with_columns(update_operations)

    def _save_requests_list(self, **kwargs):
        _year = kwargs.get('year')

        try:
            _df_requests_list = self._df_requests_list.filter(pl.col('year') == _year)
            path = f's3://{self._bucket}/{self._mao_cmm_sigae_codes_bucket_path}/sigae-codes-{_year}.parquet'
            _df_requests_list.write_parquet(path, storage_options=self._storage_options)
            self.log(f"✅ Successfully uploaded new Sigae codes registers to S3: {path}", level=logging.INFO)
            return

        except (BotoCoreError, ClientError) as e:
            self.log(f"❌ Failed to upload to S3:\n{e}", level=logging.ERROR)
            raise

        except Exception as e:
            self.log(f"❌ Unexpected error:\n{e}", level=logging.ERROR)
            raise


if __name__ == '__main__':
    process = CrawlerProcess()
    process.crawl(CeapSpider)
    process.start()
