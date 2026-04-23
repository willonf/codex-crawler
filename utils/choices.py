from enum import Enum

MONTHS = {
    'January': '01',
    'February': '02',
    'March': '03',
    'April': '04',
    'May': '05',
    'June': '06',
    'July': '07',
    'August': '08',
    'September': '09',
    'October': '10',
    'November': '11',
    'December': '12'
}

MAX_ATTEMPTS_TO_GET_CEAP_DATA = 4


class CollectingStatus(Enum):
    PENDING = 'P'
    UP_FOR_RETRY = 'R'
    FINISHED_WITH_DATA = 'F'
    FINISHED_WITH_NO_DATA = 'N'
