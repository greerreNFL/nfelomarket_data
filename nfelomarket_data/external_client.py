## built-in ##
import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

## external ##
import nfelodcm as dcm

ATTEMPTS = 3
RETRYABLE = {408, 429, 500, 502, 503, 504}


class ExternalClient:
    def report(self) -> None:
        '''
        Send a completion notice for the published commit, including unchanged runs.

        Parameters:
        - None.

        Returns:
        - None.

        Raises:
        - SystemExit if the report cannot be delivered.
        '''
        ## Build the notice once so retries have the same timestamp and version. ##
        season, week = dcm.get_season_state('last_full_week')
        version = subprocess.check_output(
            ['git', 'rev-parse', 'HEAD'], cwd=Path(__file__).resolve().parents[1], text=True
        ).strip()
        body = json.dumps({
            'source': 'market-data',
            'checkedAt': datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z'),
            'version': version,
            'coverage': {'seasonWeek': {'lastCompletedSeason': int(season), 'lastCompletedWeek': int(week)}},
        }).encode()
        ## Keep request details and response bodies out of workflow logs. ##
        for attempt in range(1, ATTEMPTS + 1):
            try:
                request = Request(
                    os.environ['REPORT_URL'], data=body, method='POST',
                    headers={
                        'Authorization': 'Bearer ' + os.environ['REPORT_TOKEN'],
                        'Content-Type': 'application/json',
                    },
                )
                with urlopen(request, timeout=30) as response:
                    status = response.status
            except HTTPError as error:
                status = error.code
            except Exception:
                status = None
            if status == 200:
                print('Report sent')
                return
            print(f'Report failed ({attempt}/{ATTEMPTS})', status or 'request error')
            if attempt == ATTEMPTS or (status is not None and status not in RETRYABLE):
                raise SystemExit(1)
            time.sleep(2 * attempt)
