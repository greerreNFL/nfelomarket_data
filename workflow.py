import sys
import nfelomarket_data
from nfelomarket_data.external_client import ExternalClient

if sys.argv[1] == 'all':
    nfelomarket_data.run_line_update()

if sys.argv[1] == 'lines':
    nfelomarket_data.run_line_update()

if sys.argv[1] == 'lines_rebuild':
    nfelomarket_data.run_line_update(rebuild=True)

if sys.argv[1] == 'report':
    ExternalClient().report()
