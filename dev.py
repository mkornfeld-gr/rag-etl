from pipelines.earnings_transcripts.upload import upload_transcripts_sequential
from pipelines.sec_10k.upload import upload_10ks_sequential
from pipelines.sec_10q.upload import upload_10qs_sequential
import time

##################################################################
## Earnings transcript data
##################################################################
start_time = time.time()
upload_transcripts_sequential(
    tickers = ['AAPL','NVDA','ORCL'],
    skip_existing = False)
print(f"Total time: {time.time()-start_time}")


##################################################################
## Sec 10k transcript data
##################################################################
start_time = time.time()
upload_10ks_sequential(
    tickers = ['AAPL','NVDA','ORCL'],
    skip_existing = False)
print(f"Total time: {time.time()-start_time}")



##################################################################
## Sec 10q transcript data
##################################################################
start_time = time.time()
upload_10qs_sequential(
    tickers = ['AAPL','NVDA','ORCL'],
    skip_existing = False)
print(f"Total time: {time.time()-start_time}")
