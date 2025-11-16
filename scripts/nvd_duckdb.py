import logging
import time

import duckdb

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

motherduck_token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJlbWFpbCI6InZpa3JhbWFkaXR5YXRhdGtlQHByb3Rvbi5tZSIsInNlc3Npb24iOiJ2aWtyYW1hZGl0eWF0YXRrZS5wcm90b24ubWUiLCJwYXQiOiJvRTlrRmxfMHFxWk1TTmxXSjNGMHNrMWRfYmprX0NyNGU4WjZCTkdnWEswIiwidXNlcklkIjoiMTk4NGM5NDAtY2FjYS00NWY1LWJmM2MtMDFhYzBkNzI3ZGZiIiwiaXNzIjoibWRfcGF0IiwicmVhZE9ubHkiOmZhbHNlLCJ0b2tlblR5cGUiOiJyZWFkX3dyaXRlIiwiaWF0IjoxNzU5MzU4MjIxLCJleHAiOjE3NTk5NjMwMjF9.h6dHKYZ-sMz3vencNtQecbDFmmKdWTE0V3yz2xIm8Ag"
conn = duckdb.connect(database=f"md:my_db?motherduck_token={motherduck_token}")


def main():
    start_time = time.perf_counter()

    for start_index in range(14000, 312400, 2000):
        iteration_start = time.perf_counter()
        conn.sql(
            f"""
            INSERT INTO nvd_cves 
            SELECT *
            FROM read_json_auto('https://services.nvd.nist.gov/rest/json/cves/2.0?startIndex={start_index}')
            """
        )
        iteration_time = time.perf_counter() - iteration_start
        logger.info(
            f"Inserted records from startIndex {start_index} in {iteration_time:.2f} seconds"
        )
        time.sleep(30)

    total_time = time.perf_counter() - start_time
    logger.info(f"Total time taken: {total_time:.2f} seconds")


if __name__ == "__main__":
    main()
