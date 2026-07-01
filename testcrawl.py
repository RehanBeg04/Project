"""
Quick test — runs schema crawl and prints results.
Run: python test_crawl.py
"""
import asyncio
import logging

logging.basicConfig(level=logging.INFO)

from app.connectors.databricks.config import get_databricks_config
from app.connectors.databricks.auth.factory import create_auth_provider
from app.connectors.databricks.catalog.crawler import DatabricksCrawler
from app.connectors.databricks.catalog.fingerprint import compute_crawl_fingerprints


async def main():
    # Step 1 — Load config
    config = get_databricks_config()
    print(f"\n✅ Config loaded | host={config.host} | auth={config.auth_mode}")

    # Step 2 — Auth
    auth = create_auth_provider(config)
    credential = await auth.authenticate()
    print(f"✅ Auth success | mode={credential.auth_mode}")

    # Step 3 — Crawl
    crawler = DatabricksCrawler(config)
    result = await crawler.crawl(credential)

    print(f"\n✅ Crawl complete:")
    print(f"   Catalogs  : {result.total_catalogs}")
    print(f"   Schemas   : {result.total_schemas}")
    print(f"   Tables    : {result.total_tables}")
    print(f"   Columns   : {result.total_columns}")
    print(f"   Skipped   : {len(result.skipped_catalogs)} catalogs, {len(result.skipped_tables)} tables")
    print(f"   Errors    : {len(result.errors)}")
    print(f"   Duration  : {result.crawl_duration_seconds:.2f}s")

    # Step 4 — Fingerprints
    fingerprints = compute_crawl_fingerprints(result)
    print(f"\n✅ Fingerprints computed: {len(fingerprints)} tables")

    # Print first 3 as sample
    for name, fp in list(fingerprints.items())[:3]:
        print(f"   {name} → {fp.fingerprint} ({fp.column_count} columns)")

    # Print any errors
    if result.errors:
        print(f"\n⚠️  Errors encountered:")
        for err in result.errors:
            print(f"   {err}")


if __name__ == "__main__":
    asyncio.run(main())