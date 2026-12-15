"""Check every raw export against the schema contract, without reading data rows.

Usage: python check_sources.py --dataset dev
Exits with code 1 and a clear message if any source breaks the contract.
"""

import sys

import common


def main():
    args = common.base_parser("Check raw exports against the schema contract").parse_args()
    log = common.get_logger("check_sources")
    root = common.DATASETS[args.dataset]
    try:
        # Parquet sources: route files to eras, then check every footer.
        eras = common.list_source_files(args.dataset)
        for era, files in eras.items():
            log.info("%s: %d file(s)", era, len(files))
            common.check_contract(files, common.SOURCE_SCHEMAS[era], era, log)
        common.check_contract([root / "reference" / "products.parquet"],
                              common.PRODUCTS, "products", log)
        # CSV sources: check the header row.
        common.check_csv_header(root / "reference" / "promotions.csv",
                                common.PROMOTIONS, "promotions", log)
        common.check_csv_header(root / "corrections" / "finance_corrections.csv",
                                common.CORRECTIONS, "corrections", log)
    except common.SchemaContractError as err:
        log.error("%s", err)
        return 1
    log.info("All sources match the contract")
    return 0


if __name__ == "__main__":
    sys.exit(main())