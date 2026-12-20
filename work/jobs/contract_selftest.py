"""Prove the schema contract stops on a changed column, without touching the raw data.

Checks one real old-era clickstream file against the new-era schema, which must fail.
Usage: spark-submit --py-files common.py contract_selftest.py --dataset dev
Exits 0 if the contract caught the mismatch, 1 if it wrongly passed.
"""

import sys

import common


def main():
    args = common.base_parser(
        "Self-test: the contract must reject a mismatched file"
    ).parse_args()
    log = common.get_logger("contract_selftest")
    # Take the first real old-era file and check it against the wrong (new-era) schema.
    sample = common.list_source_files(args.dataset)["clickstream_old"][0]
    log.info("checking %s against CLICKSTREAM_NEW (expected to fail)", sample)
    try:
        common.check_contract([sample], common.CLICKSTREAM_NEW, "selftest", log)
    except common.SchemaContractError as err:
        log.info("PASS: contract stopped as expected:\n%s", err)
        return 0
    log.error("FAIL: contract accepted a file with the wrong schema")
    return 1


if __name__ == "__main__":
    sys.exit(main())
