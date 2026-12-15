Two tables of the Delta Acceptance Tests v0.0.3 (https://github.com/delta-incubator/dat,
Apache-2.0), `all_primitive_types` and `basic_append`, without their Hadoop `.crc` side files.

`test/sql/dat` reads them locally. `scripts/upload_test_files_to_azurite.sh` and
`scripts/s3/populate.sh` upload them under `dat/` of each test container or bucket, for the cloud
tests (`test/sql/cloud`).
