# Command Line Interface

The spindle-token command line interface (CLI) offers tokenization and token
transcryption capabilities of data files from the local file system. Install the
optional `spark` extra to run the CLI commands:

```bash
pip install "spindle-token[spark]"
```

# Usage Guide

The spindle-token CLI is available from the package entry point. Install
`spindle-token[spark]` into your python (virtual) environment using `pip`. See
our [getting started guide](./guides/getting-started.md) for more information.
Make sure the python interpreter directory is on your PATH.

You can test your installation and environment setup by running the `--help` command. You should see documentation about the spindle-token CLI.

```
spindle-token --help
```

Once installed, you can run the commands for `tokenize` and `transcrypt` with the relevant options and arguments. All commands and sub-commands follow the same general design. Positional arguments and paths the the input data and desired location to write output data. Options configure how the input data is transformed. For example, options dictate which tokens should be generated, which file format to use, and the encryption key.

This example invocation of the `tokenize` command illustrates the general pattern.

```
spindle-token tokenize \
    --token opprl_token_1v2 --token opprl_token_2v2 --token opprl_token_3v2 \
    --key private_key.pem \
    --format csv \
    --parallelism 1 \
    pii.csv tokens.csv
```

### Generating Keys

Use the `keygen` command to create a key pair. It defaults to ML-KEM keys for OPPRL v3; pass `--algorithm rsa` for v1/v2 PEM keys. It never overwrites existing files, and it creates the private key file readable only by you.

```
spindle-token keygen private.key public.key
spindle-token keygen --algorithm rsa private.pem public.pem
```

### Encryption Keys

The OPPRL protocol leaves the responsibility of encryption key management to the user. Key format depends on the protocol version selected by the tokens:

- OPPRL v1/v2 use RSA keys in PEM format.
- OPPRL v3 uses raw ML-KEM-1024 key bytes. The private key is the 64-byte seed and the public key is 1568 bytes.

Key files are read as bytes. For environment variables that contain the key value directly (rather than a `_FILE` path), supply v1/v2 keys as UTF-8 PEM text and v3 keys as base64-encoded raw bytes. If both forms are set, the `_FILE` variant takes precedence. Do not mix v3 and non-v3 tokens in a single CLI operation.

**Private Key**

The private key can be set using one of the following methods:

- Use the `--key` option (or `-k` alias) to specify a PEM file for v1/v2, or a raw 64-byte ML-KEM-1024 seed file for v3.
- Set the `SPINDLE_TOKEN_PRIVATE_KEY_FILE` environment variable to the corresponding key file path.
- Set `SPINDLE_TOKEN_PRIVATE_KEY` to UTF-8 PEM text for v1/v2 or base64-encoded raw seed bytes for v3.

**Public Keys**

The public key of the recipient (used in transcryption) can be set using one of the following methods:

- Use the `--recipient` option (or `-r` alias) to specify a PEM file for v1/v2, or a raw 1568-byte ML-KEM-1024 public-key file for v3.
- Set the `SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY_FILE` environment variable to the corresponding key file path.
- Set `SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY` to UTF-8 PEM text for v1/v2 or base64-encoded raw public-key bytes for v3.

### File Formats

The spindle-token CLI supports multiple data file formats. The recommended file format is [parquet](https://parquet.apache.org/) because parquet files are efficient, compressed, and have unambiguous schemas. The spindle-token CLI also supports CSV files. The file format must be specified using the `--format` option or `SPINDLE_TOKEN_FORMAT` environment variable.

When using CSV files there are a few assumptions that the data file(s) must meet. 

1. The first row of each CSV file must be column headers. See the [next section](#column-names) for expectation on the column names.

2. The field separate (aka delimiter) should be a pipe `|` character.

Input datasets can either be a single data file or partitioned into a directory of multiple data files. Splitting larger datasets into multiple data files can help the CLI [parallelize](#parallelism) over larger datasets. If the input dataset is a single data file the output dataset will be single data file. Similarly, if the input dataset is a directory the argument for the output location will be a directory that will include a partitioned output dataset.

### <a name="column-names"></a> Column Names

THe OPPRL tokenization protocol requires specific PII attributes to be normalized, transformed, concatenated, hashed, and then encrypted together. Thus, the spindle-token CLI must know which columns of the input dataset correspond to each logical PII attribute (first name, last name, birth date, etc).

The spindle-token CLI requires specific column naming for PII columns so that the proper normalization rules are applied to each attribute and the final tokens are created from the correct subset of inputs. The following list contains the exact column names the CLI will look for.

- `first_name`
- `last_name`
- `gender`
- `birth_date`
- `email`
- `hem`
- `phone`
- `ssn`
- `group_number`
- `member_id`

If you are only adding tokens that require a subset of these PII fields, the input dataset may omit columns for the other PII attributes that are not required. For information on which PII attributes are required for each token in the OPPRL protocol, see the official [specification](./opprl/PROTOCOL.md).

### <a name="parallelism"></a> Parallelism

The spindle-token CLI supports multi-threaded parallelism. This helps work with larger datasets that are partitioned into multiple part files within a directory. If `--parallelism` is set to a number >1 then that number of partition files will be processed at once. This option can also be set with the `SPINDLE_TOKEN_PARALLELISM` environment variable. If parallelism is not provided, the spindle-token will default to using the same number of threads as the host machine has logical cores.

# Commands

The help text, options, and arguments of every command and sub-command of the spindle-token CLI. You can get this documentation for the specific version of the CLI installed in your python environment using the `--help` option on any command or sub-command.

::: mkdocs-click
    :module: spindle_token._cli
    :command: tokenize
    :prog_name: spindle-token tokenize
    :depth: 1

::: mkdocs-click
    :module: spindle_token._cli
    :command: transcrypt
    :prog_name: spindle-token transcrypt
    :depth: 1

`spindle-token transcode` is retained as a deprecated compatibility alias for
`spindle-token transcrypt`.

# Limitations

The following limitations of the spindle-token CLI are. For a superior experience, consider using spindle-token as a Python library. If your use case requires addressing some of these limitations, please open an [issue](https://github.com/spindle-health/spindle-token/issues) with additional details. 

### No Horizontal Scaling

The spindle-token CLI is built with [Apache Spark](https://spark.apache.org/) to allow for data parallelism. Spark is designed to distribute workloads horizontally across a cluster of multiple machines connected to the same network. The spindle-token CLI runs spark in "local" mode that switches execution to a multi-threaded design on a single host machine.

The spindle-token CLI cannot be passed to `spark-submit`, nor is there currently a way to pass [spark connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) information to a remote spark cluster. If you would like to use spindle-token on a Spark cluster, it is recommended that you use the spindle-token Python library.

### No Remote File Systems

The spindle-token CLI reads and writes files using the local file system. This means there is no native support for files stored on remote filesystems, like S3. 

You may be able to work with remote file systems if you have a method of mounting the remote file system to the local file system.

If you require working with datasets on remote filesystems like S3, it is recommended that you use the spindle-token Python library and configure pyspark to read from S3.
