# Command Line Interface

The spindle-token command line interface (CLI) offers tokenization and token
transcryption capabilities of data files from the local file system. Install the
optional `spark` extra to run the CLI commands:

```bash
pip install "spindle-token[spark]"
```

## OPPRL v2 and v3

The CLI supports every version of the OPPRL protocol. New integrations should
use OPPRL v3, the post-quantum version, which uses ML-KEM-1024 keys instead of
RSA keys. OPPRL v2 remains fully supported for existing datasets and for
partners who have not migrated yet. The commands and options are the same for
both versions; what differs is the key format and the token names you pass.

| | OPPRL v3 | OPPRL v2 |
|-|-|-|
| Key type | ML-KEM-1024 (post-quantum) | RSA |
| Private key file | Raw 64-byte seed | PEM (PKCS #8) |
| Public key file | Raw 1,568 bytes | PEM (SubjectPublicKeyInfo) |
| Key value in an environment variable | Base64 of the raw bytes | PEM text |
| Generate a key pair | `spindle-token keygen` (the default) | `spindle-token keygen --algorithm rsa` |
| Token names | `opprl_token_1v3` ... `opprl_token_13v3` | `opprl_token_1v2` ... `opprl_token_13v2` |

v3 tokens never match v2 tokens, even for identical PII, and a single command
cannot mix v3 tokens with tokens of another version. See
[Migrating from OPPRL v2 to v3](./guides/migrating-to-v3.md) before you switch
existing datasets.

The examples on this page have a tab for each version. Pick a version on any
example and every example switches with it, on this page and across the site.

## Usage Guide

The spindle-token CLI is available from the package entry point. Install
`spindle-token[spark]` into your python (virtual) environment using `pip`. See
our [getting started guide](./guides/getting-started.md) for more information.
Make sure the python interpreter directory is on your PATH.

You can test your installation and environment setup by running the `--help` command. You should see documentation about the spindle-token CLI.

```
spindle-token --help
```

Once installed, you can run the `keygen`, `tokenize` and `transcrypt` commands with the relevant options and arguments. All commands and sub-commands follow the same general design. Positional arguments are the paths to the input data and to the desired location of the output data. Options configure how the input data is transformed. For example, options dictate which tokens should be generated, which file format to use, and the encryption key.

This example invocation of the `tokenize` command illustrates the general pattern.

=== "OPPRL v3"

    ```
    spindle-token tokenize \
        --token opprl_token_1v3 --token opprl_token_2v3 --token opprl_token_3v3 \
        --key private.key \
        --format csv \
        --parallelism 1 \
        pii.csv tokens.csv
    ```

=== "OPPRL v2"

    ```
    spindle-token tokenize \
        --token opprl_token_1v2 --token opprl_token_2v2 --token opprl_token_3v2 \
        --key private.pem \
        --format csv \
        --parallelism 1 \
        pii.csv tokens.csv
    ```

### Generating Keys

Use the `keygen` command to create a key pair. It defaults to ML-KEM keys for OPPRL v3; pass `--algorithm rsa` for v1/v2 PEM keys. It never overwrites existing files, and it creates the private key file readable only by you. Keep the private key secret and share the public key with the partners that will send data to you.

=== "OPPRL v3"

    ```
    spindle-token keygen private.key public.key
    ```

    `private.key` holds the raw 64-byte ML-KEM-1024 seed and `public.key` holds the raw 1,568-byte public key.

=== "OPPRL v2"

    ```
    spindle-token keygen --algorithm rsa private.pem public.pem
    ```

    `private.pem` holds a PKCS #8 RSA private key and `public.pem` holds the matching public key, both in PEM format.

### Encryption Keys

The OPPRL protocol leaves the responsibility of encryption key management to the user. The key format depends on the protocol version of the tokens you pass:

- OPPRL v1/v2 use RSA keys in PEM format.
- OPPRL v3 uses raw ML-KEM-1024 key bytes. The private key is the 64-byte seed and the public key is 1,568 bytes.

**Private Key**

The private key can be set using one of the following methods:

- Use the `--key` option (or `-k` alias) to specify the private key file.
- Set the `SPINDLE_TOKEN_PRIVATE_KEY_FILE` environment variable to the private key file path.
- Set the `SPINDLE_TOKEN_PRIVATE_KEY` environment variable to the key itself.

**Public Keys**

The public key of the recipient (used when transcrypting data to send) can be set using one of the following methods:

- Use the `--recipient` option (or `-r` alias) to specify the recipient's public key file.
- Set the `SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY_FILE` environment variable to the public key file path.
- Set the `SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY` environment variable to the key itself.

Key files are read as bytes. Environment variables that hold the key itself (rather than a `_FILE` path) take PEM text for v1/v2 keys and base64-encoded raw bytes for v3 keys. Line-wrapped base64, such as the default output of the `base64` command, is accepted. If both forms are set, the `_FILE` variant takes precedence.

=== "OPPRL v3"

    ```bash
    # Point to the key files...
    export SPINDLE_TOKEN_PRIVATE_KEY_FILE=private.key
    export SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY_FILE=partner_public.key

    # ...or set the keys themselves, base64-encoded.
    export SPINDLE_TOKEN_PRIVATE_KEY="$(base64 < private.key)"
    export SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY="$(base64 < partner_public.key)"
    ```

=== "OPPRL v2"

    ```bash
    # Point to the key files...
    export SPINDLE_TOKEN_PRIVATE_KEY_FILE=private.pem
    export SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY_FILE=partner_public.pem

    # ...or set the keys themselves as PEM text.
    export SPINDLE_TOKEN_PRIVATE_KEY="$(cat private.pem)"
    export SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY="$(cat partner_public.pem)"
    ```

### Tokenizing PII

The `tokenize` command adds encrypted OPPRL tokens to a dataset of PII. Pass `--token` once for each token to add; see the [specification](./opprl/PROTOCOL.md) for the 13 tokens and the PII each one needs. The input dataset must use the [column names](#column-names) the CLI expects.

=== "OPPRL v3"

    ```
    spindle-token tokenize \
        --token opprl_token_1v3 --token opprl_token_2v3 --token opprl_token_3v3 \
        --key private.key \
        --format parquet \
        pii.parquet tokens.parquet
    ```

=== "OPPRL v2"

    ```
    spindle-token tokenize \
        --token opprl_token_1v2 --token opprl_token_2v2 --token opprl_token_3v2 \
        --key private.pem \
        --format parquet \
        pii.parquet tokens.parquet
    ```

The output dataset contains the input columns plus one column per token, named after the token (for example `opprl_token_1v3`).

### Sharing Tokenized Data

Transcryption lets you send tokenized data to a partner without either party revealing their tokens. The sender runs `transcrypt out` to turn their tokens into ephemeral tokens that only the recipient can read, and the recipient runs `transcrypt in` to turn the ephemeral tokens into tokens that match the rest of their data. Both parties must use the same OPPRL version; it cannot be detected from the ephemeral tokens, so agree on it before you send data.

**Sender**

The sender needs their own private key (to read their tokens) and the recipient's public key.

=== "OPPRL v3"

    ```
    spindle-token transcrypt out \
        --token opprl_token_1v3 --token opprl_token_2v3 --token opprl_token_3v3 \
        --key private.key \
        --recipient partner_public.key \
        --format parquet \
        tokens.parquet ephemeral_tokens.parquet
    ```

=== "OPPRL v2"

    ```
    spindle-token transcrypt out \
        --token opprl_token_1v2 --token opprl_token_2v2 --token opprl_token_3v2 \
        --key private.pem \
        --recipient partner_public.pem \
        --format parquet \
        tokens.parquet ephemeral_tokens.parquet
    ```

**Recipient**

The recipient only needs their own private key, the counterpart of the public key they gave the sender.

=== "OPPRL v3"

    ```
    spindle-token transcrypt in \
        --token opprl_token_1v3 --token opprl_token_2v3 --token opprl_token_3v3 \
        --key private.key \
        --format parquet \
        ephemeral_tokens.parquet tokens_received.parquet
    ```

=== "OPPRL v2"

    ```
    spindle-token transcrypt in \
        --token opprl_token_1v2 --token opprl_token_2v2 --token opprl_token_3v2 \
        --key private.pem \
        --format parquet \
        ephemeral_tokens.parquet tokens_received.parquet
    ```

The token columns keep their names through both steps. If you still exchange v2 data with some partners and v3 data with others, run a separate command for each version with that version's keys.

### File Formats

The spindle-token CLI supports multiple data file formats. The recommended file format is [parquet](https://parquet.apache.org/) because parquet files are efficient, compressed, and have unambiguous schemas. The spindle-token CLI also supports CSV files. The file format must be specified using the `--format` option or `SPINDLE_TOKEN_FORMAT` environment variable.

When using CSV files there are a few assumptions that the data file(s) must meet. 

1. The first row of each CSV file must be column headers. See the [next section](#column-names) for expectation on the column names.

2. The field separator (aka delimiter) must be a pipe `|` character.

Input datasets can either be a single data file or partitioned into a directory of multiple data files. Splitting larger datasets into multiple data files can help the CLI [parallelize](#parallelism) over larger datasets. If the input dataset is a single data file the output dataset will be single data file. Similarly, if the input dataset is a directory the argument for the output location will be a directory that will include a partitioned output dataset.

### <a name="column-names"></a> Column Names

The OPPRL tokenization protocol requires specific PII attributes to be normalized, transformed, concatenated, hashed, and then encrypted together. Thus, the spindle-token CLI must know which columns of the input dataset correspond to each logical PII attribute (first name, last name, birth date, etc).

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

These names are the same for every OPPRL version. If you are only adding tokens that require a subset of these PII fields, the input dataset may omit columns for the other PII attributes that are not required. For information on which PII attributes are required for each token in the OPPRL protocol, see the official [specification](./opprl/PROTOCOL.md).

### <a name="parallelism"></a> Parallelism

The spindle-token CLI supports multi-threaded parallelism. This helps work with larger datasets that are partitioned into multiple part files within a directory. If `--parallelism` is set to a number >1 then that number of partition files will be processed at once. This option can also be set with the `SPINDLE_TOKEN_PARALLELISM` environment variable. If parallelism is not provided, spindle-token will default to using the same number of threads as the host machine has logical cores.

## Commands

The help text, options, and arguments of every command and sub-command of the spindle-token CLI. You can get this documentation for the specific version of the CLI installed in your python environment using the `--help` option on any command or sub-command.

::: mkdocs-click
    :module: spindle_token._cli
    :command: keygen
    :prog_name: spindle-token keygen
    :depth: 2

::: mkdocs-click
    :module: spindle_token._cli
    :command: tokenize
    :prog_name: spindle-token tokenize
    :depth: 2

::: mkdocs-click
    :module: spindle_token._cli
    :command: transcrypt
    :prog_name: spindle-token transcrypt
    :depth: 2

`spindle-token transcode` is retained as a deprecated compatibility alias for
`spindle-token transcrypt`.

## Limitations

The spindle-token CLI has the following limitations. For a superior experience, consider using spindle-token as a Python library. If your use case requires addressing some of these limitations, please open an [issue](https://github.com/spindle-health/spindle-token/issues) with additional details. 

### No Horizontal Scaling

The spindle-token CLI is built with [Apache Spark](https://spark.apache.org/) to allow for data parallelism. Spark is designed to distribute workloads horizontally across a cluster of multiple machines connected to the same network. The spindle-token CLI runs spark in "local" mode that switches execution to a multi-threaded design on a single host machine.

The spindle-token CLI cannot be passed to `spark-submit`, nor is there currently a way to pass [spark connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) information to a remote spark cluster. If you would like to use spindle-token on a Spark cluster, it is recommended that you use the spindle-token Python library.

### No Remote File Systems

The spindle-token CLI reads and writes files using the local file system. This means there is no native support for files stored on remote filesystems, like S3. 

You may be able to work with remote file systems if you have a method of mounting the remote file system to the local file system.

If you require working with datasets on remote filesystems like S3, it is recommended that you use the spindle-token Python library and configure pyspark to read from S3.
